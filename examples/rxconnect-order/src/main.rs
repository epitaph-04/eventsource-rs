mod error;
mod order;

extern crate core;

use crate::order::{
    Order, OrderAggregate, OrderBehavior, OrderItem, OrderProjection, OrderSummaryProjection,
    SupplierType,
};
use anyhow::Result;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use eventsource_core::{ExpectedVersion, ProjectionsDaemon, Repository};
use eventsource_mongostore::{MongoStore, MongoStoreBuilder, MongodbProjectionRunnerContext};
use eventsource_dashboard::router;
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct AppState {
    pub repository: Arc<Repository<Order, MongoStore>>,
}

#[derive(Deserialize, Debug, Clone)]
struct CreateOrderRequest {
    #[serde(rename = "orderNumber")]
    order_number: String,
    #[serde(rename = "supplierId")]
    supplier_id: String,
    #[serde(rename = "supplierType")]
    supplier_type: SupplierType,
    #[serde(rename = "customerId")]
    customer_id: String,
    #[serde(rename = "createdBy")]
    created_by: String,
    items: Vec<OrderItem>,
}

#[derive(Deserialize, Debug, Clone)]
struct PaymentReceiveRequest {
    amount: f32,
}

#[derive(Deserialize, Debug, Clone)]
struct PaymentRequest {
    amount: f32,
    #[serde(rename = "requestedBy")]
    requested_by: String,
}

async fn create_order(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<CreateOrderRequest>,
) -> Result<Response, Response> {
    let mut aggregate = OrderAggregate::place_order(
        payload.order_number,
        payload.supplier_id,
        payload.supplier_type,
        payload.customer_id,
        payload.created_by,
        payload.items,
    )
    .map_err(|err| {
        tracing::error!("error: {:?}", err);
        (StatusCode::UNPROCESSABLE_ENTITY, err.to_string()).into_response()
    })?;
    let _ = state
        .repository
        .save(&mut aggregate, ExpectedVersion::NoStream)
        .await
        .map_err(|err| {
            tracing::error!("error: {:?}", err);
            (StatusCode::UNPROCESSABLE_ENTITY, err.to_string()).into_response()
        });
    Ok(StatusCode::CREATED.into_response())
}

async fn get_order(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Response, Response> {
    let aggregate_order = state
        .repository
        .load(&id)
        .await
        .map_err(|err| {
            tracing::error!("error: {:?}", err);
            (StatusCode::UNPROCESSABLE_ENTITY, err.to_string()).into_response()
        })?;

    let Some(aggregate) = aggregate_order else {
        tracing::error!("order {id} not found");
        return Err((StatusCode::NOT_FOUND, format!("order {id} not found")).into_response());
    };

    Ok((
        StatusCode::OK,
        Json(json!({
            "id": aggregate.id(),
            "version": aggregate.version(),
            "order": aggregate.aggregate_model(),
        })),
    )
        .into_response())
}

async fn request_payment(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(payload): Json<PaymentRequest>,
) -> Result<Response, Response> {
    let aggregate_order = state
        .repository
        .load(&id)
        .await
        .map_err(|err| {
            tracing::error!("error: {:?}", err);
            (StatusCode::UNPROCESSABLE_ENTITY, err.to_string()).into_response()
        })?;

    let Some(mut aggregate) = aggregate_order else {
        tracing::error!("order {id} not found");
        return Err((StatusCode::NOT_FOUND, format!("order {id} not found")).into_response());
    };

    let expected_version = ExpectedVersion::Exact(aggregate.version());

    aggregate
        .request_payment(payload.amount, payload.requested_by)
        .map_err(|err| {
            tracing::error!("error: {:?}", err);
            (StatusCode::UNPROCESSABLE_ENTITY, err.to_string()).into_response()
        })?;

    let _ = state
        .repository
        .save(&mut aggregate, expected_version)
        .await
        .map_err(|err| {
            tracing::error!("error: {:?}", err);
            (StatusCode::UNPROCESSABLE_ENTITY, err.to_string()).into_response()
        });

    Ok(StatusCode::OK.into_response())
}

async fn receive_payment(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(payload): Json<PaymentReceiveRequest>,
) -> Result<Response, Response> {
    let aggregate_order = state
        .repository
        .load(&id)
        .await
        .map_err(|err| {
            tracing::error!("error: {:?}", err);
            (StatusCode::UNPROCESSABLE_ENTITY, err.to_string()).into_response()
        })?;

    let Some(mut aggregate) = aggregate_order else {
        tracing::error!("order {id} not found");
        return Err((StatusCode::NOT_FOUND, format!("order {id} not found")).into_response());
    };

    let expected_version = ExpectedVersion::Exact(aggregate.version());

    aggregate
        .receive_payment(payload.amount)
        .map_err(|err| {
            tracing::error!("error: {:?}", err);
            (StatusCode::UNPROCESSABLE_ENTITY, err.to_string()).into_response()
        })?;

    let _ = state
        .repository
        .save(&mut aggregate, expected_version)
        .await
        .map_err(|err| {
            tracing::error!("error: {:?}", err);
            (StatusCode::UNPROCESSABLE_ENTITY, err.to_string()).into_response()
        });

    Ok(StatusCode::OK.into_response())
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt().with_env_filter("info").init();

    let store = MongoStoreBuilder::new("mongodb://eventstore_app:skjasfjsagfjags@localhost:27017/eventstore?authSource=eventstore&replicaSet=rs0")
        .with_prefix("rxconnect_")
        .with_database("eventstore")
        .with_projection(OrderProjection)
        .build()
        .await?;

    let app_state = AppState {
        repository: Arc::new(Repository::new(store.clone())),
    };

    let order_router = Router::new()
        .route("/", post(create_order))
        .route("/{id}", get(get_order))
        .route("/{id}/payments/request", post(request_payment))
        .route("/{id}/payments/confirm", post(receive_payment));

    let app = Router::new()
        .nest("/api/orders", order_router)
        .with_state(Arc::new(app_state));

    let daemon = ProjectionsDaemon::new(MongodbProjectionRunnerContext::new(Arc::new(store)))
        .with_projection(OrderSummaryProjection);

    let daemon_handler = daemon.clone()
            .run(CancellationToken::new())
            .await;

    let listener = tokio::net::TcpListener::bind("0.0.0.0:3000").await?;
    axum::serve(listener, app.merge(router(daemon))).await?;
    daemon_handler
        .shutdown_with_timeout(Duration::from_secs(5))
        .await;
    Ok(())
}
