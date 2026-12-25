mod error;
mod order;
mod payment;

use crate::error::OrderError;
use crate::order::{Order, OrderAggregate, OrderBehavior, OrderItem, OrderProjection, OrderSummaryProjection, PaymentStatus as OrderPaymentStatus, SupplierType};
use crate::payment::{
    Payment, PaymentAggregate, PaymentBehavior, PaymentError, PaymentStatus,
    PaymentSummaryProjection,
};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use eventsource_core::{Error, ExpectedVersion, ProjectionsDaemon, Repository};
use eventsource_dashboard::router as dashboard_router;
use eventsource_mongostore::{MongoStore, MongoStoreBuilder, MongodbProjectionRunnerContext};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct AppState {
    order_repository: Arc<Repository<Order, MongoStore>>,
    payment_repository: Arc<Repository<Payment, MongoStore>>,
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

#[derive(Deserialize, Debug)]
struct PaymentRejectRequest {
    reason: String,
}

#[derive(Deserialize, Debug, Clone)]
struct PaymentRequest {
    amount: f32,
    #[serde(rename = "requestedBy")]
    requested_by: String,
}

#[derive(Deserialize, Debug)]
struct ActorRequest {
    actor: String,
}

#[derive(Deserialize, Debug)]
struct OrderRejectRequest {
    #[serde(rename = "rejectedBy")]
    rejected_by: String,
    #[serde(rename = "rejectionReason")]
    rejection_reason: String,
}

#[derive(Deserialize, Debug)]
struct ChangeRequestPayload {
    #[serde(rename = "requestedBy")]
    requested_by: String,
    #[serde(default, rename = "addItems")]
    added_items: Vec<OrderItem>,
    #[serde(default, rename = "removeItems")]
    removed_items: Vec<OrderItem>,
}

#[derive(Deserialize, Debug)]
struct DeliveryRequest {
    #[serde(rename = "deliveredBy")]
    delivered_by: String,
    #[serde(rename = "deliveryDate")]
    delivery_date: Option<DateTime<Utc>>,
}

#[derive(Deserialize, Debug)]
struct ReceiveOrderRequest {
    #[serde(rename = "receivedBy")]
    received_by: String,
    #[serde(rename = "receivedAt")]
    received_at: Option<DateTime<Utc>>,
}

fn core_error_response(error: Error) -> Response {
    let status = match &error {
        Error::Concurrency { .. } | Error::DuplicateEvent(_) => StatusCode::CONFLICT,
        Error::Invalid(_) => StatusCode::UNPROCESSABLE_ENTITY,
        Error::NotFound(_) | Error::StreamNotFound(_) => StatusCode::NOT_FOUND,
        Error::ProjectionOperation(_) => StatusCode::NOT_FOUND,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    if status.is_server_error() {
        tracing::error!(error = %error, "event store operation failed");
    }
    (status, Json(json!({ "error": error.to_string() }))).into_response()
}

fn domain_error_response(error: impl std::fmt::Display) -> Response {
    (
        StatusCode::UNPROCESSABLE_ENTITY,
        Json(json!({ "error": error.to_string() })),
    )
        .into_response()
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
    .map_err(core_error_response)?;
    state
        .order_repository
        .save(&mut aggregate, ExpectedVersion::NoStream)
        .await
        .map_err(core_error_response)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({ "id": aggregate.id(), "version": aggregate.version() })),
    )
        .into_response())
}

async fn get_order(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Response, Response> {
    let aggregate = state
        .order_repository
        .load(&id)
        .await
        .map_err(core_error_response)?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": format!("order '{id}' was not found") })),
            )
                .into_response()
        })?;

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

async fn update_order(
    state: &AppState,
    order_id: &str,
    update: impl FnOnce(&mut OrderAggregate) -> Result<(), OrderError>,
) -> Result<Response, Response> {
    let mut aggregate = state
        .order_repository
        .load(order_id)
        .await
        .map_err(core_error_response)?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": format!("order '{order_id}' was not found") })),
            )
                .into_response()
        })?;
    let expected_version = ExpectedVersion::Exact(aggregate.version());
    update(&mut aggregate).map_err(domain_error_response)?;
    state
        .order_repository
        .save(&mut aggregate, expected_version)
        .await
        .map_err(core_error_response)?;
    Ok(StatusCode::OK.into_response())
}

async fn approve_order(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Response, Response> {
    update_order(&state, &id, |order| order.approve_order()).await
}

async fn reject_order(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(payload): Json<OrderRejectRequest>,
) -> Result<Response, Response> {
    update_order(&state, &id, |order| {
        order.reject_order(payload.rejected_by, payload.rejection_reason)
    })
    .await
}

async fn request_change(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(payload): Json<ChangeRequestPayload>,
) -> Result<Response, Response> {
    update_order(&state, &id, |order| {
        order.change_request(
            payload.requested_by,
            payload.added_items,
            payload.removed_items,
        )
    })
    .await
}

async fn approve_change(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(payload): Json<ActorRequest>,
) -> Result<Response, Response> {
    update_order(&state, &id, |order| {
        order.approve_change_request(payload.actor)
    })
    .await
}

async fn reject_change(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(payload): Json<ActorRequest>,
) -> Result<Response, Response> {
    update_order(&state, &id, |order| {
        order.reject_change_request(payload.actor)
    })
    .await
}

async fn send_for_delivery(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(payload): Json<DeliveryRequest>,
) -> Result<Response, Response> {
    let delivery_date = payload.delivery_date.unwrap_or_else(Utc::now);
    update_order(&state, &id, |order| {
        order.sent_for_delivery(payload.delivered_by, delivery_date)
    })
    .await
}

async fn receive_order(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(payload): Json<ReceiveOrderRequest>,
) -> Result<Response, Response> {
    let received_at = payload.received_at.unwrap_or_else(Utc::now);
    update_order(&state, &id, |order| {
        order.receive_order(payload.received_by, received_at)
    })
    .await
}

async fn request_payment(
    State(state): State<Arc<AppState>>,
    Path(order_id): Path<String>,
    Json(payload): Json<PaymentRequest>,
) -> Result<Response, Response> {
    let mut order = state
        .order_repository
        .load(&order_id)
        .await
        .map_err(core_error_response)?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": format!("order '{order_id}' was not found") })),
            )
                .into_response()
        })?;
    let order_version = order.version();
    let payment_id = order
        .request_payment(payload.amount, payload.requested_by.clone())
        .map_err(domain_error_response)?;
    let mut payment = PaymentAggregate::request(
        payment_id.clone(),
        order_id.clone(),
        payload.amount,
        payload.requested_by,
    )
    .map_err(domain_error_response)?;

    if let Some(existing) = state
        .payment_repository
        .load(&payment_id)
        .await
        .map_err(core_error_response)?
    {
        let details_match = existing.aggregate_model().order_id == order_id
            && existing.aggregate_model().amount == payload.amount
            && existing.aggregate_model().status == PaymentStatus::Pending;
        if !details_match {
            return Err((
                StatusCode::CONFLICT,
                Json(json!({ "error": "payment id is already used by a different request" })),
            )
                .into_response());
        }
    } else {
        state
            .payment_repository
            .save(&mut payment, ExpectedVersion::NoStream)
            .await
            .map_err(core_error_response)?;
    }

    state
        .order_repository
        .save(&mut order, ExpectedVersion::Exact(order_version))
        .await
        .map_err(core_error_response)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({ "paymentId": payment_id, "orderId": order_id })),
    )
        .into_response())
}

async fn receive_payment(
    State(state): State<Arc<AppState>>,
    Path(order_id): Path<String>,
    Json(payload): Json<PaymentReceiveRequest>,
) -> Result<Response, Response> {
    let mut order = state
        .order_repository
        .load(&order_id)
        .await
        .map_err(core_error_response)?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": format!("order '{order_id}' was not found") })),
            )
                .into_response()
        })?;
    let order_version = order.version();
    let payment_record = order
        .aggregate_model()
        .payment_records
        .iter()
        .find(|record| record.status == OrderPaymentStatus::Pending)
        .ok_or_else(|| domain_error_response(OrderError::NoPendingPayment))?;
    let payment_id = payment_record.payment_id.clone();
    if payment_record.payment_id.is_empty() {
        return Err(domain_error_response(OrderError::NoPendingPayment));
    }
    let mut payment = state
        .payment_repository
        .load(&payment_id)
        .await
        .map_err(core_error_response)?
        .ok_or_else(|| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": format!("payment '{payment_id}' is missing") })),
            )
                .into_response()
        })?;
    if payment.aggregate_model().order_id != order_id {
        return Err((
            StatusCode::CONFLICT,
            Json(json!({ "error": "payment does not belong to this order" })),
        )
            .into_response());
    }

    let already_recorded = payment.aggregate_model().status == PaymentStatus::Paid
        && payment.aggregate_model().received_amount == Some(payload.amount);
    if payment.aggregate_model().status == PaymentStatus::Pending {
        let expected_payment_version = ExpectedVersion::Exact(payment.version());
        payment
            .receive(payload.amount)
            .map_err(domain_error_response)?;
        state
            .payment_repository
            .save(&mut payment, expected_payment_version)
            .await
            .map_err(core_error_response)?;
    } else if !already_recorded {
        return Err(domain_error_response(PaymentError::NotPending));
    }

    order
        .receive_payment(&payment_id, payload.amount)
        .map_err(domain_error_response)?;
    state
        .order_repository
        .save(&mut order, ExpectedVersion::Exact(order_version))
        .await
        .map_err(core_error_response)?;
    Ok((
        StatusCode::OK,
        Json(json!({ "paymentId": payment_id, "status": "Paid" })),
    )
        .into_response())
}

async fn get_payment(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Response, Response> {
    let aggregate = state
        .payment_repository
        .load(&id)
        .await
        .map_err(core_error_response)?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": format!("payment '{id}' was not found") })),
            )
                .into_response()
        })?;
    Ok((
        StatusCode::OK,
        Json(json!({
            "id": aggregate.id(),
            "version": aggregate.version(),
            "payment": aggregate.aggregate_model(),
        })),
    )
        .into_response())
}

async fn reject_payment(
    State(state): State<Arc<AppState>>,
    Path(payment_id): Path<String>,
    Json(payload): Json<PaymentRejectRequest>,
) -> Result<Response, Response> {
    let mut payment = state
        .payment_repository
        .load(&payment_id)
        .await
        .map_err(core_error_response)?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": format!("payment '{payment_id}' was not found") })),
            )
                .into_response()
        })?;
    let order_id = payment.aggregate_model().order_id.clone();

    if payment.aggregate_model().status == PaymentStatus::Pending {
        let expected_version = ExpectedVersion::Exact(payment.version());
        payment
            .reject(payload.reason)
            .map_err(domain_error_response)?;
        state
            .payment_repository
            .save(&mut payment, expected_version)
            .await
            .map_err(core_error_response)?;
    } else if payment.aggregate_model().status != PaymentStatus::Rejected {
        return Err(domain_error_response(PaymentError::NotPending));
    }

    update_order(&state, &order_id, |order| order.reject_payment(&payment_id)).await?;
    Ok((
        StatusCode::OK,
        Json(json!({ "paymentId": payment_id, "status": "Rejected" })),
    )
        .into_response())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().with_env_filter("info").init();

    let mongodb_uri = std::env::var("MONGODB_URI")
        .unwrap_or_else(|_| "mongodb://localhost:27017/eventstore?replicaSet=rs0".to_string());
    let mongodb_db = std::env::var("MONGO_DATABASE")
        .unwrap_or_else(|_| "eventstore".to_string());
    let store = MongoStoreBuilder::new(mongodb_uri)
        .with_prefix("rxconnect_")
        .with_database(mongodb_db)
        .with_inline_projection(OrderProjection)
        .build()
        .await?;

    let app_state = AppState {
        order_repository: Arc::new(Repository::new(store.clone())),
        payment_repository: Arc::new(Repository::new(store.clone())),
    };
    let order_router = Router::new()
        .route("/", post(create_order))
        .route("/{id}", get(get_order))
        .route("/{id}/approve", post(approve_order))
        .route("/{id}/reject", post(reject_order))
        .route("/{id}/change-requests", post(request_change))
        .route("/{id}/change-requests/approve", post(approve_change))
        .route("/{id}/change-requests/reject", post(reject_change))
        .route("/{id}/delivery", post(send_for_delivery))
        .route("/{id}/receive", post(receive_order))
        .route("/{id}/payments/request", post(request_payment))
        .route("/{id}/payments/confirm", post(receive_payment));
    let payment_router = Router::new()
        .route("/{id}", get(get_payment))
        .route("/{id}/reject", post(reject_payment));
    let app = Router::new()
        .nest("/api/orders", order_router)
        .nest("/api/payments", payment_router)
        .with_state(Arc::new(app_state));

    let daemon = ProjectionsDaemon::new(MongodbProjectionRunnerContext::new(Arc::new(store)))
        .with_projection(OrderSummaryProjection)
        .with_projection(PaymentSummaryProjection);
    let daemon_handler = daemon.clone().run(CancellationToken::new()).await;

    let listener = tokio::net::TcpListener::bind("0.0.0.0:3000").await?;
    let serve_result = axum::serve(listener, app.merge(dashboard_router(daemon))).await;
    daemon_handler
        .shutdown_with_timeout(Duration::from_secs(5))
        .await;
    serve_result?;

    Ok(())
}
