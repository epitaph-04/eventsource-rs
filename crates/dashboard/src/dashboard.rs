use crate::DashboardError;
use anyhow::Result;
use async_trait::async_trait;
use eventsource_core::{Error as CoreError, ProjectionRunnerContext, ProjectionRunnerState, ProjectionRunnerStatus, ProjectionType, ProjectionsDaemon};
use std::sync::Arc;
use topcoat::{
    context::{Cx, context},
    router::{
        Router,
        content::{Css, Form},
        error::{SeeOther, bad_request, internal_server_error, not_found, see_other},
        href, page, route,
        tower::TowerService,
    },
    view::{Child, View, component, view},
};

pub const MOUNT: &str = "/eventsource";

#[async_trait]
trait Control: Send + Sync {
    async fn overview(&self) -> Result<(i64, Vec<ProjectionRunnerState>), DashboardError>;
    async fn rebuild(&self, name: &str) -> Result<(), DashboardError>;
}

#[async_trait]
impl<C: ProjectionRunnerContext> Control for ProjectionsDaemon<C> {
    async fn overview(&self) -> Result<(i64, Vec<ProjectionRunnerState>), DashboardError> {
        let (head, statuses) = tokio::join!(self.head(), self.projection_status());
        let mut statuses = statuses?;
        statuses.sort_by(|a, b| a.id.cmp(&b.id));
        Ok((head?, statuses))
    }
    async fn rebuild(&self, name: &str) -> Result<(), DashboardError> {
        self.rebuild(name).await.map_err(|error| {
            if matches!(
                error.downcast_ref::<CoreError>(),
                Some(CoreError::ProjectionOperation(_))
            ) {
                DashboardError::UnknownProjection(name.to_string())
            } else {
                DashboardError::Operation(error)
            }
        })
    }
}

type Shared = Arc<dyn Control>;

const STYLE: &str = include_str!("dashboard.css");

fn percent(position: i64, head: i64) -> i64 {
    if head == 0 {
        100
    } else {
        ((position.min(head) as i128 * 100) / head as i128) as i64
    }
}

#[component]
async fn stat(cx: &Cx, label: &str, value: String, tone: &str) -> topcoat::Result<impl View> {
    Ok(view! {
        <div class=(format!("stat {tone}"))>
            <b>(value)</b>
            <small>(label)</small>
        </div>
    })
}

#[component]
async fn shell(
    cx: &Cx,
    title: &str,
    refresh: bool,
    child: Child<'_>,
) -> topcoat::Result<impl View> {
    Ok(view! {
        <!DOCTYPE html>
        <html lang="en">
            <head>
                <meta charset="utf-8">
                <meta name="viewport" content="width=device-width, initial-scale=1">
                if refresh {
                    <meta http-equiv="refresh" content="2">
                }
                <title>(title)</title>
                <link rel="stylesheet" href=(href!(stylesheet))>
            </head>
            <body>
                <main>(child)</main>
            </body>
        </html>
    })
}

#[page("/eventsource")]
async fn index(cx: &Cx) -> topcoat::Result<impl View> {
    let control: &Shared = context(cx);

    let (head, projections) = control.overview().await.map_err(|error| match error {
        DashboardError::UnknownProjection(_) => topcoat::Error::from(not_found()),
        DashboardError::Operation(source) => {
            tracing::error!(error = %source, "failed to load projection dashboard");
            topcoat::Error::from(internal_server_error(std::io::Error::other(
                "failed to load projection dashboard",
            )))
        }
    })?;
    let running = projections
        .iter()
        .filter(|p| p.status == ProjectionRunnerStatus::Running && p.position >= head)
        .count();
    let behind = projections
        .iter()
        .filter(|p| !matches!(p.status, ProjectionRunnerStatus::Failed { .. }) && p.position < head)
        .count();
    let failed = projections
        .iter()
        .filter(|p| matches!(p.status, ProjectionRunnerStatus::Failed { .. }))
        .count();
    let failed_tone = if failed > 0 { "bad" } else { "" };
    let behind_tone = if behind > 0 { "warn" } else { "" };
    Ok(view! {
        shell(title: "Projections", refresh: true,
            <header>
                <h1>"Chronicle " <span>"projections"</span></h1>
                <div class="live"><i></i>"Live, refreshes every 2 seconds"</div>
            </header>
            <section class="stats">
                stat(label: "Newest event position", value: head.to_string(), tone: "")
                stat(label: "Projections", value: projections.len().to_string(), tone: "")
                stat(label: "Caught up", value: running.to_string(), tone: "")
                stat(label: "Behind", value: behind.to_string(), tone: behind_tone)
                stat(label: "Failed", value: failed.to_string(), tone: failed_tone)
            </section>
            <section class="panel">
                if projections.is_empty() {
                    <div class="empty">"No projections yet. Register one on the daemon and start it."</div>
                } else {
                    <table>
                        <thead>
                            <tr>
                                <th>"Projection"</th>
                                <th>"Type"</th>
                                <th>"Status"</th>
                                <th>"Progress"</th>
                                <th></th>
                            </tr>
                        </thead>
                        <tbody>
                            for p in projections {
                                <tr>
                                    <td>
                                        <div class="name">(p.id.clone())</div>
                                        if let ProjectionRunnerStatus::Failed { reason } = p.status.clone() {
                                            <div class="err">(reason)</div>
                                        }
                                    </td>
                                    <td><span class=(format!("pill {}", p.projection_type.to_string()))>(p.projection_type.to_string())</span></td>
                                    <td><span class=(format!("pill {}", p.status.to_string()))>(p.status.to_string())</span></td>
                                    <td>
                                        <div class=(bar_class(p.status, p.position, head))>
                                            <div style=(format!("width:{}%", percent(p.position, head)))></div>
                                        </div>
                                        <div class="mute num">
                                            (p.position) " of " (head)
                                            if p.position < head {
                                                " · " (head - p.position) " behind"
                                            }
                                        </div>
                                    </td>
                                    <td class="actions">
                                        if !matches!(p.projection_type, ProjectionType::Inline) {
                                            <a class="btn" href=(href!(confirm).query(Named { name: p.id.clone() }))>"Rebuild"</a>
                                        }
                                    </td>
                                </tr>
                            }
                        </tbody>
                    </table>
                }
            </section>
        )
    })
}

fn bar_class(status: ProjectionRunnerStatus, position: i64, head: i64) -> &'static str {
    match status {
        ProjectionRunnerStatus::Failed { .. } => "bar failed",
        _ if position >= head => "bar done",
        _ => "bar",
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Named {
    name: String,
}

/// Asks before rebuilding. A page of its own, because the dashboard refreshes itself.
#[page("/eventsource/rebuild")]
async fn confirm(cx: &Cx, Form(input): Form<Named>) -> topcoat::Result<impl View> {
    Ok(view! {
        shell(title: "Rebuild projection", refresh: false,
            <div class="confirm">
                <h1>"Rebuild " (input.name.clone()) "?"</h1>
                <p>"This deletes the projection's read model and replays every event from the beginning. Queries see partial data until it catches up."</p>
                <form method="post" action=(href!(act))>
                    <input type="hidden" name="name" value=(input.name.clone())>
                    <input type="hidden" name="action" value="rebuild">
                    <button class="btn danger">"Rebuild"</button>
                    " "
                    <a class="btn" href=(href!(index))>"Cancel"</a>
                </form>
            </div>
        )
    })
}

#[route(GET "/eventsource/style.css")]
async fn stylesheet(cx: &Cx) -> topcoat::Result<Css<&'static str>> {
    Ok(Css(STYLE))
}

#[derive(serde::Deserialize)]
struct Action {
    name: String,
    action: String,
}

#[route(POST "/eventsource/action")]
async fn act(cx: &Cx, Form(input): Form<Action>) -> topcoat::Result<SeeOther> {
    let control: &Shared = context(cx);
    match input.action.as_str() {
        "rebuild" => control
            .rebuild(&input.name)
            .await
            .map_err(|error| match error {
                DashboardError::UnknownProjection(_) => topcoat::Error::from(not_found()),
                DashboardError::Operation(source) => {
                    tracing::error!(projection = %input.name, error = %source, "failed to rebuild projection");
                    topcoat::Error::from(internal_server_error(std::io::Error::other(
                        "failed to rebuild projection",
                    )))
                }
            })?,
        _ => return Err(bad_request("unknown action").into()),
    }
    Ok(see_other(href!(index).resolve(cx)))
}

/// The dashboard as a Topcoat router, for a Topcoat app.
pub fn topcoat_router<C: ProjectionRunnerContext>(daemon: ProjectionsDaemon<C>) -> Router {
    let control: Shared = Arc::new(daemon);
    Router::builder()
        .with(control)
        .page(index)
        .page(confirm)
        .route(stylesheet)
        .route(act)
        .build()
}

/// The dashboard as an axum router: `merge` it into yours. Served at [`MOUNT`].
pub fn router<C: ProjectionRunnerContext>(daemon: ProjectionsDaemon<C>) -> axum::Router {
    let service = TowerService::new(topcoat_router(daemon));
    axum::Router::new()
        .route_service(MOUNT, service.clone())
        .route_service(&format!("{MOUNT}/{{*rest}}"), service)
}
