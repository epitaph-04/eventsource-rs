use crate::{ErasedProjection, Projection, StoredEvent};
use anyhow::Result;
use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio::time;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

#[derive(Serialize, Deserialize, Debug, Default, Clone)]
pub enum ProjectionRunnerStatus {
    #[default]
    Idle,
    Running,
}

#[derive(Serialize, Deserialize, Debug, Default, Clone)]
pub struct ProjectionRunnerState {
    pub status: ProjectionRunnerStatus,
    #[serde(rename = "isLagging")]
    pub is_lagging: bool,
    pub version: i64,
    #[serde(rename = "_id")]
    pub name: String,
}

#[async_trait]
pub trait ProjectionRunnerContext: Send + Sync {
    async fn begin_tx(&self) -> Result<()>;
    async fn rollback_tx(&self) -> Result<()>;
    async fn commit_tx(&self) -> Result<()>;
    async fn find(&self, keys: &[&str], collection: &str) -> Result<HashMap<String, Value>>;
    async fn save(&self, model_per_key: HashMap<String, Value>, collection: &str) -> Result<()>;
    async fn update_runner_state(
        &self,
        name: &str,
        status: ProjectionRunnerStatus,
        is_lagging: bool,
        global_position: Option<i64>,
    ) -> Result<ProjectionRunnerState>;
    async fn get_events(&self, from: i64) -> Result<Vec<StoredEvent>>;
    async fn get_head_position(&self) -> Result<i64>;
}

struct ProjectionRunner {
    projection: Arc<dyn ErasedProjection>,
    context: Arc<dyn ProjectionRunnerContext>,
    schedule_time: Duration,
}

impl ProjectionRunner {
    pub async fn run(self: Arc<Self>, cancel: CancellationToken) {
        let mut ticker = time::interval(self.schedule_time);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        'outer: loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    tracing::info!(projection = %self.projection.name(), "stopping projection worker");
                    break 'outer;
                }
                _ = ticker.tick() => {
                    if let Err(err) = self.run_tick().await {
                        tracing::error!(projection = self.projection.name(), error = %err, "projection tick failed");
                    }
                }
            }
        }
    }

    async fn run_tick(&self) -> Result<()> {
        let name = self.projection.name();

        let head_position = self.context.get_head_position().await?;
        self.context.begin_tx().await?;

        let tick_result: Result<()> = async {
            let state = self
                .context
                .update_runner_state(name, ProjectionRunnerStatus::Running, true, None)
                .await?;

            let events = self.context.get_events(state.version).await?;
            if events.is_empty() {
                self.context
                    .update_runner_state(
                        name,
                        ProjectionRunnerStatus::Idle,
                        false,
                        Some(head_position),
                    )
                    .await?;
                return Ok(());
            }

            let keys = events
                .iter()
                .map(|e| self.projection.key(e))
                .collect::<HashSet<_>>();
            let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
            let mut model_per_key = self
                .context
                .find(keys.as_slice(), self.projection.name())
                .await?;
            for event in &events {
                let key = self.projection.key(event);
                if let Some(model) = model_per_key.get_mut(key.as_str()) {
                    self.projection.apply(model, event)?;
                }
            }
            self.context
                .save(model_per_key, self.projection.name())
                .await?;
            self.context
                .update_runner_state(
                    name,
                    ProjectionRunnerStatus::Idle,
                    false,
                    Some(head_position),
                )
                .await?;

            Ok(())
        }
        .await;

        match tick_result {
            Ok(()) => {
                self.context.commit_tx().await?;
                Ok(())
            }
            Err(err) => {
                if let Err(rb_err) = self.context.rollback_tx().await {
                    tracing::warn!(projection = %name, error = %rb_err, "failed to rollback projection transaction");
                }
                Err(err)
            }
        }
    }
}

pub struct ProjectionsDaemon {
    projection_runners: Vec<Arc<ProjectionRunner>>,
    ctx: Arc<dyn ProjectionRunnerContext>,
}

impl ProjectionsDaemon {
    pub fn new(ctx: impl ProjectionRunnerContext + 'static) -> Self {
        Self {
            ctx: Arc::new(ctx),
            projection_runners: Vec::new(),
        }
    }

    pub fn with_projection(
        mut self,
        projection: impl Projection + DeserializeOwned + 'static,
    ) -> Self {
        let runner = ProjectionRunner {
            projection: Arc::new(projection),
            context: self.ctx.clone(),
            schedule_time: Duration::from_secs(30),
        };
        self.projection_runners.push(Arc::new(runner));
        self
    }

    pub async fn run(self, cancel: CancellationToken) -> DaemonHandles {
        let handles = self
            .projection_runners
            .into_iter()
            .map(|runner| tokio::spawn(runner.run(cancel.clone())))
            .collect();

        DaemonHandles {
            cancel: cancel.clone(),
            handles,
        }
    }
}

pub struct DaemonHandles {
    cancel: CancellationToken,
    handles: Vec<JoinHandle<()>>,
}

impl DaemonHandles {
    pub fn cancel(&self) {
        self.cancel.cancel();
    }

    /// Signals shutdown and waits for every runner task to exit.
    pub async fn shutdown(self) {
        self.cancel.cancel();
        for handle in self.handles {
            if let Err(err) = handle.await {
                tracing::error!(error = %err, "projection runner panicked or was aborted");
            }
        }
    }

    /// Signals shutdown, waits up to `timeout`, and aborts any stragglers.
    pub async fn shutdown_with_timeout(self, timeout: Duration) {
        self.cancel.cancel();
        let join_all = async {
            for handle in self.handles {
                if let Err(err) = handle.await {
                    tracing::error!(error = %err, "projection runner panicked or was aborted");
                }
            }
        };

        if tokio::time::timeout(timeout, join_all).await.is_err() {
            tracing::warn!(
                timeout_ms = timeout.as_millis(),
                "projection runners did not drain before timeout"
            );
        }
    }
}
