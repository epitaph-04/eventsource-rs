use crate::{ErasedProjection, Projection, ProjectionType, StoredEvent};
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use std::{
    fmt,
    fmt::{Display, Formatter},
};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio::time;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;
use crate::tx::Tx;

#[derive(Serialize, Deserialize, Debug, Default, Clone, PartialEq, Eq)]
pub enum ProjectionRunnerStatus {
    #[default]
    Running,
    Failed {
        reason: String,
    },
}

impl Display for ProjectionRunnerStatus {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Running => write!(f, "Running"),
            Self::Failed { .. } => write!(f, "Failed"),
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Default, Clone)]
pub struct ProjectionRunnerState {
    #[serde(rename = "_id")]
    pub id: String,
    #[serde(rename = "projectionType")]
    pub projection_type: ProjectionType,
    pub status: ProjectionRunnerStatus,
    pub position: i64,
}

#[async_trait]
pub trait ProjectionRunnerContext: Send + Sync + 'static {
    type Tx: Tx;

    async fn begin_tx(&self) -> Result<Self::Tx>;
    async fn find(&self, tx: &mut Self::Tx, keys: &[&str], collection: &str) -> Result<HashMap<String, Value>>;
    async fn save(&self, tx: &mut Self::Tx, model_per_key: HashMap<String, Value>, collection: &str) -> Result<()>;
    async fn update_runner_state(
        &self,
        tx: &mut Self::Tx,
        id: &str,
        status: ProjectionRunnerStatus,
        global_position: Option<i64>,
        projection_type: ProjectionType,
    ) -> Result<ProjectionRunnerState>;
    async fn get_events(&self, from: i64) -> Result<Vec<StoredEvent>>;
    async fn get_head_position(&self) -> Result<i64>;
    async fn projection_state(&self, id: &str) -> Result<ProjectionRunnerState>;
    async fn projection_states(&self) -> Result<Vec<ProjectionRunnerState>>;
    async fn reset_projection(&self, tx: &mut Self::Tx, id: &str, projection_type: ProjectionType) -> Result<()>;
}

struct ProjectionRunner<C: ProjectionRunnerContext> {
    projection: Arc<dyn ErasedProjection>,
    context: Arc<C>,
    schedule_time: Duration,
    execution: Mutex<()>,
}

impl<C: ProjectionRunnerContext> ProjectionRunner<C> {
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
                        if let Err(state_err) = self.record_failure(&err.to_string()).await {
                            tracing::error!(projection = self.projection.name(), error = %state_err, "failed to record projection failure");
                        }
                    }
                }
            }
        }
    }

    pub async fn rebuild(&self) -> Result<()> {
        let _execution = self.execution.lock().await;
        let mut tx = self.context.begin_tx().await?;
        if let Err(error) = self
            .context
            .reset_projection(&mut tx, self.projection.name(), self.projection.projection_type())
            .await
        {
            if let Err(rollback_error) = tx.rollback().await {
                tracing::error!(projection = self.projection.name(), error = %rollback_error, "failed to rollback projection rebuild");
            }
            return Err(error);
        }
        tx.commit().await?;
        self.execute_tick().await
    }

    async fn run_tick(&self) -> Result<()> {
        let _execution = self.execution.lock().await;
        self.execute_tick().await
    }

    async fn execute_tick(&self) -> Result<()> {
        let name = self.projection.name();
        let projection_type = self.projection.projection_type();
        let head_position = self.context.get_head_position().await?;
        let state = self.context.projection_state(name).await?;

        let mut tx = self.context.begin_tx().await?;

        let tick_result: Result<()> = async {
            let all_events = self.context.get_events(state.position).await?;
            let global_position = all_events
                .last()
                .map_or(head_position, |event| event.global_sequence);
            let events = all_events
                .into_iter()
                .filter(|event| event.category == name)
                .collect::<Vec<_>>();
            if events.is_empty() {
                self.context
                    .update_runner_state(
                        &mut tx,
                        name,
                        ProjectionRunnerStatus::Running,
                        Some(global_position),
                        projection_type,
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
                .find(&mut tx, keys.as_slice(), self.projection.name())
                .await?;
            for event in &events {
                let key = self.projection.key(event);
                let model = model_per_key.entry(key).or_insert(Value::Null);
                self.projection.apply(model, event)?;
            }
            self.context
                .save(&mut tx, model_per_key, self.projection.name())
                .await?;
            self.context
                .update_runner_state(
                    &mut tx,
                    name,
                    ProjectionRunnerStatus::Running,
                    Some(global_position),
                    projection_type,
                )
                .await?;

            Ok(())
        }
            .await;

        match tick_result {
            Ok(()) => {
                if let Err(commit_err) = tx.commit().await {
                    tracing::error!(projection = %name, error = %commit_err, "failed to rollback projection transaction");
                    return Err(anyhow!(commit_err));
                }
                Ok(())
            }
            Err(err) => {
                if let Err(rb_err) = tx.rollback().await {
                    tracing::warn!(projection = %name, error = %rb_err, "failed to rollback projection transaction");
                }
                Err(err)
            }
        }
    }

    async fn record_failure(&self, reason: &str) -> Result<()> {
        let name = self.projection.name();
        let mut tx = self.context.begin_tx().await?;
        if let Err(error) = self
            .context
            .update_runner_state(
                &mut tx,
                name,
                ProjectionRunnerStatus::Failed {
                    reason: reason.to_string(),
                },
                None,
                self.projection.projection_type(),
            )
            .await
        {
            if let Err(rollback_error) = tx.rollback().await {
                tracing::error!(projection = %name, error = %rollback_error, "failed to rollback projection status update");
            }
            return Err(error);
        }

        if let Err(commit_error) = tx.commit().await {
            tracing::error!(projection = %name, error = %commit_error, "failed to commit projection status update");
            return Err(anyhow!(commit_error));
        }
        Ok(())
    }
}

pub struct ProjectionsDaemon<C: ProjectionRunnerContext> {
    projection_runners: Vec<Arc<ProjectionRunner<C>>>,
    ctx: Arc<C>,
}

impl<C: ProjectionRunnerContext> ProjectionsDaemon<C> {
    pub fn new(ctx: C) -> Self {
        Self {
            ctx: Arc::new(ctx),
            projection_runners: Vec::new(),
        }
    }

    pub async fn head(&self) -> Result<i64> {
        self.ctx.get_head_position().await
    }

    pub async fn projection_status(&self) -> Result<Vec<ProjectionRunnerState>> {
        self.ctx.projection_states().await
    }

    pub async fn rebuild(&self, name: &str) -> Result<()> {
        let runner = self
            .projection_runners
            .iter()
            .find(|runner| runner.projection.name() == name)
            .ok_or_else(|| {
                crate::Error::ProjectionOperation(format!("unknown projection '{name}'"))
            })?;
        runner.rebuild().await
    }

    pub fn with_projection(
        mut self,
        projection: impl Projection + DeserializeOwned + 'static,
    ) -> Self {
        let runner = ProjectionRunner {
            projection: Arc::new(projection),
            context: self.ctx.clone(),
            schedule_time: Duration::from_secs(30),
            execution: Mutex::new(()),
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

impl<C: ProjectionRunnerContext> Clone for ProjectionsDaemon<C> {
    fn clone(&self) -> Self {
        Self {
            projection_runners: self.projection_runners.clone(),
            ctx: self.ctx.clone(),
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
