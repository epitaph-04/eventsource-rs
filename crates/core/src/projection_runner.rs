use std::sync::Arc;
use serde::{Deserialize, Serialize};
use crate::Projection;

#[derive(Serialize, Deserialize, Debug, Default, Clone)]
pub enum ProjectionStatus {
    #[default]
    Idle,
    Running,
}

#[derive(Serialize, Deserialize, Debug, Default, Clone)]
pub struct ProjectionState {
    status: ProjectionStatus,
    is_lagging: bool,
    version: i64
}

pub struct ProjectionRunner {
    projection: Arc<dyn Projection<Model = (), Event=()>>,
    state: ProjectionState
}