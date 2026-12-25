use crate::ErasedProjection;
use crate::error::Error;
use crate::event::{Event, StoredEvent};
use anyhow::Result;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Serialize, Deserialize, Debug, Copy, Clone, PartialEq, Eq)]
pub enum ExpectedVersion {
    Any,
    NoStream,
    StreamExists,
    Exact(u64),
}

impl ExpectedVersion {
    pub fn accept(self, value: u64) -> bool {
        match self {
            ExpectedVersion::Any => true,
            ExpectedVersion::NoStream => value == 0,
            ExpectedVersion::StreamExists => value > 0,
            ExpectedVersion::Exact(i) => i == value,
        }
    }
}

pub struct ReadOptions {
    pub category: Option<String>,
    pub event_types: Option<Vec<String>>,
}

#[async_trait]
pub trait EventStore: Send + Sync {
    async fn read_stream(
        &self,
        stream_id: &str,
        after_version: u64,
        limit: i64,
    ) -> Result<Vec<StoredEvent>, Error>;

    async fn read_all(
        &self,
        after_version: u64,
        limit: i64,
        read_options: Option<ReadOptions>,
    ) -> Result<Vec<StoredEvent>, Error>;

    async fn head_position(&self) -> Result<u64, Error>;

    async fn stream_version(&self, stream_id: &str) -> Result<u64, Error>;

    async fn append_stream(
        &self,
        stream_id: &str,
        category: &str,
        expected: ExpectedVersion,
        events: Vec<Event>,
    ) -> Result<(), Error>;

    async fn projections(&self) -> &[Arc<dyn ErasedProjection>];
}
