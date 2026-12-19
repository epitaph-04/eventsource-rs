use std::sync::Arc;
use crate::error::Error;
use crate::event::{Event, StoredEvent};
use anyhow::Result;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde::de::DeserializeOwned;
use crate::{AggregateProjection, Projection};

#[derive(Serialize, Deserialize, Debug, Copy, Clone, PartialEq, Eq)]
pub enum ExpectedVersion {
    Any,
    NoStream,
    StreamExists,
    Exact(i64),
}

impl ExpectedVersion {
    pub fn accept(self, value: i64) -> bool {
        match self {
            ExpectedVersion::Any => true,
            ExpectedVersion::NoStream => value == 0,
            ExpectedVersion::StreamExists => value > 0,
            ExpectedVersion::Exact(i) => i == value,
        }
    }
}

#[async_trait]
pub trait EventStore : Send + Sync {
    async fn read_stream<T: Send + Sync + Serialize + DeserializeOwned> (
        &self,
        stream_id: &str,
        after_version: i64,
        limit: i64,
    ) -> Result<Vec<StoredEvent<T>>, Error>;

    async fn read_all<T: Send + Sync + Serialize + DeserializeOwned>(
        &self,
        after_version: i64,
        limit: i64,
    ) -> Result<Vec<StoredEvent<T>>, Error>;

    async fn head_position(&self) -> Result<i64, Error>;

    async fn stream_version(&self, stream_id: &str) -> Result<i64, Error>;

    async fn append_stream<T: Send + Sync + Serialize>(
        &self,
        stream_id: &str,
        category: &str,
        expected: ExpectedVersion,
        events: Vec<Event<T>>,
    ) -> Result<(), Error>;

    fn projections(&self) -> &[Arc<dyn Projection<Model = (), Event = ()> + Send + Sync>];
}
