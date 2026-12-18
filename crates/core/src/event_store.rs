use crate::error::Error;
use crate::event::{Event, StoredEvent};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde::de::DeserializeOwned;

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

pub trait EventStore {
    async fn read_stream<T> (
        &self,
        stream_id: impl AsRef<str>,
        after_version: i64,
        limit: i64,
    ) -> Result<Vec<StoredEvent<T>>, Error>
    where T: Send + Sync + Serialize + DeserializeOwned;

    async fn read_all<T>(
        &self,
        after_version: i64,
        limit: i64,
    ) -> Result<Vec<StoredEvent<T>>, Error>
    where T: Send + Sync + Serialize + DeserializeOwned;

    async fn head_position(&self) -> Result<i64, Error>;

    async fn stream_version(&self, stream_id: impl AsRef<str>) -> Result<i64, Error>;

    async fn append_stream<T>(
        &self,
        stream_id: impl AsRef<str>,
        category: impl AsRef<str>,
        expected: ExpectedVersion,
        events: Vec<Event<T>>,
    ) -> Result<(), Error>
    where T: Send + Sync + Serialize;
}
