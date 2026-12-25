use uuid::Uuid;

use crate::ExpectedVersion;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(
        "concurrency conflict on stream '{stream_id}': expected {expected:?}, actual version {actual}"
    )]
    Concurrency {
        stream_id: String,
        expected: ExpectedVersion,
        actual: u64,
    },
    #[error("event id {0} was already appended")]
    DuplicateEvent(Uuid),
    #[error("projection '{name}' failed: {source}")]
    Projection { name: String, source: Box<Error> },
    #[error(
        "failed to deserialize event on stream '{stream_id}' at version {stream_version}: {source}"
    )]
    EventDeserialization {
        stream_id: String,
        stream_version: u64,
        #[source]
        source: serde_json::Error,
    },
    #[error("aggregate '{stream_id}' failed to apply event at version {stream_version}: {message}")]
    AggregateApplication {
        stream_id: String,
        stream_version: u64,
        message: String,
    },
    #[error("failed to serialize event: {0}")]
    EventSerialization(#[from] serde_json::Error),
    #[error("event aggregate '{stream_id}' is invalid: {message}")]
    AggregateState { stream_id: String, message: String },
    /// Failure raised by application code in a projection, aggregate or handler.
    #[error("{0}")]
    Handler(String),
    #[error("invalid input: {0}")]
    Invalid(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("internal error: {0}")]
    InternalError(String),
    #[error("database session error: {0}")]
    SessionError(String),
    #[error("persistence storage error: {0}")]
    PersistenceStorageError(String),
    #[error("MongoDB {operation} failed: {message}")]
    StorageOperation {
        operation: &'static str,
        message: String,
    },
    #[error("MongoDB transaction {operation} failed: {message}")]
    TransactionOperation {
        operation: &'static str,
        message: String,
    },
    #[error("invalid projection operation: {0}")]
    ProjectionOperation(String),
    #[error("event stream '{0}' was not found")]
    StreamNotFound(String),
}
