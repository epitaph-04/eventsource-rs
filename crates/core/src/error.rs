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
    /// Failure raised by application code in a projection, aggregate or handler.
    #[error("{0}")]
    Handler(String),
    #[error("invalid input: {0}")]
    Invalid(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("Something wrong: {0}")]
    InternalError(String),
    #[error("{0}")]
    SessionError(String),
    #[error("persistence storage error: {0}")]
    PersistenceStorageError(String),
}
