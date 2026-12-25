mod aggregate;
mod daemon;
mod error;
mod event;
mod store;
mod projection;
mod repository;

pub use aggregate::{Aggregate, EventAggregate};
pub use daemon::{
    DaemonHandles, ProjectionRunnerContext, ProjectionRunnerState, ProjectionRunnerStatus,
    ProjectionsDaemon,
};
pub use error::Error;
pub use event::{Event, EventMetadata, StoredEvent};
pub use store::{EventStore, ExpectedVersion, ReadOptions};
pub use projection::{ErasedProjection, Projection, ProjectionType};
pub use repository::Repository;
