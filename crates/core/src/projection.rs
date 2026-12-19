use anyhow::Result;
use crate::Aggregate;

pub enum ProjectionType {
    Inline,
    Live,
    Asynchronous,
}

pub trait Projection: Send + Sync {
    type Model: Default + Send + Sync;
    type Event: Send + Sync;

    fn name(&self) -> &str;
    fn projection_type(&self) -> ProjectionType;
    fn apply(&self, model: &mut Self::Model, event: &Self::Event) -> Result<()>;
}

pub trait AggregateProjection<A: Aggregate>: Projection<Event = A::Event> {}
