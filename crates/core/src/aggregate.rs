use anyhow::Result;
use serde::{Deserialize, Serialize};

pub trait Aggregate {
    type Event;
    type Error;

    fn apply(&mut self, event: &Self::Event) -> Result<(), Self::Error>;
    fn event_type(&self) -> &str;
    fn category(&self) -> &str;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventAggregate<A: Aggregate + Default + Clone> {
    id: String,
    version: u64,
    #[serde(skip)]
    uncommitted_events: Vec<A::Event>,
    aggregate_model: A,
}

impl<A: Aggregate + Default + Clone> EventAggregate<A>
where
    A::Event: Send + Sync + Clone,
{
    pub fn new(id: impl Into<String>, aggregate_model: A) -> Self {
        Self {
            id: id.into(),
            version: 0,
            uncommitted_events: Vec::new(),
            aggregate_model,
        }
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn uncommitted_events(&self) -> &[A::Event] {
        &self.uncommitted_events
    }

    pub fn clear_uncommitted_events(&mut self) {
        self.uncommitted_events.clear()
    }

    pub fn category(&self) -> &str {
        self.aggregate_model.category()
    }

    pub fn event_type(&self) -> &str {
        self.aggregate_model.event_type()
    }

    pub fn aggregate_model(&self) -> &A {
        &self.aggregate_model
    }

    pub fn aggregate_model_mut(&mut self) -> &mut A {
        &mut self.aggregate_model
    }

    pub fn apply(&mut self, event: &A::Event) -> Result<(), A::Error> {
        self.aggregate_model.apply(event)?;
        self.version += 1;
        self.uncommitted_events.push(event.clone());
        Ok(())
    }
}
