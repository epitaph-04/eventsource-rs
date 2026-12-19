use anyhow::Result;
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;
use crate::{Aggregate, Error, StoredEvent};

pub enum ProjectionType {
    Inline,
    Live,
    Asynchronous,
}

pub trait Projection: Send + Sync {
    type Model: Default + Send + Serialize + DeserializeOwned + Sync;
    type Event: Send + Sync + DeserializeOwned;

    fn name(&self) -> &str;
    fn projection_type(&self) -> ProjectionType;
    fn apply(&self, model: &mut Self::Model, event: &Self::Event) -> Result<()>;
}

pub trait ErasedProjection: Send + Sync {
    fn name(&self) -> &str;
    fn projection_type(&self) -> ProjectionType;
    fn apply(&self, model: &mut Value, event: &StoredEvent) -> Result<()>;
}

impl<P: Projection + DeserializeOwned> ErasedProjection for P {
    fn name(&self) -> &str { Projection::name(self) }

    fn projection_type(&self) -> ProjectionType { self.projection_type() }

    fn apply(&self, model: &mut Value, event: &StoredEvent) -> Result<()> {
        let mut projection_data: P::Model = match model {
            Value::Null => P::Model::default(),
            _ => serde_json::from_value(model.clone())
                .map_err(|e| Error::InternalError(e.to_string()))?
        };

        let event: P::Event = serde_json::from_value(event.event.clone())
            .map_err(|e| Error::InternalError(e.to_string()))?;

        let _ = Projection::apply(self, &mut projection_data, &event)?;
        *model = serde_json::to_value(projection_data).map_err(|e| Error::InternalError(e.to_string()))?;

        Ok(())
    }
}

pub trait AggregateProjection<A: Aggregate>: Projection<Event = A::Event> {}
