use std::fmt;
use std::fmt::{Display, Formatter};
use crate::{Error, StoredEvent};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde::de::DeserializeOwned;
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub enum ProjectionType {
    #[default]
    Inline,
    Live,
    Asynchronous,
}

impl Display for ProjectionType {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Inline => write!(f, "Inline"),
            Self::Live => write!(f, "Live"),
            Self::Asynchronous => write!(f, "Asynchronous"),
        }
    }
}

pub trait Projection: Send + Sync + 'static {
    type Model: Default + Send + Serialize + DeserializeOwned + Sync;
    type Event: Send + Sync + DeserializeOwned;

    fn name(&self) -> &str;
    fn key(&self, event: &StoredEvent) -> String;
    fn projection_type(&self) -> ProjectionType;
    fn apply(&self, model: &mut Self::Model, event: &Self::Event) -> Result<()>;
}

#[doc(hidden)]
pub trait ErasedProjection: Send + Sync + 'static {
    fn name(&self) -> &str;
    fn key(&self, event: &StoredEvent) -> String;
    fn projection_type(&self) -> ProjectionType;
    fn apply(&self, model: &mut Value, event: &StoredEvent) -> Result<()>;
}

impl<P: Projection + DeserializeOwned> ErasedProjection for P {
    fn name(&self) -> &str {
        Projection::name(self)
    }

    fn key(&self, event: &StoredEvent) -> String {
        Projection::key(self, event)
    }

    fn projection_type(&self) -> ProjectionType {
        self.projection_type()
    }

    fn apply(&self, model: &mut Value, event: &StoredEvent) -> Result<()> {
        let mut projection_data: P::Model = match model {
            Value::Null => P::Model::default(),
            _ => serde_json::from_value(model.clone())
                .map_err(|e| Error::InternalError(e.to_string()))?,
        };

        let event: P::Event = serde_json::from_value(event.event.clone())
            .map_err(|e| Error::InternalError(e.to_string()))?;

        let _ = Projection::apply(self, &mut projection_data, &event)?;
        *model = serde_json::to_value(projection_data)
            .map_err(|e| Error::InternalError(e.to_string()))?;

        Ok(())
    }
}
