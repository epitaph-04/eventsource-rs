use crate::error::Error;
use crate::event::Event;
use crate::{Aggregate, EventAggregate, EventMetadata, EventStore, ExpectedVersion};
use anyhow::Result;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::marker::PhantomData;
use uuid::Uuid;

pub struct Repository<A, S>
where
    A: Aggregate,
    S: EventStore,
{
    event_store: S,
    _marker: PhantomData<fn() -> A>,
}

impl<A, S> Repository<A, S>
where
    A: Aggregate + Default + Clone,
    A::Error: std::fmt::Debug,
    S: EventStore,
    A::Event: Serialize + DeserializeOwned + Send + Sync + Clone,
{
    pub fn new(event_store: S) -> Repository<A, S> {
        Repository {
            event_store,
            _marker: PhantomData,
        }
    }

    pub async fn load(&self, id: &str) -> Result<Option<EventAggregate<A>>, Error> {
        let events = self.event_store.read_stream(id, 0, i64::MAX).await?;

        if events.is_empty() {
            return Ok(None);
        }

        let mut aggregate = EventAggregate::<A>::new(id, A::default());
        for event in events {
            let stream_version = event.stream_version;
            let event: A::Event = serde_json::from_value(event.event).map_err(|source| {
                Error::EventDeserialization {
                    stream_id: id.to_string(),
                    stream_version,
                    source,
                }
            })?;
            aggregate
                .apply(&event)
                .map_err(|error| Error::AggregateApplication {
                    stream_id: id.to_string(),
                    stream_version,
                    message: format!("{error:?}"),
                })?;
        }
        aggregate.clear_uncommitted_events();

        Ok(Some(aggregate))
    }

    pub async fn save(
        &self,
        agg: &mut EventAggregate<A>,
        version: ExpectedVersion,
    ) -> Result<(), Error> {
        let events = agg
            .uncommitted_events()
            .iter()
            .map(|e| {
                let event = serde_json::to_value(e)?;

                Ok::<Event, Error>(Event {
                    event_id: Uuid::new_v4().to_string(),
                    event_type: agg.event_type().to_string(),
                    category: agg.category().to_string(),
                    event,
                    metadata: EventMetadata {
                        causation_id: "".to_string(),
                        correlation_id: "".to_string(),
                    },
                })
            })
            .collect::<Result<Vec<Event>, Error>>()?;

        self.event_store
            .append_stream(agg.id(), agg.category(), version, events)
            .await?;
        agg.clear_uncommitted_events();

        Ok(())
    }
}
