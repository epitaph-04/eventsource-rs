use crate::mongodb_store_config::MongoStoreConfig;
use anyhow::Result;
use async_trait::async_trait;
use bson::{Document, doc, serde_helpers::datetime::FromChrono04DateTime};
use chrono::{DateTime, Utc};
use eventsource_core::{
    ErasedProjection, Error, Event, EventStore, ExpectedVersion, ProjectionRunnerState,
    ProjectionRunnerStatus, ReadOptions, StoredEvent,
};
use futures::TryStreamExt;
use mongodb::options::{ReadConcern, ReturnDocument, WriteConcern};
use mongodb::{ClientSession, Collection, Database};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_with::serde_as;
use std::sync::Arc;

#[derive(Clone, Serialize, Deserialize)]
pub struct Counter {
    #[serde(rename = "_id")]
    pub id: String,
    pub seq: u64,
    pub fence: u64,
}

#[serde_as]
#[derive(Clone, Serialize, Deserialize)]
pub struct Streams {
    #[serde(rename = "_id")]
    pub id: String,
    pub category: String,
    #[serde_as(as = "FromChrono04DateTime")]
    pub created_at: DateTime<Utc>,
    #[serde_as(as = "FromChrono04DateTime")]
    pub updated_at: DateTime<Utc>,
    pub version: u64,
}

#[derive(Clone, Serialize, Deserialize, Default)]
pub struct ProjectionState {
    #[serde(rename = "_id")]
    pub id: String,
    pub data: Value,
}

#[derive(Clone)]
pub struct MongoStore {
    pub(crate) db: Database,
    pub(crate) projections: Vec<Arc<dyn ErasedProjection>>,
    pub(crate) config: MongoStoreConfig,
}

#[async_trait]
impl EventStore for MongoStore {
    async fn read_stream(
        &self,
        stream_id: &str,
        after_version: u64,
        limit: i64,
    ) -> Result<Vec<StoredEvent>, Error> {
        if stream_id.is_empty() {
            return Err(Error::Invalid("stream id is empty".into()));
        }

        let events = self
            .db
            .collection::<StoredEvent>(&self.config.events)
            .find(
                doc! { "stream_id": stream_id, "stream_version": { "$gt": after_version as i64 } },
            )
            .sort(doc! { "stream_version": 1 })
            .limit(limit)
            .await
            .map_err(|e| storage_error("stream read", e))?;

        let events: Vec<StoredEvent> = events
            .try_collect()
            .await
            .map_err(|e| storage_error("stream cursor", e))?;

        Ok(events)
    }

    async fn read_all(
        &self,
        after_version: u64,
        limit: i64,
        read_options: Option<ReadOptions>,
    ) -> Result<Vec<StoredEvent>, Error> {
        let mut filters = doc! { "_id": { "$gt": after_version as i64 } };

        if let Some(read_options) = read_options {
            if let Some(category) = read_options.category.as_deref() {
                filters.insert("category", category);
            }
            if let Some(event_types) = read_options.event_types.as_deref() {
                if !event_types.is_empty() {
                    filters.insert("event_type", doc! { "$in": event_types });
                }
            }
        }

        let events = self
            .db
            .collection::<StoredEvent>(&self.config.events)
            .find(filters)
            .sort(doc! { "_id": 1 })
            .limit(limit)
            .await
            .map_err(|e| storage_error("event read", e))?;

        let events: Vec<StoredEvent> = events
            .try_collect()
            .await
            .map_err(|e| storage_error("event cursor", e))?;

        Ok(events)
    }

    async fn head_position(&self) -> Result<u64, Error> {
        let counter = self
            .db
            .collection::<Counter>(&self.config.counters)
            .find_one(doc! { "_id": "events" })
            .await
            .map_err(|e| storage_error("head-position read", e))?;

        match counter {
            Some(counter) => Ok(counter.seq),
            None => Err(Error::NotFound(
                "event sequence counter is missing".to_string(),
            )),
        }
    }

    async fn stream_version(&self, stream_id: &str) -> Result<u64, Error> {
        if stream_id.is_empty() {
            return Err(Error::Invalid("stream id is empty".into()));
        }

        let stream = self
            .db
            .collection::<Streams>(&self.config.streams)
            .find_one(doc! { "_id": stream_id })
            .await
            .map_err(|e| storage_error("stream-version read", e))?;

        match stream {
            Some(stream) => Ok(stream.version),
            None => Ok(0),
        }
    }

    async fn append_stream(
        &self,
        stream_id: &str,
        category: &str,
        expected: ExpectedVersion,
        events: Vec<Event>,
    ) -> Result<(), Error> {
        if stream_id.is_empty() {
            return Err(Error::Invalid("stream id is empty".into()));
        }
        if events.is_empty() || events.len() > 100 {
            return Err(Error::Invalid(
                "a batch must hold 1..=100 events".to_string(),
            ));
        }

        let mut session =
            self.db
                .client()
                .start_session()
                .await
                .map_err(|e| Error::TransactionOperation {
                    operation: "session creation",
                    message: e.to_string(),
                })?;

        session
            .start_transaction()
            .read_concern(ReadConcern::snapshot())
            .write_concern(WriteConcern::majority())
            .await
            .map_err(|e| Error::TransactionOperation {
                operation: "start",
                message: e.to_string(),
            })?;

        match self
            .append(&mut session, stream_id, category.as_ref(), expected, events)
            .await
        {
            Ok(_) => {
                session
                    .commit_transaction()
                    .await
                    .map_err(|e| Error::TransactionOperation {
                        operation: "commit",
                        message: e.to_string(),
                    })?;
                Ok(())
            }
            Err(e) => {
                if let Err(abort_error) = session.abort_transaction().await {
                    tracing::error!(error = %abort_error, "failed to abort MongoDB transaction");
                }
                Err(e)
            }
        }
    }

    async fn projections(&self) -> &[Arc<dyn ErasedProjection>] {
        &self.projections
    }
}

impl MongoStore {
    async fn append(
        &self,
        session: &mut ClientSession,
        stream_id: &str,
        category: &str,
        expected: ExpectedVersion,
        events: Vec<Event>,
    ) -> Result<(), Error> {
        let event_count = events.len() as u64;

        let counter = self
            .db
            .collection::<Counter>(&self.config.counters)
            .find_one_and_update(
                doc! { "_id": "events" },
                doc! { "$inc": { "seq": event_count as i64 } },
            )
            .return_document(ReturnDocument::After)
            .session(&mut *session)
            .await
            .map_err(|e| {
                tracing::error!("error with persistence store: {:?}", e);
                storage_error("event counter update", e)
            })?
            .ok_or_else(|| Error::NotFound("counter not found".to_string()))?;

        let streams = self.db.collection::<Streams>(&self.config.streams);
        let stream = self
            .find(&streams, doc! { "_id": stream_id }, session)
            .await?;

        let actual = match stream {
            Some(stream) => stream.version,
            None => 0,
        };
        if !expected.accept(actual) {
            return Err(Error::Concurrency {
                stream_id: String::from(stream_id),
                expected,
                actual,
            });
        }

        let now = Utc::now();
        streams
            .find_one_and_update(
                doc! { "_id": stream_id, "version": actual as i64 },
                doc! {
                    "$setOnInsert": { "created_at": now, "category": category },
                    "$inc": { "version": event_count as i64 },
                    "$set": { "updated_at": now },
                },
            )
            .session(&mut *session)
            .upsert(expected == ExpectedVersion::NoStream)
            .await
            .map_err(|e| {
                tracing::error!("error with persistence store: {:?}", e);
                storage_error("stream update", e)
            })?;

        let first_event_counter = counter.seq - event_count + 1;
        let stored_events = events
            .into_iter()
            .enumerate()
            .map(|(i, e)| StoredEvent {
                global_sequence: first_event_counter + i as u64,
                event_id: e.event_id,
                category: e.category,
                stream_id: stream_id.to_string(),
                stream_version: actual + 1 + i as u64,
                event_type: e.event_type,
                event: e.event,
                metadata: e.metadata,
                recorded_at: Utc::now(),
            })
            .collect::<Vec<StoredEvent>>();

        self.db
            .collection::<StoredEvent>(&self.config.events)
            .insert_many(stored_events.clone())
            .session(&mut *session)
            .await
            .map_err(|e| {
                tracing::error!("error with persistence store: {:?}", e);
                storage_error("event append", e)
            })?;

        self.apply_inline_projection(session, stream_id, stored_events, counter.seq)
            .await?;

        Ok(())
    }

    async fn apply_inline_projection(
        &self,
        session: &mut ClientSession,
        stream_id: &str,
        events: Vec<StoredEvent>,
        global_position: u64,
    ) -> Result<(), Error> {
        for projection in self.projections.iter().filter(|projection| {
            matches!(
                projection.projection_type(),
                eventsource_core::ProjectionType::Inline
            )
        }) {
            let collection = self.db.collection::<ProjectionState>(projection.name());

            let model = self
                .find(&collection, doc! { "_id": stream_id }, session)
                .await?;
            let mut model = match model {
                Some(model) => model.data,
                None => Value::Null,
            };

            for event in events
                .iter()
                .filter(|event| event.category == projection.name())
            {
                projection.apply(&mut model, event).map_err(|e| {
                    tracing::error!(projection = projection.name(), error = %e, "projection failed");
                    Error::Projection {
                        name: projection.name().to_string(),
                        source: Box::new(Error::Handler(e.to_string())),
                    }
                })?;
            }

            collection
                .replace_one(
                    doc! { "_id": stream_id },
                    ProjectionState {
                        id: stream_id.to_string(),
                        data: model,
                    },
                )
                .upsert(true)
                .session(&mut *session)
                .await
                .map_err(|e| {
                    tracing::error!("error with persistence store: {:?}", e);
                    storage_error("projection model write", e)
                })?;

            let runner_status =
                bson::serialize_to_bson(&ProjectionRunnerStatus::Running).map_err(|e| {
                    tracing::error!("error with persistence store: {:?}", e);
                    storage_error("projection status write", e)
                })?;
            let projection_type =
                bson::serialize_to_bson(&projection.projection_type()).map_err(|e| {
                    tracing::error!("error with persistence store: {:?}", e);
                    storage_error("projection type serialization", e)
                })?;
            self.db
                .collection::<ProjectionRunnerState>(&self.config.projections)
                .find_one_and_update(
                    doc! { "_id": projection.name() },
                    doc! {
                        "$set": { "status": runner_status, "position": global_position as i64 },
                        "$setOnInsert": { "projectionType": projection_type },
                    },
                )
                .upsert(true)
                .session(&mut *session)
                .await
                .map_err(|e| {
                    tracing::error!("error with persistence store: {:?}", e);
                    storage_error("projection status write", e)
                })?;
        }

        Ok(())
    }

    async fn find<T>(
        &self,
        collection: &Collection<T>,
        filter: Document,
        session: &mut ClientSession,
    ) -> Result<Option<T>, Error>
    where
        T: Sync + Send + DeserializeOwned,
    {
        let model = collection
            .find_one(filter)
            .session(&mut *session)
            .await
            .map_err(|e| {
                tracing::error!("error with persistence store: {:?}", e);
                storage_error("MongoDB lookup", e)
            })?;

        Ok(model)
    }
}

fn storage_error(operation: &'static str, error: impl std::fmt::Display) -> Error {
    Error::StorageOperation {
        operation,
        message: error.to_string(),
    }
}
