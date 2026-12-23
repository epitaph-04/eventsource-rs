use crate::mongodb_store_config::MongoStoreConfig;
use anyhow::Result;
use async_trait::async_trait;
use bson::{doc, serde_helpers::datetime::FromChrono04DateTime};
use chrono::{DateTime, Utc};
use eventsource_core::{
    ErasedProjection, Error, Event, EventStore, ExpectedVersion, ProjectionRunnerState,
    ProjectionRunnerStatus, ReadOptions, StoredEvent,
};
use futures::TryStreamExt;
use mongodb::options::{ReadConcern, ReturnDocument, WriteConcern};
use mongodb::{ClientSession, Database};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_with::serde_as;
use std::sync::Arc;

#[derive(Clone, Serialize, Deserialize)]
pub struct Counter {
    #[serde(rename = "_id")]
    pub id: String,
    pub seq: i64,
    pub fence: i64,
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
    pub version: i64,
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
        after_version: i64,
        limit: i64,
    ) -> Result<Vec<StoredEvent>, Error> {
        if stream_id.is_empty() {
            return Err(Error::Invalid("stream id is empty".into()));
        }

        let events = self
            .db
            .collection::<StoredEvent>(&self.config.events)
            .find(doc! { "stream_id": stream_id, "stream_version": { "$gt": after_version } })
            .sort(doc! { "stream_version": 1 })
            .limit(limit)
            .await
            .map_err(|e| Error::PersistenceStorageError(e.to_string()))?;

        let events: Vec<StoredEvent> = events
            .try_collect()
            .await
            .map_err(|e| Error::PersistenceStorageError(e.to_string()))?;

        Ok(events)
    }

    async fn read_all(
        &self,
        after_version: i64,
        limit: i64,
        read_options: Option<ReadOptions>,
    ) -> Result<Vec<StoredEvent>, Error> {
        let mut filters = doc! { "_id": { "$gt": after_version } };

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
            .map_err(|e| Error::PersistenceStorageError(e.to_string()))?;

        let events: Vec<StoredEvent> = events
            .try_collect()
            .await
            .map_err(|e| Error::PersistenceStorageError(e.to_string()))?;

        Ok(events)
    }

    async fn head_position(&self) -> Result<i64, Error> {
        let counter = self
            .db
            .collection::<Counter>(&self.config.counters)
            .find_one(doc! { "_id": "events" })
            .await
            .map_err(|e| Error::SessionError(e.to_string()))?;

        match counter {
            Some(counter) => Ok(counter.seq),
            None => Err(Error::Invalid("counter not found".to_string())),
        }
    }

    async fn stream_version(&self, stream_id: &str) -> Result<i64, Error> {
        if stream_id.is_empty() {
            return Err(Error::Invalid("stream id is empty".into()));
        }

        let stream = self
            .db
            .collection::<Streams>(&self.config.streams)
            .find_one(doc! { "_id": stream_id })
            .await
            .map_err(|e| Error::PersistenceStorageError(e.to_string()))?;

        match stream {
            Some(stream) => Ok(stream.version),
            None => Err(Error::Invalid("stream id is empty".into())),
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

        let mut session = self
            .db
            .client()
            .start_session()
            .await
            .map_err(|e| Error::SessionError(e.to_string()))?;

        session
            .start_transaction()
            .read_concern(ReadConcern::snapshot())
            .write_concern(WriteConcern::majority())
            .await
            .map_err(|e| Error::SessionError(e.to_string()))?;

        match self
            .append(&mut session, stream_id, category.as_ref(), expected, events)
            .await
        {
            Ok(_) => {
                session
                    .commit_transaction()
                    .await
                    .map_err(|e| Error::SessionError(e.to_string()))?;
                Ok(())
            }
            Err(e) => {
                session
                    .abort_transaction()
                    .await
                    .map_err(|e| Error::SessionError(e.to_string()))?;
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
        let event_count = events.len() as i64;

        let counter = self
            .db
            .collection::<Counter>(&self.config.counters)
            .find_one_and_update(
                doc! { "_id": "events" },
                doc! { "$inc": { "seq": event_count } },
            )
            .return_document(ReturnDocument::After)
            .session(&mut *session)
            .await
            .map_err(|e| {
                tracing::error!("error with persistence store: {:?}", e);
                Error::PersistenceStorageError(e.to_string())
            })?
            .ok_or_else(|| Error::NotFound("counter not found".to_string()))?;

        let streams = self.db.collection::<Streams>(&self.config.streams);
        let stream = streams
            .find_one(doc! { "_id": stream_id })
            .session(&mut *session)
            .await
            .map_err(|e| {
                tracing::error!("error with persistence store: {:?}", e);
                Error::PersistenceStorageError(e.to_string())
            })?;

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
                doc! { "_id": stream_id, "version": actual },
                doc! {
                    "$setOnInsert": { "created_at": now, "category": category },
                    "$inc": { "version": event_count },
                    "$set": { "updated_at": now },
                },
            )
            .session(&mut *session)
            .upsert(expected == ExpectedVersion::NoStream)
            .await
            .map_err(|e| {
                tracing::error!("error with persistence store: {:?}", e);
                Error::PersistenceStorageError(e.to_string())
            })?;

        let first_event_counter = counter.seq - event_count + 1;
        let stored_events = events
            .into_iter()
            .enumerate()
            .map(|(i, e)| StoredEvent {
                global_sequence: first_event_counter + i as i64,
                event_id: e.event_id,
                category: e.category,
                stream_id: stream_id.to_string(),
                stream_version: actual + 1 + i as i64,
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
                Error::PersistenceStorageError(e.to_string())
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
        global_position: i64,
    ) -> Result<(), Error> {
        for projection in self.projections.iter() {
            let runner_state_collection = self
                .db
                .collection::<ProjectionRunnerState>(&self.config.projections);

            let mut runner_status = bson::serialize_to_bson(&ProjectionRunnerStatus::Running)
                .map_err(|e| {
                    tracing::error!("error with persistence store: {:?}", e);
                    Error::PersistenceStorageError(e.to_string())
                })?;
            runner_state_collection
                .find_one_and_update(
                    doc! { "_id": projection.name() },
                    doc! {
                        "$setOnInsert": { "isLagging": false, "version": 0 },
                        "$set": { "status": runner_status }
                    },
                )
                .upsert(true)
                .session(&mut *session)
                .await
                .map_err(|e| {
                    tracing::error!("error with persistence store: {:?}", e);
                    Error::PersistenceStorageError(e.to_string())
                })?;

            let collection = self.db.collection::<ProjectionState>(projection.name());

            let model = collection
                .find_one(doc! { "_id": stream_id })
                .session(&mut *session)
                .await
                .map_err(|e| {
                    tracing::error!("error with persistence store: {:?}", e);
                    Error::PersistenceStorageError(e.to_string())
                })?;

            let mut model = match model {
                Some(model) => model.data,
                None => Value::Null,
            };

            for event in events.clone() {
                projection.apply(&mut model, &event).map_err(|e| {
                    tracing::error!("error with persistence store: {:?}", e);
                    Error::PersistenceStorageError(e.to_string())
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
                    Error::PersistenceStorageError(e.to_string())
                })?;

            runner_status =
                bson::serialize_to_bson(&ProjectionRunnerStatus::Idle).map_err(|e| {
                    tracing::error!("error with persistence store: {:?}", e);
                    Error::PersistenceStorageError(e.to_string())
                })?;
            runner_state_collection
                .find_one_and_update(
                    doc! { "_id": projection.name() },
                    doc! {
                        "$set": { "status": runner_status, "version": global_position }
                    },
                )
                .upsert(true)
                .session(&mut *session)
                .await
                .map_err(|e| {
                    tracing::error!("error with persistence store: {:?}", e);
                    Error::PersistenceStorageError(e.to_string())
                })?;
        }

        Ok(())
    }
}
