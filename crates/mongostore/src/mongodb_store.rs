use anyhow::Result;
use bson::{Document, doc, serde_helpers::datetime::FromChrono04DateTime};
use chrono::{DateTime, Utc};
use eventsource_core::{Error, Event, EventStore, ExpectedVersion, Projection, StoredEvent};
use mongodb::options::{
    DatabaseOptions, IndexOptions, ReadConcern, ReadPreference, ReturnDocument, SelectionCriteria,
    WriteConcern,
};
use mongodb::{Client, ClientSession, Database, IndexModel};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use futures_util::TryStreamExt;
use serde::de::DeserializeOwned;
use serde_with::serde_as;

#[derive(Clone, Serialize, Deserialize)]
struct MongoStoreConfig {
    pub(crate) events: String,
    pub(crate) streams: String,
    pub(crate) counters: String,
    pub(crate) projections: String,
}

impl MongoStoreConfig {
    pub fn new(prefix: String) -> Self {
        let n = |name| format!("{prefix}{name}");
        Self {
            events: n("events"),
            streams: n("streams"),
            counters: n("counters"),
            projections: n("projections"),
        }
    }
}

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
    #[serde_as(as ="FromChrono04DateTime")]
    pub created_at: DateTime<Utc>,
    #[serde_as(as ="FromChrono04DateTime")]
    pub updated_at: DateTime<Utc>,
    pub version: i64,
}

pub struct MongoStore {
    db: Database,
    projections: Vec<Arc<dyn Projection<Event = ()> + Send + Sync>>,
    config: MongoStoreConfig,
}

impl EventStore for MongoStore {
    async fn read_stream<T>(
        &self,
        stream_id: impl AsRef<str>,
        after_version: i64,
        limit: i64,
    ) -> Result<Vec<StoredEvent<T>>, Error>
    where T: Send + Sync + Serialize + DeserializeOwned {
        let stream_id = stream_id.as_ref();
        if stream_id.is_empty() {
            return Err(Error::Invalid("stream id is empty".into()));
        }

        let events = self
            .db
            .collection::<StoredEvent<T>>(&self.config.events)
            .find(doc! { "stream_id": stream_id, "stream_version": { "$gt": after_version } })
            .sort(doc! { "stream_version": 1 })
            .limit(limit)
            .await
            .map_err(|e| Error::PersistenceStorageError(e.to_string()))?;

        let events: Vec<StoredEvent<T>> = events
            .try_collect()
            .await
            .map_err(|e| Error::PersistenceStorageError(e.to_string()))?;

        Ok(events)
    }

    async fn read_all<T>(
        &self,
        after_version: i64,
        limit: i64,
    ) -> Result<Vec<StoredEvent<T>>, Error>
    where T: Send + Sync + Serialize + DeserializeOwned {
        let events = self
            .db
            .collection::<StoredEvent<T>>(&self.config.events)
            .find(doc! { "_id": { "$gt": after_version } })
            .sort(doc! { "_id": 1 })
            .limit(limit)
            .await
            .map_err(|e| Error::PersistenceStorageError(e.to_string()))?;

        let events: Vec<StoredEvent<T>> = events
            .try_collect()
            .await
            .map_err(|e| Error::PersistenceStorageError(e.to_string()))?;

        Ok(events)
    }

    async fn head_position(&self) -> Result<i64, Error> {
        let counter = self
            .db
            .collection::<Counter>(&self.config.counters)
            .find_one(
                doc! { "_id": "events" },
            )
            .await
            .map_err(|e| Error::SessionError(e.to_string()))?;

        match counter {
            Some(counter) => Ok(counter.seq),
            None => Err(Error::Invalid("counter not found".to_string())),
        }
    }

    async fn stream_version(&self, stream_id: impl AsRef<str>) -> Result<i64, Error> {
        let stream_id = stream_id.as_ref();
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

    async fn append_stream<T>(
        &self,
        stream_id: impl AsRef<str>,
        category: impl AsRef<str>,
        expected: ExpectedVersion,
        events: Vec<Event<T>>,
    ) -> Result<(), Error>
    where T: Send + Sync + Serialize {
        let stream_id = stream_id.as_ref();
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

        match self.append(&mut session, stream_id, category.as_ref(), expected, events).await {
            Ok(_) => {
                session
                    .commit_transaction()
                    .await
                    .map_err(|e| Error::SessionError(e.to_string()))?;
                Ok(())
            },
            Err(e) => {
                session
                    .abort_transaction()
                    .await
                    .map_err(|e| Error::SessionError(e.to_string()))?;
                Err(e)
            },
        }
    }
}

impl MongoStore {
    async fn append<T>(
        &self,
        session: &mut ClientSession,
        stream_id: &str,
        category: &str,
        expected: ExpectedVersion,
        events: Vec<Event<T>>,
    ) -> Result<(), Error>
    where T: Send + Sync + Serialize
    {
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
            .map_err(|e| Error::SessionError(e.to_string()))?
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
            Some(stream) => stream.version ,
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
            .map_err(|e| Error::PersistenceStorageError(e.to_string()))?;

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
            .collect::<Vec<StoredEvent<T>>>();

        self.db
            .collection::<StoredEvent<T>>(&self.config.events)
            .insert_many(stored_events)
            .session(&mut *session)
            .await
            .map_err(|e| Error::PersistenceStorageError(e.to_string()))?;

        Ok(())
    }
}

pub struct MongoStoreBuilder {
    url: String,
    database: String,
    prefix: String,
    projections: Vec<Arc<dyn Projection<Event = ()> + Send + Sync>>,
}

impl MongoStoreBuilder {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            prefix: String::from(""),
            database: String::from("eventstore"),
            projections: Vec::new(),
        }
    }

    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    pub fn with_database(mut self, database: impl Into<String>) -> Self {
        self.database = database.into();
        self
    }

    pub fn with_projection(
        mut self,
        projection: Arc<dyn Projection<Event = ()> + Send + Sync>,
    ) -> Self {
        self.projections.push(projection);
        self
    }

    pub async fn build(&self) -> Result<MongoStore> {
        let store_config = MongoStoreConfig::new(self.prefix.clone());

        let options = DatabaseOptions::builder()
            .read_concern(ReadConcern::majority())
            .write_concern(WriteConcern::majority())
            .selection_criteria(SelectionCriteria::ReadPreference(ReadPreference::Primary))
            .build();

        let db = Client::with_uri_str(self.url.clone())
            .await?
            .database_with_options(&self.database, options);

        db.create_collection(&store_config.events).await?;
        db.create_collection(&store_config.projections).await?;
        db.create_collection(&store_config.streams).await?;
        db.create_collection(&store_config.counters).await?;

        let events = db.collection::<Document>(&store_config.events);
        for keys in [
            doc! { "stream_id": 1, "stream_version": 1 },
            doc! { "event_id": 1 },
        ] {
            events
                .create_index(
                    IndexModel::builder()
                        .keys(keys)
                        .options(IndexOptions::builder().unique(true).build())
                        .build(),
                )
                .await?;
        }
        let counter = db.collection::<Counter>(&store_config.counters);
        counter
            .update_one(
                doc! { "_id": "events"},
                doc! { "$setOnInsert": { "seq": 0_i64, "fence": 0_i64 } },
            )
            .upsert(true)
            .await?;

        for projection in &self.projections {
            db.create_collection(projection.name()).await?;
        }

        Ok(MongoStore {
            db,
            projections: self.projections.clone(),
            config: store_config,
        })
    }
}
