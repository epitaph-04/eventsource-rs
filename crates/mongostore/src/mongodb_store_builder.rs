use crate::MongoStore;
use crate::mongodb_store::Counter;
use crate::mongodb_store_config::MongoStoreConfig;
use anyhow::Context;
use bson::{Document, doc};
use eventsource_core::{ErasedProjection, Projection};
use mongodb::options::{
    DatabaseOptions, IndexOptions, ReadConcern, ReadPreference, SelectionCriteria, WriteConcern,
};
use mongodb::{Client, IndexModel};
use serde::de::DeserializeOwned;
use std::sync::Arc;

pub struct MongoStoreBuilder {
    url: String,
    database: String,
    prefix: String,
    projections: Vec<Arc<dyn ErasedProjection>>,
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

    pub fn with_projection(mut self, projection: impl Projection + DeserializeOwned) -> Self {
        self.projections.push(Arc::new(projection));
        self
    }

    pub async fn build(&self) -> anyhow::Result<MongoStore> {
        let store_config = MongoStoreConfig::new(self.prefix.clone());

        let options = DatabaseOptions::builder()
            .read_concern(ReadConcern::majority())
            .write_concern(WriteConcern::majority())
            .selection_criteria(SelectionCriteria::ReadPreference(ReadPreference::Primary))
            .build();

        let db = Client::with_uri_str(self.url.clone())
            .await?
            .database_with_options(&self.database, options);

        for collection in [
            store_config.events.as_str(),
            store_config.projections.as_str(),
            store_config.streams.as_str(),
            store_config.counters.as_str(),
        ] {
            ensure_collection(&db, collection).await?;
        }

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

        for projection in self.projections.iter() {
            ensure_collection(&db, projection.name()).await?;
        }

        Ok(MongoStore {
            db,
            projections: self.projections.clone(),
            config: store_config,
        })
    }
}

async fn ensure_collection(db: &mongodb::Database, name: &str) -> anyhow::Result<()> {
    let existing = db
        .list_collection_names()
        .await
        .with_context(|| format!("failed to list collections before creating '{name}'"))?;
    if !existing.iter().any(|collection| collection == name) {
        db.create_collection(name)
            .await
            .with_context(|| format!("failed to create MongoDB collection '{name}'"))?;
    }
    Ok(())
}
