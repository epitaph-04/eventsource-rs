use crate::MongoStore;
use crate::mongodb_store::Counter;
use crate::mongodb_store_config::MongoStoreConfig;
use bson::{Document, doc};
use eventsource_core::{Aggregate, AggregateProjection, Projection, ProjectionRegistry};
use mongodb::options::{DatabaseOptions, IndexOptions, ReadConcern, ReadPreference, SelectionCriteria, WriteConcern};
use mongodb::{Client, IndexModel};
use std::sync::Arc;
use serde::de::DeserializeOwned;

pub struct MongoStoreBuilder {
    url: String,
    database: String,
    prefix: String,
    projection_registry: ProjectionRegistry,
}

impl MongoStoreBuilder {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            prefix: String::from(""),
            database: String::from("eventstore"),
            projection_registry: ProjectionRegistry::default(),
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
        projection: impl Projection + DeserializeOwned + 'static,
    ) -> Self {
        self.projection_registry.add_projection(projection);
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

        for projection in self.projection_registry.projections() {
            db.create_collection(projection.name()).await?;
        }

        Ok(MongoStore {
            db,
            projection_registry: self.projection_registry.clone(),
            config: store_config,
        })
    }
}