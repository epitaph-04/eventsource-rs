use crate::MongoStore;
use crate::store::ProjectionState;
use anyhow::Result;
use async_trait::async_trait;
use bson::{doc, serialize_to_bson};
use eventsource_core::{EventStore, ProjectionRunnerContext, ProjectionRunnerState, ProjectionRunnerStatus, ProjectionType, ReadOptions, StoredEvent};
use futures::TryStreamExt;
use mongodb::options::ReturnDocument;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use crate::tx::MongoTx;

pub struct MongodbProjectionRunnerContext {
    store: Arc<MongoStore>,
}

impl MongodbProjectionRunnerContext {
    pub fn new(store: Arc<MongoStore>) -> Self {
        Self { store }
    }
}

#[async_trait]
impl ProjectionRunnerContext for MongodbProjectionRunnerContext {
    type Tx = MongoTx;

    async fn begin_tx(&self) -> Result<MongoTx> {
        let mut session = self.store.db.client().start_session().await?;
        session.start_transaction().await?;
        Ok(MongoTx::new(session))
    }

    async fn find(&self, tx: &mut MongoTx, keys: &[&str], collection: &str) -> Result<HashMap<String, Value>> {
        if keys.is_empty() {
            return Ok(HashMap::new());
        }
        let session = tx.get_session();
        let collection = self.store.db.collection::<ProjectionState>(collection);
        let mut cursor = collection
            .find(doc! { "_id": { "$in": keys } })
            .session(&mut *session)
            .await?;

        let states = cursor
            .stream(&mut *session)
            .try_collect::<Vec<ProjectionState>>()
            .await?;
        let mut map: HashMap<String, Value> = states
            .into_iter()
            .map(|state| (state.id, state.data))
            .collect();

        for &key in keys {
            if !map.contains_key(key) {
                map.insert(key.to_string(), Value::default());
            }
        }

        Ok(map)
    }

    async fn save(&self, tx: &mut MongoTx, model_per_key: HashMap<String, Value>, collection: &str) -> Result<()> {
        let collection = self.store.db.collection::<ProjectionState>(collection);
        let session = tx.get_session();

        for (key, model) in model_per_key {
            collection
                .find_one_and_update(
                    doc! { "_id": key },
                    doc! { "$set": { "data": serialize_to_bson(&model)? } },
                )
                .upsert(true)
                .session(&mut *session)
                .await?;
        }
        Ok(())
    }

    async fn update_runner_state(
        &self,
        tx: &mut MongoTx,
        id: &str,
        status: ProjectionRunnerStatus,
        global_position: Option<i64>,
        projection_type: ProjectionType,
    ) -> Result<ProjectionRunnerState> {
        let collection = self
            .store
            .db
            .collection::<ProjectionRunnerState>(&self.store.config.projections);

        let mut set_doc = doc! {"status": serialize_to_bson(&status)?};
        if let Some(pos) = global_position {
            set_doc.insert("position", pos);
        }

        let mut set_on_insert_doc = doc! {"projectionType": serialize_to_bson(&projection_type)?};
        if global_position.is_none() {
            set_on_insert_doc.insert("position", 0_i64);
        }

        let mut update = doc! { "$set": set_doc };
        update.insert("$setOnInsert", set_on_insert_doc);

        let session = tx.get_session();

        let runner_state = collection
            .find_one_and_update(doc! { "_id": id }, update)
            .upsert(true)
            .session(&mut *session)
            .return_document(ReturnDocument::After)
            .await?;

        Ok(runner_state.unwrap_or_else(|| ProjectionRunnerState {
            id: id.to_string(),
            projection_type: ProjectionType::default(),
            status,
            position: 0_i64,
        }))
    }

    async fn get_events(&self, from: i64) -> Result<Vec<StoredEvent>> {
        let events = self
            .store
            .read_all(
                from,
                i64::MAX,
                Some(ReadOptions {
                    category: None,
                    event_types: None,
                }),
            )
            .await?;
        Ok(events)
    }

    async fn get_head_position(&self) -> Result<i64> {
        let position = self.store.head_position().await?;
        Ok(position)
    }

    async fn projection_state(&self, key: &str) -> Result<ProjectionRunnerState> {
        let collection = self
            .store
            .db
            .collection::<ProjectionRunnerState>(&self.store.config.projections);
        let state = collection.find_one(doc! { "_id": key }).await?;

        match state {
            Some(state) => Ok(state),
            None => Ok(ProjectionRunnerState {
                id: key.to_string(),
                projection_type: ProjectionType::default(),
                status: ProjectionRunnerStatus::Running,
                position: 0,
            }),
        }
    }

    async fn projection_states(&self) -> Result<Vec<ProjectionRunnerState>> {
        let collection = self
            .store
            .db
            .collection::<ProjectionRunnerState>(&self.store.config.projections);
        let cursor = collection.find(doc! {}).await?;
        let states: Vec<ProjectionRunnerState> = cursor.try_collect().await?;
        Ok(states)
    }

    async fn reset_projection(&self, tx: &mut MongoTx, name: &str, projection_type: ProjectionType) -> Result<()> {
        let session = tx.get_session();

        self.store
            .db
            .collection::<ProjectionState>(name)
            .delete_many(doc! {})
            .session(&mut *session)
            .await?;
        self.update_runner_state(
            tx,
            name,
            ProjectionRunnerStatus::Running,
            Some(0),
            projection_type,
        )
        .await?;
        Ok(())
    }
}