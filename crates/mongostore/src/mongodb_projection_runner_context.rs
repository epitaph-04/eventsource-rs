use crate::MongoStore;
use crate::mongodb_store::ProjectionState;
use anyhow::Result;
use async_trait::async_trait;
use bson::{doc, serialize_to_bson};
use eventsource_core::{
    EventStore, ProjectionRunnerContext, ProjectionRunnerState, ProjectionRunnerStatus,
    ReadOptions, StoredEvent,
};
use futures::TryStreamExt;
use mongodb::ClientSession;
use mongodb::options::ReturnDocument;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;

pub struct MongodbProjectionRunnerContext {
    store: Arc<MongoStore>,
    session: Mutex<Option<ClientSession>>,
}

#[async_trait]
impl ProjectionRunnerContext for MongodbProjectionRunnerContext {
    async fn begin_tx(&self) -> Result<()> {
        let mut guard = self.session.lock().await;
        if guard.is_some() {
            anyhow::bail!("transaction already active on projection context");
        }
        let mut session = self.store.db.client().start_session().await?;
        session.start_transaction().await?;
        *guard = Some(session);
        Ok(())
    }

    async fn rollback_tx(&self) -> Result<()> {
        let mut guard = self.session.lock().await;
        if let Some(mut session) = guard.take() {
            session.abort_transaction().await?;
        }
        Ok(())
    }

    async fn commit_tx(&self) -> Result<()> {
        let mut guard = self.session.lock().await;
        let mut session = guard
            .take()
            .ok_or_else(|| anyhow::anyhow!("no active transaction to commit"))?;
        session.commit_transaction().await?;
        Ok(())
    }

    async fn find(&self, keys: &[&str], collection: &str) -> Result<HashMap<String, Value>> {
        if keys.is_empty() {
            return Ok(HashMap::new());
        }
        let collection = self.store.db.collection::<ProjectionState>(collection);
        let cursor = collection.find(doc! { "_id": { "$in": keys } }).await?;

        let mut map: HashMap<String, Value> = cursor
            .try_collect::<Vec<ProjectionState>>()
            .await?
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

    async fn save(&self, model_per_key: HashMap<String, Value>, collection: &str) -> Result<()> {
        let collection = self.store.db.collection::<ProjectionState>(collection);

        let mut guard = self.session.lock().await;
        let session = guard
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("no active transaction exist"))?;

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
        name: &str,
        status: ProjectionRunnerStatus,
        is_lagging: bool,
        global_position: Option<i64>,
    ) -> Result<ProjectionRunnerState> {
        let collection = self
            .store
            .db
            .collection::<ProjectionRunnerState>(&self.store.config.projections);

        let mut guard = self.session.lock().await;
        let session = guard
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("no active transaction exist"))?;

        let mut set_doc = doc! {"status": serialize_to_bson(&status)?, "isLagging": is_lagging };
        if let Some(pos) = global_position {
            set_doc.insert("version", pos);
        }
        let mut update = doc! { "$set": set_doc };
        if global_position.is_none() {
            update.insert("$setOnInsert", doc! { "version": 0_i64 });
        }

        let runner_state = collection
            .find_one_and_update(doc! { "_id": name }, update)
            .upsert(true)
            .session(session)
            .return_document(ReturnDocument::After)
            .await?;

        Ok(runner_state.unwrap_or_else(|| ProjectionRunnerState {
            status,
            is_lagging,
            version: 0,
            name: name.to_string(),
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
}

impl MongodbProjectionRunnerContext {
    pub fn new(store: Arc<MongoStore>) -> Self {
        Self {
            store,
            session: Mutex::new(None),
        }
    }
}
