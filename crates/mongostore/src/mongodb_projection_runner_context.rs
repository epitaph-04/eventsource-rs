use crate::MongoStore;
use crate::mongodb_store::ProjectionState;
use anyhow::Result;
use async_trait::async_trait;
use bson::{doc, serialize_to_bson};
use eventsource_core::{
    EventStore, ProjectionRunnerContext, ProjectionRunnerState, ProjectionRunnerStatus,
    ProjectionType, ReadOptions, StoredEvent,
};
use futures::TryStreamExt;
use mongodb::ClientSession;
use mongodb::options::ReturnDocument;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{Mutex, OwnedMutexGuard};

pub struct MongodbProjectionRunnerContext {
    store: Arc<MongoStore>,
    session: Mutex<Option<ClientSession>>,
    transaction_lock: Arc<Mutex<()>>,
    transaction_guard: Mutex<Option<OwnedMutexGuard<()>>>,
}

#[async_trait]
impl ProjectionRunnerContext for MongodbProjectionRunnerContext {
    async fn begin_tx(&self) -> Result<()> {
        let transaction_guard = self.transaction_lock.clone().lock_owned().await;
        let mut guard = self.session.lock().await;
        if guard.is_some() {
            anyhow::bail!("transaction already active on projection context");
        }
        let mut session = self.store.db.client().start_session().await?;
        session.start_transaction().await?;
        *guard = Some(session);
        *self.transaction_guard.lock().await = Some(transaction_guard);
        Ok(())
    }

    async fn rollback_tx(&self) -> Result<()> {
        let mut guard = self.session.lock().await;
        let result = match guard.take() {
            Some(mut session) => session.abort_transaction().await.map_err(Into::into),
            None => Ok(()),
        };
        self.transaction_guard.lock().await.take();
        result
    }

    async fn commit_tx(&self) -> Result<()> {
        let mut guard = self.session.lock().await;
        let mut session = guard
            .take()
            .ok_or_else(|| anyhow::anyhow!("no active transaction to commit"))?;
        let result = session.commit_transaction().await.map_err(Into::into);
        self.transaction_guard.lock().await.take();
        result
    }

    async fn find(&self, keys: &[&str], collection: &str) -> Result<HashMap<String, Value>> {
        if keys.is_empty() {
            return Ok(HashMap::new());
        }
        let collection = self.store.db.collection::<ProjectionState>(collection);
        let mut guard = self.session.lock().await;
        let session = guard.as_mut().ok_or_else(|| {
            anyhow::anyhow!("cannot load projection models outside a transaction")
        })?;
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
        id: &str,
        status: ProjectionRunnerStatus,
        global_position: Option<u64>,
        projection_type: ProjectionType,
    ) -> Result<ProjectionRunnerState> {
        let collection = self
            .store
            .db
            .collection::<ProjectionRunnerState>(&self.store.config.projections);

        let mut guard = self.session.lock().await;
        let session = guard
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("no active transaction exist"))?;

        let mut set_doc = doc! {"status": serialize_to_bson(&status)?};
        if let Some(pos) = global_position {
            set_doc.insert("position", pos as i64);
        }

        let mut set_on_insert_doc = doc! {"projectionType": serialize_to_bson(&projection_type)?};
        if global_position.is_none() {
            set_on_insert_doc.insert("position", 0_i64);
        }

        let mut update = doc! { "$set": set_doc };
        update.insert("$setOnInsert", set_on_insert_doc);

        let runner_state = collection
            .find_one_and_update(doc! { "_id": id }, update)
            .upsert(true)
            .session(session)
            .return_document(ReturnDocument::After)
            .await?;

        Ok(runner_state.unwrap_or_else(|| ProjectionRunnerState {
            id: id.to_string(),
            projection_type: ProjectionType::default(),
            status,
            position: 0_u64,
        }))
    }

    async fn get_events(&self, from: u64) -> Result<Vec<StoredEvent>> {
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

    async fn get_head_position(&self) -> Result<u64> {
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

    async fn reset_projection(&self, name: &str, projection_type: ProjectionType) -> Result<()> {
        let mut guard = self.session.lock().await;
        let session = guard
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("cannot rebuild a projection outside a transaction"))?;
        self.store
            .db
            .collection::<ProjectionState>(name)
            .delete_many(doc! {})
            .session(&mut *session)
            .await?;
        drop(guard);
        self.update_runner_state(
            name,
            ProjectionRunnerStatus::Running,
            Some(0),
            projection_type,
        )
        .await?;
        Ok(())
    }
}

impl MongodbProjectionRunnerContext {
    pub fn new(store: Arc<MongoStore>) -> Self {
        Self {
            store,
            session: Mutex::new(None),
            transaction_lock: Arc::new(Mutex::new(())),
            transaction_guard: Mutex::new(None),
        }
    }
}
