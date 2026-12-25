use mongodb::ClientSession;
use eventsource_core::{Error, Tx};
use anyhow::Result;
use async_trait::async_trait;

pub struct MongoTx {
    session: ClientSession
}

impl MongoTx {
    pub fn new(session: ClientSession) -> Self {
        Self { session }
    }
    pub(crate) fn get_session(&mut self) -> &mut ClientSession {
        &mut self.session
    }
}

#[async_trait]
impl Tx for MongoTx {
    async fn commit(&mut self) -> Result<(), Error> {
        self.session
            .commit_transaction()
            .await
            .map_err(|e| Error::SessionError(e.to_string()))
    }

    async fn rollback(&mut self) -> Result<(), Error> {
        self.session
            .abort_transaction()
            .await
            .map_err(|e| Error::SessionError(e.to_string()))
    }
}