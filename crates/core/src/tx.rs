use async_trait::async_trait;
use anyhow::Result;
use crate::Error;

#[async_trait]
pub trait Tx: Send + Sync {
    async fn commit(&mut self) -> Result<(), Error>;
    async fn rollback(&mut self) -> Result<(), Error>;
}