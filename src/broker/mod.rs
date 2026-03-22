use crate::models::EngineEvent;
use async_trait::async_trait;

pub mod lmax;
pub mod kafka;

#[async_trait]
pub trait EventProducer: Send + Sync {
    async fn publish(&self, event: EngineEvent) -> Result<(), String>;
}

#[async_trait]
pub trait EventConsumer: Send + Sync {
    async fn consume(&mut self) -> Option<EngineEvent>;
}
