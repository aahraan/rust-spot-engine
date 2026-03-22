pub mod mpsc;
pub mod kafka;

use crate::models::Trade;
use async_trait::async_trait;

/// The TradePublisher trait perfectly isolates the extremely fast Matching Engine
/// from the slow, external world. It allows the Engine to instantly stream executed
/// trades completely asynchronously, guaranteeing that microsecond matching latency
/// is never affected by PostgreSQL Database inserts or remote network calls.
#[async_trait]
pub trait TradePublisher: Send + Sync {
    async fn publish(&self, trade: Trade) -> Result<(), String>;
}
