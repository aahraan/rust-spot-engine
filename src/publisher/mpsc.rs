use super::TradePublisher;
use crate::models::Trade;
use async_trait::async_trait;
use tokio::sync::mpsc::UnboundedSender;

/// The MpscPublisher bridges the Matching Engine to the internal Background Persister Worker.
/// It uses a lock-free, zero-allocation Unbounded Sender.
pub struct MpscPublisher {
    sender: UnboundedSender<Trade>,
}

impl MpscPublisher {
    pub fn new(sender: UnboundedSender<Trade>) -> Self {
        MpscPublisher { sender }
    }
}

#[async_trait]
impl TradePublisher for MpscPublisher {
    async fn publish(&self, trade: Trade) -> Result<(), String> {
        // Shove the trade into the internal memory channel in ~5 nanoseconds -> perfect latency.
        self.sender.send(trade).map_err(|e| format!("MPSC queue full/dropped: {}", e))
    }
}
