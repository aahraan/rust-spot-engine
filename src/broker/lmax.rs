use super::{EventProducer, EventConsumer};
use crate::models::EngineEvent;
use crate::wal::WriteAheadLog;
use async_trait::async_trait;
use tokio::sync::mpsc;
use std::collections::HashMap;

pub struct LmaxProducer {
    sender: mpsc::UnboundedSender<EngineEvent>,
}

#[async_trait]
impl EventProducer for LmaxProducer {
    async fn publish(&self, event: EngineEvent) -> Result<(), String> {
        self.sender.send(event).map_err(|e| e.to_string())
    }
}

pub struct LmaxConsumer {
    receiver: mpsc::UnboundedReceiver<EngineEvent>,
}

#[async_trait]
impl EventConsumer for LmaxConsumer {
    async fn consume(&mut self) -> Option<EngineEvent> {
        self.receiver.recv().await
    }
}

pub fn create_lmax_broker() -> (LmaxProducer, LmaxConsumer) {
    // Stage 1: API -> Journaler
    let (api_tx, mut journal_rx) = mpsc::unbounded_channel::<EngineEvent>();
    
    // Stage 2: Journaler -> Matching Engine
    let (engine_tx, engine_rx) = mpsc::unbounded_channel::<EngineEvent>();

    // Spawn the Journaler Background Task
    tokio::spawn(async move {
        let mut wals: HashMap<String, WriteAheadLog> = HashMap::new();

        while let Some(event) = journal_rx.recv().await {
            let symbol = match &event {
                EngineEvent::Place(order) => &order.symbol,
                EngineEvent::Cancel(sym, _) => sym,
            };

            let wal = wals.entry(symbol.clone()).or_insert_with(|| {
                let filename = format!("{}.wal", symbol);
                WriteAheadLog::new(&filename).expect("Failed to open WAL")
            });

            if let Err(e) = wal.append_event(&event) {
                eprintln!("Failed to journal event to WAL: {}", e);
            }

            // Immediately forward to the matching engine
            let _ = engine_tx.send(event);
        }
    });

    (
        LmaxProducer { sender: api_tx },
        LmaxConsumer { receiver: engine_rx },
    )
}
