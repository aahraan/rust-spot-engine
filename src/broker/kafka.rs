use super::{EventProducer, EventConsumer};
use crate::models::EngineEvent;
use async_trait::async_trait;
use rskafka::client::{ClientBuilder, Client, partition::PartitionClient};
use rskafka::record::Record;
use std::sync::Arc;

const ORDERS_TOPIC: &str = "exchange.orders";

// ─── Producer ───────────────────────────────────────────────────────────────

pub struct KafkaProducer {
    partition_client: Arc<PartitionClient>,
}

impl KafkaProducer {
    /// Creates a new rskafka producer for a specific topic/partition
    pub async fn new(brokers: &str) -> Self {
        let client = ClientBuilder::new(vec![brokers.to_string()])
            .build()
            .await
            .unwrap_or_else(|e| panic!("Failed to build rskafka client: {}", e));

        // Connect to partition 0 of the orders topic
        let partition_client = client.partition_client(ORDERS_TOPIC, 0, rskafka::client::partition::UnknownTopicHandling::Retry)
            .await
            .expect("Failed to create partition client");

        KafkaProducer { 
            partition_client: Arc::new(partition_client) 
        }
    }
}

#[async_trait]
impl EventProducer for KafkaProducer {
    async fn publish(&self, event: EngineEvent) -> Result<(), String> {
        let symbol = match &event {
            EngineEvent::Place(order) => order.symbol.clone(),
            EngineEvent::Cancel(sym, _) => sym.clone(),
        };

        let payload = bincode::serialize(&event)
            .map_err(|e| format!("Serialization error: {}", e))?;

        let record = Record {
            key: Some(symbol.into_bytes()),
            value: Some(payload),
            headers: Default::default(),
            timestamp: chrono::Utc::now(),
        };

        self.partition_client.produce(vec![record], rskafka::client::partition::Compression::NoCompression).await
            .map_err(|e| format!("Kafka rskafka send error: {}", e))?;

        Ok(())
    }
}

// ─── Consumer ───────────────────────────────────────────────────────────────

pub struct KafkaConsumer {
    partition_client: Arc<PartitionClient>,
    current_offset: i64,
}

impl KafkaConsumer {
    pub async fn new(brokers: &str) -> Self {
        let client = ClientBuilder::new(vec![brokers.to_string()])
            .build()
            .await
            .unwrap_or_else(|e| panic!("Failed to build rskafka client: {}", e));

        let partition_client = client.partition_client(ORDERS_TOPIC, 0, rskafka::client::partition::UnknownTopicHandling::Retry)
            .await
            .expect("Failed to create partition client");

        // Start from beginning of stream for recovery
        let initial_offset = 0;

        KafkaConsumer { 
            partition_client: Arc::new(partition_client),
            current_offset: initial_offset,
        }
    }
}

#[async_trait]
impl EventConsumer for KafkaConsumer {
    async fn consume(&mut self) -> Option<EngineEvent> {
        loop {
            // Fetch records from the current offset
            match self.partition_client.fetch_records(self.current_offset, 1..1000, 10_000).await {
                Ok((records, high_watermark)) => {
                    for record_and_offset in records {
                        self.current_offset = record_and_offset.offset + 1;
                        
                        if let Some(payload) = record_and_offset.record.value {
                            if let Ok(event) = bincode::deserialize::<EngineEvent>(&payload) {
                                return Some(event);
                            }
                        }
                    }
                    
                    if self.current_offset >= high_watermark {
                        // Sleep briefly if we've reached the end of the log to prevent busy looping
                        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
                    }
                }
                Err(e) => {
                    eprintln!("rskafka fetch error: {}", e);
                    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
                }
            }
        }
    }
}

// ─── Factory ────────────────────────────────────────────────────────────────

// Because rskafka requires asynchronous initialization, we wrap the factory in a Future.
pub async fn create_kafka_broker() -> (KafkaProducer, KafkaConsumer) {
    let brokers = std::env::var("KAFKA_BROKERS")
        .unwrap_or_else(|_| "127.0.0.1:9092".to_string());

    println!("rskafka (Pure Rust) -> Brokers: {}", brokers);

    let producer = KafkaProducer::new(&brokers).await;
    let consumer = KafkaConsumer::new(&brokers).await;

    (producer, consumer)
}
