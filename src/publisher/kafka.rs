use super::TradePublisher;
use crate::models::Trade;
use async_trait::async_trait;
use rskafka::client::{ClientBuilder, partition::PartitionClient};
use rskafka::record::Record;
use std::sync::Arc;

const TRADES_TOPIC: &str = "exchange.trades";

/// The KafkaPublisher bridges the Matching Engine to the Distributed Kafka Cluster.
/// 
/// It serializes the executed trades and instantly fires them over the network.
/// A completely separate Microservice running on another server takes responsibility
/// for reading this topic and writing the trades to the Database, resulting in a 
/// true stateless Matching Engine architecture.
pub struct KafkaPublisher {
    partition_client: Arc<PartitionClient>,
}

impl KafkaPublisher {
    pub async fn new(brokers: &str) -> Self {
        let client = ClientBuilder::new(vec![brokers.to_string()])
            .build()
            .await
            .expect("Failed to build rskafka client for trades publisher");

        let partition_client = client.partition_client(TRADES_TOPIC, 0, rskafka::client::partition::UnknownTopicHandling::Retry)
            .await
            .expect("Failed to create partition client for trades");

        KafkaPublisher {
            partition_client: Arc::new(partition_client),
        }
    }
}

#[async_trait]
impl TradePublisher for KafkaPublisher {
    async fn publish(&self, trade: Trade) -> Result<(), String> {
        let payload = bincode::serialize(&trade)
            .map_err(|e| format!("Serialization error: {}", e))?;

        let record = Record {
            key: Some(trade.maker_order_id.to_be_bytes().to_vec()),
            value: Some(payload),
            headers: Default::default(),
            timestamp: chrono::Utc::now(),
        };

        self.partition_client.produce(vec![record], rskafka::client::partition::Compression::NoCompression).await
            .map_err(|e| format!("Kafka rskafka send error: {}", e))?;

        Ok(())
    }
}
