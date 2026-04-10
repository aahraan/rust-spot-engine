mod models;
mod orderbook;
mod wal;
mod engine;
mod api;
mod broker;
mod publisher;
mod persister;

use std::sync::Arc;
use tokio::sync::{Mutex, RwLock, mpsc};
use std::collections::HashMap;
use std::env;

#[tokio::main]
async fn main() {
    println!("Starting Rust Trade Engine...");
    
    // Initialize the Shared Memory spaces for all markets
    let recovered_books = wal::recover_all_markets().unwrap_or_else(|e| {
        println!("Failed to recover markets: {}", e);
        HashMap::new()
    });
    
    let mut max_id: u64 = 0;
    for book in recovered_books.values() {
        let b_max = book.max_order_id();
        if b_max > max_id { max_id = b_max; }
    }
    
    let markets = Arc::new(RwLock::new(recovered_books));
    
    // Check Environment Variable for Broker Type
    let broker_type = env::var("BROKER_TYPE").unwrap_or_else(|_| "lmax".to_string());
    println!("Initializing Message Broker: {}", broker_type.to_uppercase());

    let (producer, consumer) = match broker_type.as_str() {
        "kafka" => {
            let (p, c) = broker::kafka::create_kafka_broker().await;
            (Arc::new(p) as Arc<dyn broker::EventProducer>, Box::new(c) as Box<dyn broker::EventConsumer>)
        }
        "lmax" | _ => {
            let (p, c) = broker::lmax::create_lmax_broker();
            (Arc::new(p) as Arc<dyn broker::EventProducer>, Box::new(c) as Box<dyn broker::EventConsumer>)
        }
    };

    // Check Environment Variable for Trade Publisher
    let publisher_type = env::var("TRADE_PUBLISHER").unwrap_or_else(|_| "mpsc".to_string());
    println!("Initializing Trade Publisher: {}", publisher_type.to_uppercase());

    let publisher: Box<dyn publisher::TradePublisher> = match publisher_type.as_str() {
        "kafka" => {
            let brokers = env::var("KAFKA_BROKERS").unwrap_or_else(|_| "127.0.0.1:9092".to_string());
            Box::new(publisher::kafka::KafkaPublisher::new(&brokers).await)
        }
        "mpsc" | _ => {
            let (tx, rx) = mpsc::unbounded_channel();
            // Spawn the local Postgres Persister on a background thread
            tokio::spawn(async move {
                persister::run_postgres_worker(rx).await;
            });
            Box::new(publisher::mpsc::MpscPublisher::new(tx))
        }
    };

    // Setup state
    let next_order_id = Arc::new(Mutex::new(max_id + 1));
    
    // Spawn the Engine Actor task (Consumer)
    let engine_markets = Arc::clone(&markets);
    tokio::spawn(async move {
        engine::run(consumer, publisher, engine_markets).await;
    });
    
    // Mount the API router (Producer)
    let state = (producer, markets, next_order_id);
    let app = api::router().with_state(state);

    // Start listening
    let port = env::var("PORT").unwrap_or_else(|_| "3000".to_string());
    let addr = format!("0.0.0.0:{}", port);
    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();
    println!("Server listening on http://{}", addr);
    axum::serve(listener, app).await.unwrap();
}
