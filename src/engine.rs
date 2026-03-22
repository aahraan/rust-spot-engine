use crate::models::EngineEvent;
use crate::orderbook::OrderBook;
use crate::broker::EventConsumer;
use crate::publisher::TradePublisher;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

pub type SharedMarkets = Arc<RwLock<HashMap<String, OrderBook>>>;

pub async fn run(mut consumer: Box<dyn EventConsumer>, publisher: Box<dyn TradePublisher>, markets: SharedMarkets) {
    while let Some(event) = consumer.consume().await {
        let mut write_guard = markets.write().await;
        
        match event {
            EngineEvent::Place(order) => {
                let book = write_guard.entry(order.symbol.clone()).or_insert_with(OrderBook::new);
                let trades = book.process_order(order);
                
                // Instantly blast the trades to the background publisher queue
                // The Matching Engine does NOT block on Database IO!
                for trade in trades {
                    let _ = publisher.publish(trade).await;
                }
            }
            EngineEvent::Cancel(symbol, order_id) => {
                if let Some(book) = write_guard.get_mut(&symbol) {
                    let _ = book.cancel_order(order_id);
                }
            }
            }
        }
    }
}
