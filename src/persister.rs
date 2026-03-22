use crate::models::Trade;
use sqlx::postgres::PgPoolOptions;
use tokio::sync::mpsc::UnboundedReceiver;
use std::env;

/// The Background Persister Worker
/// 
/// This task lives on its own Tokio Thread. It continuously pulls highly-sensitive
/// executed Trade records from the fast Lock-Free Memory Queue and permanently
/// stores them in the PostgreSQL database.
/// 
/// If the database slows down or crashes, the memory queue absorbs the shock,
/// keeping the Matching Engine running at 100% speed.
pub async fn run_postgres_worker(mut rx: UnboundedReceiver<Trade>) {
    let _ = dotenvy::dotenv();

    // 1. Establish massive async connection pool to PostgreSQL
    let db_url = env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:password@localhost/exchange".to_string());
    
    println!("Connecting Trade Persister to PostgreSQL at {}", db_url);
    
    let pool = match PgPoolOptions::new()
        .max_connections(20)
        .connect(&db_url)
        .await 
    {
        Ok(p) => p,
        Err(e) => {
            eprintln!("CRITICAL ERROR: Failed to connect to PostgreSQL. Persister shutting down. ({})", e);
            return;
        }
    };

    // Ensure the table exists on startup
    let setup_sql = "
    CREATE TABLE IF NOT EXISTS trades (
        id SERIAL PRIMARY KEY,
        maker_order_id BIGINT NOT NULL,
        taker_order_id BIGINT NOT NULL,
        price BIGINT NOT NULL,
        quantity BIGINT NOT NULL,
        executed_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
    );";

    if let Err(e) = sqlx::query(setup_sql).execute(&pool).await {
        eprintln!("CRITICAL ERROR: Failed to initialize trades table: {}", e);
        return;
    }

    println!("Trade Persister locked into PostgreSQL. Awaiting executions...");

    // 2. Continuous Loop draining the internal channel
    while let Some(trade) = rx.recv().await {
        // Execute the insert asynchronously
        // We use query() instead of query!() to avoid compile-time DB dependency
        let result = sqlx::query(
            "INSERT INTO trades (maker_order_id, taker_order_id, price, quantity) VALUES ($1, $2, $3, $4)"
        )
        .bind(trade.maker_order_id as i64)
        .bind(trade.taker_order_id as i64)
        .bind(trade.price as i64)
        .bind(trade.quantity as i64)
        .execute(&pool)
        .await;

        if let Err(e) = result {
            eprintln!("Failed to insert trade {} into Postgres: {}", trade.maker_order_id, e);
        } else {
            println!("🔒 Trade {} physically secured in Postgres", trade.maker_order_id);
        }
    }
}
