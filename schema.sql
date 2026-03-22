-- schema.sql
-- This file contains the PostgreSQL schema required for the rust-trade-engine.
-- If starting the engine with TRADE_PUBLISHER=mpsc, this table is required.

CREATE TABLE IF NOT EXISTS trades (
    id SERIAL PRIMARY KEY,
    maker_order_id BIGINT NOT NULL,
    taker_order_id BIGINT NOT NULL,
    price BIGINT NOT NULL,
    quantity BIGINT NOT NULL,
    executed_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- Optional: Create an index on executed_at to quickly query recent trades
CREATE INDEX IF NOT EXISTS idx_trades_executed_at ON trades(executed_at DESC);
