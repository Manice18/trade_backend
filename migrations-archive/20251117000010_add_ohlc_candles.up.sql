-- Create ohlc_candles table for storing OHLC (Open, High, Low, Close) candle data
-- This table stores aggregated price and volume data for trading pairs at different time intervals

CREATE TABLE IF NOT EXISTS ohlc_candles (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    pair VARCHAR(44) NOT NULL,  -- Token mint address (trading pair identifier)
    interval_ms BIGINT NOT NULL,  -- Time interval in milliseconds (e.g., 1000 for 1s, 60000 for 1m)
    bucket_ts BIGINT NOT NULL,  -- Bucket start timestamp in milliseconds
    open NUMERIC(30, 9) NOT NULL,  -- Opening price
    high NUMERIC(30, 9) NOT NULL,  -- Highest price in the bucket
    low NUMERIC(30, 9) NOT NULL,  -- Lowest price in the bucket
    close NUMERIC(30, 9) NOT NULL,  -- Closing price
    volume NUMERIC(30, 9) NOT NULL,  -- Total volume in the bucket
    vwap NUMERIC(30, 9) NOT NULL,  -- Volume-weighted average price
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    
    -- Unique constraint on pair, interval, and bucket timestamp
    UNIQUE(pair, interval_ms, bucket_ts)
);

-- Indexes for performance
CREATE INDEX idx_ohlc_candles_pair ON ohlc_candles(pair);
CREATE INDEX idx_ohlc_candles_pair_interval ON ohlc_candles(pair, interval_ms);
CREATE INDEX idx_ohlc_candles_bucket_ts ON ohlc_candles(bucket_ts DESC);
CREATE INDEX idx_ohlc_candles_pair_interval_bucket ON ohlc_candles(pair, interval_ms, bucket_ts DESC);
