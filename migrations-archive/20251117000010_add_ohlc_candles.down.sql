-- Drop ohlc_candles table and related indexes

DROP INDEX IF EXISTS idx_ohlc_candles_pair_interval_bucket;
DROP INDEX IF EXISTS idx_ohlc_candles_bucket_ts;
DROP INDEX IF EXISTS idx_ohlc_candles_pair_interval;
DROP INDEX IF EXISTS idx_ohlc_candles_pair;
DROP TABLE IF EXISTS ohlc_candles;
