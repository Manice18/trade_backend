use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OhlcEvent {
    pub token_mint: String,
    pub interval_ms: i64,
    pub bucket_ts: i64,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: Decimal,
    pub vwap: Decimal,
    pub trade_count: u32,
    pub updated_at: i64,
}

impl OhlcEvent {
    /// Unique key for this candle
    pub fn key(&self) -> String {
        format!(
            "{}:{}:{}",
            self.token_mint, self.interval_ms, self.bucket_ts
        )
    }
}
