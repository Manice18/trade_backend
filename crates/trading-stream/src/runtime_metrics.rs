use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Default)]
pub struct RuntimeMetrics {
    last_trade_consumed_at_ms: AtomicU64,
    last_ohlc_flush_at_ms: AtomicU64,
    ohlc_flush_failures_total: AtomicU64,
}

impl RuntimeMetrics {
    pub fn record_trade_consumed_now(&self) {
        self.last_trade_consumed_at_ms
            .store(now_ms_u64(), Ordering::Relaxed);
    }

    pub fn record_ohlc_flush_now(&self) {
        self.last_ohlc_flush_at_ms
            .store(now_ms_u64(), Ordering::Relaxed);
    }

    pub fn increment_ohlc_flush_failure(&self) {
        self.ohlc_flush_failures_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn export_prometheus(&self) -> String {
        let mut output = String::new();

        output.push_str(
            "\n# HELP trading_stream_last_trade_consumed_at_ms Last time the read-model transformer consumed a confirmed trade in ms since epoch\n",
        );
        output.push_str("# TYPE trading_stream_last_trade_consumed_at_ms gauge\n");
        output.push_str(&format!(
            "trading_stream_last_trade_consumed_at_ms {}\n",
            self.last_trade_consumed_at_ms.load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP trading_stream_last_ohlc_flush_at_ms Last time the read-model transformer flushed OHLC candles in ms since epoch\n",
        );
        output.push_str("# TYPE trading_stream_last_ohlc_flush_at_ms gauge\n");
        output.push_str(&format!(
            "trading_stream_last_ohlc_flush_at_ms {}\n",
            self.last_ohlc_flush_at_ms.load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP trading_stream_ohlc_flush_failures_total Total read-model transformer OHLC flush failures\n",
        );
        output.push_str("# TYPE trading_stream_ohlc_flush_failures_total counter\n");
        output.push_str(&format!(
            "trading_stream_ohlc_flush_failures_total {}\n",
            self.ohlc_flush_failures_total.load(Ordering::Relaxed)
        ));

        output
    }
}

fn now_ms_u64() -> u64 {
    chrono::Utc::now().timestamp_millis().max(0) as u64
}

static RUNTIME_METRICS: std::sync::OnceLock<RuntimeMetrics> = std::sync::OnceLock::new();

pub fn runtime_metrics() -> &'static RuntimeMetrics {
    RUNTIME_METRICS.get_or_init(RuntimeMetrics::default)
}

pub fn record_trade_consumed_now() {
    runtime_metrics().record_trade_consumed_now();
}

pub fn record_ohlc_flush_now() {
    runtime_metrics().record_ohlc_flush_now();
}

pub fn increment_ohlc_flush_failure() {
    runtime_metrics().increment_ohlc_flush_failure();
}

pub fn export_prometheus() -> String {
    runtime_metrics().export_prometheus()
}
