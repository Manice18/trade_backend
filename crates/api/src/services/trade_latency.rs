use anyhow::Result;
use cache::modules::trading_cache::{TradeLatencyTrace, TradingCache};

const PIPELINE_V2: &str = "v2";

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub fn v2_quote_trace_key(quote_id: &str) -> String {
    TradingCache::trade_latency_key("v2_quote", quote_id)
}

pub fn v2_order_trace_key(order_id: &str) -> String {
    TradingCache::trade_latency_key("v2_order", order_id)
}

pub fn v2_signature_trace_key(signature: &str) -> String {
    TradingCache::trade_latency_key("v2_signature", signature)
}

pub async fn record_v2_quote_completed(
    trading_cache: Option<&TradingCache>,
    quote_id: &str,
    token_mint: &str,
    route_fingerprint: &str,
    expected_out: &str,
    provider_quote: Option<serde_json::Value>,
    api_received_at_ms: i64,
    quote_completed_at_ms: i64,
) {
    let Some(cache) = trading_cache else {
        return;
    };
    let key = v2_quote_trace_key(quote_id);
    let _ = cache
        .update_trade_latency_trace(&key, |trace| {
            if trace.pipeline.is_empty() {
                *trace = TradeLatencyTrace::with_pipeline(PIPELINE_V2);
            }
            trace.quote_id = Some(quote_id.to_string());
            trace.token_mint = Some(token_mint.to_string());
            trace.route_fingerprint = Some(route_fingerprint.to_string());
            trace.expected_out = Some(expected_out.to_string());
            trace.provider_quote = provider_quote.clone();
            trace.api_received_at_ms = Some(api_received_at_ms);
            trace.quote_completed_at_ms = Some(quote_completed_at_ms);
        })
        .await;
}

pub async fn promote_v2_quote_trace_to_order(
    trading_cache: Option<&TradingCache>,
    quote_id: Option<&str>,
    order_id: &str,
    token_mint: &str,
    api_received_at_ms: i64,
    ack_returned_at_ms: i64,
) {
    let Some(cache) = trading_cache else {
        return;
    };

    let mut trace = if let Some(id) = quote_id {
        cache
            .get_trade_latency_trace(&v2_quote_trace_key(id))
            .await
            .ok()
            .flatten()
            .unwrap_or_else(|| TradeLatencyTrace::with_pipeline(PIPELINE_V2))
    } else {
        TradeLatencyTrace::with_pipeline(PIPELINE_V2)
    };
    trace.order_id = Some(order_id.to_string());
    trace.token_mint = Some(token_mint.to_string());
    trace.api_received_at_ms.get_or_insert(api_received_at_ms);
    trace.ack_returned_at_ms = Some(ack_returned_at_ms);
    trace.updated_at_ms = Some(now_ms());

    let order_key = v2_order_trace_key(order_id);
    let _ = cache
        .store_trade_latency_trace(&order_key, &trace, 6 * 3600)
        .await;
}

pub async fn update_v2_order_trace<F>(
    trading_cache: Option<&TradingCache>,
    order_id: &str,
    update: F,
) where
    F: FnOnce(&mut TradeLatencyTrace),
{
    let Some(cache) = trading_cache else {
        return;
    };
    let key = v2_order_trace_key(order_id);
    let _ = cache.update_trade_latency_trace(&key, update).await;
}

pub async fn mirror_v2_order_trace_to_signature(
    trading_cache: Option<&TradingCache>,
    order_id: &str,
    signature: &str,
) {
    let Some(cache) = trading_cache else {
        return;
    };
    let Ok(Some(mut trace)) = cache
        .get_trade_latency_trace(&v2_order_trace_key(order_id))
        .await
    else {
        return;
    };
    trace.signature = Some(signature.to_string());
    trace.updated_at_ms = Some(now_ms());
    let _ = cache
        .store_trade_latency_trace(&v2_signature_trace_key(signature), &trace, 6 * 3600)
        .await;
    let _ = cache
        .store_trade_latency_trace(&v2_order_trace_key(order_id), &trace, 6 * 3600)
        .await;
}

pub async fn load_trade_latency_trace(
    trading_cache: &TradingCache,
    key: &str,
) -> Result<Option<TradeLatencyTrace>> {
    trading_cache.get_trade_latency_trace(key).await
}
