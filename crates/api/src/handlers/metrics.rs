use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
};

use crate::metrics::{
    graph_realtime_metrics, sol_price_metrics, trading_lifecycle_metrics,
    trading_protection_metrics, user_balance_ws_metrics,
};
use crate::state::AppState;

/// Handler for Prometheus metrics endpoint
pub async fn metrics_handler(State(state): State<AppState>) -> Response {
    let mut output = String::new();

    // Export job metrics if available
    if let Some(metrics_service) = &state.job_metrics_service {
        match metrics_service.export_prometheus_metrics().await {
            Ok(job_output) => {
                output.push_str(&job_output);
            }
            Err(e) => {
                tracing::error!(error = %e, "Failed to export job metrics");
            }
        }
    }

    // Export chart metrics (always available)
    let chart_output = state.chart_metrics.export_prometheus().await;
    output.push_str(&chart_output);

    // Export trading protection metrics
    let trading_protection_output = trading_protection_metrics().export_prometheus();
    output.push_str(&trading_protection_output);

    // Export trading lifecycle metrics
    let trading_lifecycle_output = trading_lifecycle_metrics().export_prometheus();
    output.push_str(&trading_lifecycle_output);

    // Export SOL price fallback metrics
    let sol_price_output = sol_price_metrics().export_prometheus();
    output.push_str(&sol_price_output);

    // Export user balance WS publication metrics
    let user_balance_ws_output = user_balance_ws_metrics().export_prometheus();
    output.push_str(&user_balance_ws_output);

    // Export realtime graph metrics
    let graph_realtime_output = graph_realtime_metrics().export_prometheus();
    output.push_str(&graph_realtime_output);

    // Export read-model transformer runtime metrics
    output.push_str(&trading_stream::runtime_metrics::export_prometheus());

    if let Some(trading_cache) = state.trading_cache.as_ref() {
        output.push_str(&format!(
            "\n# HELP ws_pubsub_dispatcher_enabled Whether the OHLC/token dispatcher is enabled\n# TYPE ws_pubsub_dispatcher_enabled gauge\nws_pubsub_dispatcher_enabled {}\n",
            if trading_cache.has_dispatcher() { 1 } else { 0 }
        ));

        match trading_cache.dispatcher_stats().await {
            Ok(Some(stats)) => {
                output.push_str(
                    "\n# HELP ws_pubsub_dispatcher_active_channels Current active dispatcher channels\n# TYPE ws_pubsub_dispatcher_active_channels gauge\n",
                );
                output.push_str(&format!(
                    "ws_pubsub_dispatcher_active_channels {}\n",
                    stats.active_channels
                ));
                output.push_str(
                    "\n# HELP ws_pubsub_dispatcher_total_subscribers Current total dispatcher subscribers\n# TYPE ws_pubsub_dispatcher_total_subscribers gauge\n",
                );
                output.push_str(&format!(
                    "ws_pubsub_dispatcher_total_subscribers {}\n",
                    stats.total_subscribers
                ));
                output.push_str(
                    "\n# HELP ws_pubsub_dispatcher_messages_dispatched_total Total messages dispatched by the shared pubsub dispatcher\n# TYPE ws_pubsub_dispatcher_messages_dispatched_total counter\n",
                );
                output.push_str(&format!(
                    "ws_pubsub_dispatcher_messages_dispatched_total {}\n",
                    stats.messages_dispatched
                ));
                output.push_str(
                    "\n# HELP ws_pubsub_dispatcher_subscribe_calls_total Total subscribe calls received by the shared pubsub dispatcher\n# TYPE ws_pubsub_dispatcher_subscribe_calls_total counter\n",
                );
                output.push_str(&format!(
                    "ws_pubsub_dispatcher_subscribe_calls_total {}\n",
                    stats.subscribe_calls
                ));
                output.push_str(
                    "\n# HELP ws_pubsub_dispatcher_unsubscribe_calls_total Total unsubscribe calls received by the shared pubsub dispatcher\n# TYPE ws_pubsub_dispatcher_unsubscribe_calls_total counter\n",
                );
                output.push_str(&format!(
                    "ws_pubsub_dispatcher_unsubscribe_calls_total {}\n",
                    stats.unsubscribe_calls
                ));
                output.push_str(
                    "\n# HELP ws_pubsub_dispatcher_failed_unsubscribe_retries_total Total unsubscribe attempts that required retry in the shared pubsub dispatcher\n# TYPE ws_pubsub_dispatcher_failed_unsubscribe_retries_total counter\n",
                );
                output.push_str(&format!(
                    "ws_pubsub_dispatcher_failed_unsubscribe_retries_total {}\n",
                    stats.failed_unsubscribe_retries
                ));
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(error = %error, "Failed to export pubsub dispatcher metrics");
            }
        }
    }

    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        output,
    )
        .into_response()
}
