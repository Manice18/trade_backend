pub mod admin;
pub mod config;
pub mod consumer;
pub mod producer;
pub mod runtime_metrics;
pub mod schema;
pub mod service;
pub mod transform;

// Re-exports
pub use admin::ensure_topics;
pub use config::RedpandaConfig;
pub use producer::aggregation_producer::AggregationProducer;
pub use producer::create_producer::CreateProducer;
pub use producer::market_snapshot_producer::MarketSnapshotProducer;
pub use producer::ohlc_producer::OhlcProducer;
pub use producer::trade_completed_producer::TradeCompletedProducer;
pub use producer::trade_execution_attempt_producer::TradeExecutionAttemptProducer;
pub use producer::trade_producer::TradeProducer;
pub use producer::trade_submit_requested_producer::TradeSubmitRequestedProducer;
pub use schema::aggregation_event::AggregationEvent;
pub use schema::market_snapshot_event::{MarketSnapshotEvent, MarketSnapshotPointEvent};
pub use schema::ohlc_event::OhlcEvent;
pub use schema::token_event::TokenCreationEvent;
pub use schema::trade_completed_event::TradeCompletedEvent;
pub use schema::trade_event::{TradeEvent, TradeType};
pub use schema::trade_execution_attempt_event::TradeExecutionAttemptEvent;
pub use schema::trade_submit_requested_event::{
    QueuedTradeOrderCreatePayload, TradeFlowFamily, TradeSubmitRequestedEvent,
};

// Consumer exports
pub use consumer::{
    AggregationConsumer, AggregationConsumerConfig, BatchWriterConfig, MarketSnapshotConsumer,
    MarketSnapshotConsumerConfig, OhlcConsumer, OhlcConsumerConfig, PostgresBatchWriter,
    TradeCompletedConsumer, TradeCompletedConsumerConfig, TradeConsumer, TradeConsumerConfig,
    TradeExecutionAttemptConsumer, TradeExecutionAttemptConsumerConfig,
    TradeSubmitRequestedConsumer, TradeSubmitRequestedConsumerConfig,
};

pub use service::run_read_model_transformer_service;

// Transform exports
pub use transform::{
    BatchedOhlcTransformer, CompletedCandle, MetricsTransformer, OhlcTransformer,
    TrendingTransformer, BATCH_FLUSH_INTERVAL_MS, MAX_PENDING_UPDATES,
};

// Future trading exports
pub use schema::token_launch::{LaunchStatus, TokenLaunchRequest};
pub use schema::trade_execution::{ExecutionStatus, TradeExecution};
pub use schema::trade_order::{OrderStatus, OrderType, TradeOrder};
