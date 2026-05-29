use tracing::info;
use trading_stream::run_read_model_transformer_service;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("trading_stream=info".parse().unwrap()),
        )
        .init();
    info!("Starting Trading Transformer Service");
    run_read_model_transformer_service().await
}
