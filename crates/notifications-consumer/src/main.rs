use anyhow::Result;
use tracing::info;

mod config;
mod consumer;
mod context;
mod events;
mod handler;

use crate::config::NotificationsConfig;
use crate::consumer::NotificationsConsumer;
use crate::context::AppContext;

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize rustls crypto provider before any TLS operations.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    tracing_subscriber::fmt::init();

    let ensure_topics_only = std::env::args().any(|arg| arg == "--ensure-topics-only");
    let config = NotificationsConfig::from_env();
    if !config.enabled {
        info!("NOTIFICATIONS_REDPANDA_ENABLED is false; exiting notifications-consumer");
        return Ok(());
    }

    NotificationsConsumer::ensure_topics(&config).await?;
    if ensure_topics_only {
        info!("Ensured notification topics successfully");
        return Ok(());
    }

    let database_url =
        std::env::var("DATABASE_URL").expect("DATABASE_URL must be set for notifications-consumer");
    let ctx = AppContext::new(&database_url).await?;

    let consumer = NotificationsConsumer::new(&config, ctx.clone())?;
    consumer.run().await
}
