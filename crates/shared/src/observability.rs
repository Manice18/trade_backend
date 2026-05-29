//! Unified observability initialization for all binaries
//!
//! Combines tracing (structured logging) and Sentry (error tracking)
//! into a single initialization function that can be used across all services.

use anyhow::Result;
use sentry::ClientInitGuard;
use tracing_subscriber::{fmt, layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

/// Configuration for observability initialization
#[derive(Debug, Clone)]
pub struct ObservabilityConfig {
    /// Service name for Sentry and logs (e.g., "api", "indexer")
    pub service_name: String,

    /// Environment (local, staging, production)
    pub environment: crate::types::Environment,

    /// Enable JSON logging (default: true for production/staging)
    pub json_logging: bool,

    /// Custom log filter (if None, uses RUST_LOG env var or defaults)
    pub log_filter: Option<String>,
}

impl ObservabilityConfig {
    /// Create config for API service
    pub fn api() -> Self {
        let environment = crate::types::Environment::from_env();
        Self {
            service_name: "api".to_string(),
            environment,
            json_logging: !environment.is_local(),
            log_filter: None,
        }
    }

    /// Create config for Indexer service
    pub fn indexer() -> Self {
        let environment = crate::types::Environment::from_env();
        Self {
            service_name: "indexer".to_string(),
            environment,
            json_logging: !environment.is_local(),
            log_filter: None,
        }
    }
}

/// Observability guard that must be kept alive for the application lifetime
pub struct ObservabilityGuard {
    _sentry_guard: Option<ClientInitGuard>,
}

/// Initialize unified observability (tracing + Sentry)
///
/// Returns a guard that MUST be kept alive for the lifetime of the application.
/// Dropping the guard will flush any remaining events to Sentry.
///
/// # Example
/// ```no_run
/// use shared::{init_observability, ObservabilityConfig};
///
/// # fn main() -> anyhow::Result<()> {
/// let _observability_guard = init_observability(ObservabilityConfig::api())?;
/// // Application code here
/// // Guard is dropped on exit, flushing remaining events
/// # Ok(())
/// # }
/// ```
pub fn init_observability(config: ObservabilityConfig) -> Result<ObservabilityGuard> {
    // Load .env file if available
    dotenvy::dotenv().ok();

    // Initialize tracing subscriber
    init_tracing(&config)?;

    // Initialize Sentry
    let sentry_guard = init_sentry(&config);

    tracing::info!(
        service = %config.service_name,
        environment = %config.environment,
        "Observability initialized"
    );

    Ok(ObservabilityGuard {
        _sentry_guard: sentry_guard,
    })
}

/// Initialize tracing with structured logging
fn init_tracing(config: &ObservabilityConfig) -> Result<()> {
    // Build log filter
    let filter_layer = if let Some(custom_filter) = &config.log_filter {
        EnvFilter::try_new(custom_filter)?
    } else {
        EnvFilter::try_from_default_env().unwrap_or_else(|_| {
            format!(
                "{}=debug,tower_http=debug,sqlx=info,aws_sdk_ivs=info",
                config.service_name
            )
            .into()
        })
    };

    // Build format layer (JSON or pretty)
    let registry = tracing_subscriber::registry().with(filter_layer);

    if config.json_logging {
        let fmt_layer = fmt::layer()
            .with_target(true)
            .with_thread_ids(true)
            .with_level(true)
            .with_file(true)
            .with_line_number(true)
            .json();

        registry.with(fmt_layer).init();
    } else {
        let fmt_layer = fmt::layer()
            .with_target(true)
            .with_thread_ids(true)
            .with_level(true)
            .with_file(true)
            .with_line_number(true);

        registry.with(fmt_layer).init();
    }

    tracing::info!(
        service = %config.service_name,
        environment = %config.environment.to_string(),
        log_format = if config.json_logging { "json" } else { "pretty" },
        "Tracing initialized"
    );

    Ok(())
}

/// Initialize Sentry for error tracking and performance monitoring
fn init_sentry(config: &ObservabilityConfig) -> Option<ClientInitGuard> {
    let sentry_dsn = std::env::var("SENTRY_DSN").ok()?;

    // Get traces sample rate from env or use defaults
    let traces_sample_rate: f32 = std::env::var("SENTRY_TRACES_SAMPLE_RATE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(if config.environment.is_production() {
            0.05
        } else {
            0.1
        });

    // Get release from environment or git SHA
    let release = std::env::var("SENTRY_RELEASE")
        .or_else(|_| std::env::var("GIT_SHA"))
        .ok()
        .map(|v| format!("stream-fun-{}@{}", config.service_name, v).into());

    tracing::info!(
        dsn = "***",
        environment = %config.environment.to_string(),
        service = %config.service_name,
        traces_sample_rate = traces_sample_rate,
        release = ?release,
        "Initializing Sentry error tracking"
    );

    let guard = sentry::init((
        sentry_dsn,
        sentry::ClientOptions {
            release,
            environment: Some(config.environment.to_string().into()),
            traces_sample_rate,
            attach_stacktrace: true,
            send_default_pii: false, // Don't send PII by default
            before_send: Some(std::sync::Arc::new(|mut event| {
                // Scrub sensitive data from event
                if let Some(request) = &mut event.request {
                    // Remove Authorization and Cookie headers
                    request.headers.retain(|k, _| {
                        !k.to_lowercase().contains("authorization")
                            && !k.to_lowercase().contains("cookie")
                    });
                }
                Some(event)
            })),
            ..Default::default()
        },
    ));

    // Configure sentry-tracing integration
    let sentry_layer = sentry_tracing::layer();
    tracing_subscriber::registry()
        .with(sentry_layer)
        .try_init()
        .ok(); // Ignore error if already initialized

    tracing::info!("Sentry initialized successfully");
    Some(guard)
}
