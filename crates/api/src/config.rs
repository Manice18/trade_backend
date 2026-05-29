use anyhow::Result;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

/// Initialize Sentry for error tracking and performance monitoring
/// Returns a ClientInitGuard that must be kept alive for the lifetime of the application
#[allow(dead_code)]
pub fn init_sentry() -> Option<sentry::ClientInitGuard> {
    let sentry_dsn = std::env::var("SENTRY_DSN").ok()?;

    let environment = shared::types::Environment::from_env();
    let environment_str = environment.to_string();

    // Get traces sample rate from env or use defaults
    let traces_sample_rate: f32 = std::env::var("SENTRY_TRACES_SAMPLE_RATE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(if environment.is_production() {
            0.05
        } else {
            0.1
        });

    // Get release from environment or git SHA
    let release = std::env::var("SENTRY_RELEASE")
        .or_else(|_| std::env::var("GIT_SHA"))
        .ok()
        .map(|v| format!("stream-fun@{v}").into());

    tracing::info!(
        dsn = "***",
        environment = %environment_str,
        traces_sample_rate = traces_sample_rate,
        release = ?release,
        "Initializing Sentry error tracking"
    );

    let guard = sentry::init((
        sentry_dsn,
        sentry::ClientOptions {
            release,
            environment: Some(environment_str.into()),
            traces_sample_rate,
            attach_stacktrace: true,
            send_default_pii: false, // Don't send PII by default
            before_send: Some(std::sync::Arc::new(|mut event| {
                // Scrub sensitive data from event
                if let Some(request) = &mut event.request {
                    // Remove Authorization headers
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

pub fn get_database_url() -> String {
    std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgresql://postgres:password@localhost:5432/streamfun".to_string())
}

pub fn get_server_config() -> (String, String) {
    let port = std::env::var("PORT").unwrap_or_else(|_| "3000".to_string());
    let addr = format!("0.0.0.0:{port}");
    (port, addr)
}

#[derive(Debug, Clone)]
pub struct S3Config {
    pub bucket: String,
    #[allow(dead_code)]
    pub region: String,
    pub cloudfront_domain: Option<String>,
}

impl S3Config {
    pub fn from_env() -> Result<Self> {
        let bucket =
            std::env::var("AWS_S3_BUCKET").unwrap_or_else(|_| "streamfun-recordings".to_string());

        let region = std::env::var("AWS_S3_REGION")
            .or_else(|_| std::env::var("AWS_REGION"))
            .unwrap_or_else(|_| "us-east-1".to_string());

        let cloudfront_domain = std::env::var("AWS_CLOUDFRONT_DOMAIN").ok();

        Ok(Self {
            bucket,
            region,
            cloudfront_domain,
        })
    }
}

#[derive(Debug, Clone)]
pub struct CorsConfig {
    pub allowed_origins: Vec<String>,
    pub allow_credentials: bool,
}

impl CorsConfig {
    pub fn from_env(environment: shared::types::Environment) -> Self {
        match environment {
            shared::types::Environment::Local => {
                let origins = std::env::var("CORS_ALLOWED_ORIGINS")
                    .unwrap_or_else(|_| {
                        "http://localhost:8080,http://localhost:3001,http://127.0.0.1:8080"
                            .to_string()
                    })
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .collect();

                Self {
                    allowed_origins: origins,
                    allow_credentials: true,
                }
            }
            shared::types::Environment::Staging => {
                let origins = std::env::var("CORS_ALLOWED_ORIGINS")
                    .expect("CORS_ALLOWED_ORIGINS required in staging environment")
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .collect();

                Self {
                    allowed_origins: origins,
                    allow_credentials: true,
                }
            }
            shared::types::Environment::Production => {
                let origins = std::env::var("CORS_ALLOWED_ORIGINS")
                    .expect("CORS_ALLOWED_ORIGINS required in production environment")
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .collect();

                Self {
                    allowed_origins: origins,
                    allow_credentials: false,
                }
            }
        }
    }
}

/// Configuration for MoonPay fiat-to-crypto integration
#[derive(Debug, Clone)]
pub struct MoonPayConfig {
    /// Secret key for URL signing and API auth (sk_xxx)
    pub secret_key: String,
    /// Public key for URL validation (pk_xxx)
    pub public_key: String,
    /// Environment: "sandbox" or "production"
    pub environment: String,
    /// Optional webhook secret for signature verification
    pub webhook_secret: Option<String>,
    /// Base API URL
    pub api_url: String,
}

impl MoonPayConfig {
    /// Create config from environment variables
    ///
    /// Required:
    /// - MOONPAY_SECRET_KEY: Secret key for URL signing and API auth
    /// - MOONPAY_PUBLIC_KEY: Public key for URL validation
    ///
    /// Optional:
    /// - MOONPAY_ENVIRONMENT: "sandbox" or "production" (default: "sandbox")
    /// - MOONPAY_WEBHOOK_SECRET: Webhook signature verification secret
    pub fn from_env() -> Result<Self> {
        let secret_key = std::env::var("MOONPAY_SECRET_KEY")
            .map_err(|_| anyhow::anyhow!("MOONPAY_SECRET_KEY is required"))?;
        let public_key = std::env::var("MOONPAY_PUBLIC_KEY")
            .map_err(|_| anyhow::anyhow!("MOONPAY_PUBLIC_KEY is required"))?;
        let environment =
            std::env::var("MOONPAY_ENVIRONMENT").unwrap_or_else(|_| "sandbox".to_string());
        let webhook_secret = std::env::var("MOONPAY_WEBHOOK_SECRET").ok();

        Ok(Self {
            secret_key,
            public_key,
            environment,
            webhook_secret,
            api_url: "https://api.moonpay.com".to_string(),
        })
    }

    /// Get list of valid widget hosts
    pub fn valid_widget_hosts(&self) -> &'static [&'static str] {
        &["buy.moonpay.com", "buy-sandbox.moonpay.com"]
    }
}
