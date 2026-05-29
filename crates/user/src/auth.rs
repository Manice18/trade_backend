use anyhow::Result;
use chrono::{Duration, Utc};
use jsonwebtoken::{decode, encode, Algorithm, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};
use std::sync::OnceLock;
use utoipa::ToSchema;

static JWT_CONFIG: OnceLock<JwtConfig> = OnceLock::new();

#[derive(Clone, Debug)]
struct JwtConfig {
    secret: String,
    expiry_hours: i64,
}

impl JwtConfig {
    fn from_env() -> Self {
        let secret = std::env::var("JWT_SECRET")
            .expect("CRITICAL: JWT_SECRET environment variable must be set for token security");

        // Validate that the secret is not using known insecure defaults
        if secret == "your-random-256-bit-secret-key-here"
            || secret == "dev-secret-key-change-in-production"
        {
            panic!("CRITICAL: JWT_SECRET is using an insecure default value. Please set a secure random secret.");
        }

        // Warn if the secret appears too short (less than 32 characters)
        if secret.len() < 32 {
            tracing::warn!(
                secret_length = secret.len(),
                "JWT_SECRET is shorter than recommended minimum of 32 characters. Consider using a longer secret for better security."
            );
        }

        Self {
            secret,
            expiry_hours: std::env::var("JWT_EXPIRY_HOURS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(24),
        }
    }
}

fn get_jwt_config() -> &'static JwtConfig {
    JWT_CONFIG.get_or_init(JwtConfig::from_env)
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct AuthResponse {
    pub token: String,
    pub user: shared::types::User,
}

#[derive(Debug, Serialize, Deserialize)]
struct JwtClaims {
    sub: String, // user_id
    exp: i64,    // expiry timestamp
    iat: i64,    // issued at timestamp
}

pub fn create_jwt_token(user_id: &str) -> Result<String> {
    let config = get_jwt_config();
    let now = Utc::now();
    let claims = JwtClaims {
        sub: user_id.to_string(),
        exp: (now + Duration::hours(config.expiry_hours)).timestamp(),
        iat: now.timestamp(),
    };

    let token = encode(
        &Header::default(),
        &claims,
        &EncodingKey::from_secret(config.secret.as_ref()),
    )?;

    Ok(token)
}

pub fn validate_jwt_token(token: &str) -> Result<String> {
    let config = get_jwt_config();
    let token_data = decode::<JwtClaims>(
        token,
        &DecodingKey::from_secret(config.secret.as_ref()),
        &Validation::new(Algorithm::HS256),
    )?;

    Ok(token_data.claims.sub)
}
