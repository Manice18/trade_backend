//! Privy API client for delegated wallet authentication and signing.
//!
//! This crate provides a client for interacting with Privy's REST API to:
//! - Verify access tokens
//! - Get user information
//! - Sign messages and transactions on behalf of users (with delegation)
//!
//! # Example
//!
//! ```rust,ignore
//! use privy::PrivyClient;
//!
//! let client = PrivyClient::from_env()?;
//!
//! // Verify a token from the frontend
//! let claims = client.verify_access_token("privy-access-token").await?;
//! println!("User ID: {}", claims.sub);
//!
//! // Get full user info including wallet
//! let user = client.get_user(&claims.sub).await?;
//! if let Some(wallet) = user.embedded_wallet() {
//!     println!("Wallet: {}", wallet.address.as_deref().unwrap_or("none"));
//! }
//! ```

pub mod client;
pub mod config;
pub mod error;
pub mod types;

pub use client::PrivyClient;
pub use config::PrivyConfig;
pub use error::PrivyError;
pub use types::*;
