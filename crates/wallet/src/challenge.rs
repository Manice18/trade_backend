use chrono::{DateTime, Duration, Utc};
use uuid::Uuid;

/// Builds a human-readable challenge message that follows the
/// "Sign-In With Solana" convention.
pub fn build_challenge_message(
    wallet_address: &str,
    nonce: &Uuid,
    issued_at: DateTime<Utc>,
) -> String {
    format!(
        "stream.fun wants you to sign in with your Solana account:\n{}\n\nChallenge: {}\nIssued At: {}",
        wallet_address,
        nonce,
        issued_at.to_rfc3339()
    )
}

/// Default expiry duration for wallet challenges.
pub fn default_challenge_expiry() -> Duration {
    Duration::minutes(5)
}
