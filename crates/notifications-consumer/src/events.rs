use serde::Deserialize;
use uuid::Uuid;

/// Domain-level notification events produced by upstream services and written to Redpanda.
#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum NotificationEvent {
    TokenEventLaunch {
        creator_id: Uuid,
        token_mint: String,
        token_symbol: String,
    },
    TokenEventMilestone {
        token_mint: String,
        token_symbol: String,
        milestone_value: Option<f64>,
    },
    WalletTransaction {
        user_id: Uuid,
        direction: String,
        amount: f64,
        currency: String,
        high_value: bool,
    },
    AccountUpdate {
        user_id: Uuid,
        event: String,
    },
    SystemCritical {
        user_ids: Vec<Uuid>,
        message: String,
    },
    Follow {
        follower_id: Uuid,
        followed_id: Uuid,
    },
}
