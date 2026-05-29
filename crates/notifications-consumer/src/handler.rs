use anyhow::Result;
use chrono::Utc;
use serde_json::json;
use tracing::{info, warn};
use uuid::Uuid;

use crate::context::AppContext;
use crate::events::NotificationEvent;

/// Internal normalized notification representation
struct ResolvedNotification {
    user_id: Uuid,
    notif_type: &'static str,
    title: String,
    body: String,
    deep_link: Option<String>,
    metadata: serde_json::Value,
    should_push: bool,
    high_priority: bool,
}

/// Enqueue in-app + push jobs into the shared job queue.
async fn enqueue_notification_jobs(ctx: &AppContext, notif: ResolvedNotification) -> Result<()> {
    // Minimal JSON shape expected by api JobProcessor (SendUserNotification)
    let in_app_job = json!({
        "id": Uuid::new_v4(),
        "job_type": {
            "SendUserNotification": {
                "user_id": notif.user_id,
                "notification_type": notif.notif_type,
                "message": notif.body,
                "metadata": notif.metadata,
            }
        },
        "priority": "Normal",
        "status": "Pending",
        "scheduled_at": Utc::now(),
        "started_at": null,
        "completed_at": null,
        "retry_count": 0,
        "max_retries": 3,
        "timeout_seconds": 300,
        "created_by": null,
        "metadata": null,
    });

    // Same for push, only when should_push == true
    let push_job = notif.should_push.then(|| {
        json!({
            "id": Uuid::new_v4(),
            "job_type": {
                "SendPushNotification": {
                    "user_id": notif.user_id,
                    "title": notif.title,
                    "body": notif.body,
                    "data": notif.metadata,
                    "high_priority": notif.high_priority,
                }
            },
            "priority": if notif.high_priority { "High" } else { "Normal" },
            "status": "Pending",
            "scheduled_at": Utc::now(),
            "started_at": null,
            "completed_at": null,
            "retry_count": 0,
            "max_retries": 3,
            "timeout_seconds": 300,
            "created_by": null,
            "metadata": null,
        })
    });

    let in_app_json = serde_json::to_string(&in_app_job)?;
    ctx.cache_service
        .job_queue
        .enqueue("jobs:notifications", &in_app_json)
        .await?;

    if let Some(push_job) = push_job {
        let push_json = serde_json::to_string(&push_job)?;
        ctx.cache_service
            .job_queue
            .enqueue("jobs:notifications", &push_json)
            .await?;
    }

    Ok(())
}

pub async fn handle_event(ctx: &AppContext, event: NotificationEvent) -> Result<()> {
    match event {
        NotificationEvent::TokenEventLaunch {
            creator_id,
            token_mint,
            token_symbol,
        } => {
            info!(
                creator_id = %creator_id,
                token_mint = %token_mint,
                token_symbol = %token_symbol,
                "Handling TokenEventLaunch notification event"
            );
            handle_token_event_launch(ctx, creator_id, token_mint, token_symbol).await?
        }
        NotificationEvent::Follow {
            follower_id,
            followed_id,
        } => {
            info!(
                follower_id = %follower_id,
                followed_id = %followed_id,
                "Handling Follow notification event"
            );
            handle_follow(ctx, follower_id, followed_id).await?
        }
        NotificationEvent::WalletTransaction {
            user_id,
            direction,
            amount,
            currency,
            high_value: _,
        } => {
            info!(
                user_id = %user_id,
                direction = %direction,
                amount,
                currency = %currency,
                "Handling WalletTransaction notification event"
            );
            handle_wallet_transaction(ctx, user_id, direction, amount, currency).await?
        }
        // other variants handled later
        _ => {
            info!(?event, "Unhandled notification event");
        }
    }
    Ok(())
}

async fn handle_token_event_launch(
    ctx: &AppContext,
    creator_id: Uuid,
    token_mint: String,
    token_symbol: String,
) -> Result<()> {
    // 1. Fetch creator (for username)
    let creator = ctx
        .user_queries
        .get_user_by_id(creator_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("Creator {} not found", creator_id))?;

    let creator_username = creator.username.clone();

    // 2. Fetch followers of the creator
    let followers = ctx
        .user_queries
        .get_followers(creator_id)
        .await
        .unwrap_or_default();

    info!(
        creator_id = %creator_id,
        followers_count = followers.len(),
        "Resolved followers for token_event launch"
    );

    if followers.is_empty() {
        info!(creator_id = %creator_id, "No followers to notify for token_event launch");
        return Ok(());
    }

    for follower in followers {
        // 3. Load per-channel notification settings
        let settings = ctx
            .notification_settings_queries
            .get_settings(follower.id)
            .await?;

        // 4. Respect token_event preference
        if !settings.token_event {
            info!(
                follower_id = %follower.id,
                "Skipping token_event launch notification due to settings.token_event = false"
            );
            continue;
        }

        // 5. Build ResolvedNotification
        let title = format!("{} launched a new token", creator_username);
        let body = format!("{} is now live.", token_symbol);

        let notif = ResolvedNotification {
            user_id: follower.id,
            notif_type: "token_event",
            title,
            body,
            deep_link: Some(format!("https://staging.stream.fun/tokens/{}", token_mint)),
            metadata: json!({
                "creator_id": creator_id,
                "token_mint": token_mint,
                "token_symbol": token_symbol,
                "token_url": format!("https://staging.stream.fun/tokens/{}", token_mint),
            }),
            should_push: true,    // table: Push? Yes for token launch to followers
            high_priority: false, // important but not as time-critical as go_live
        };

        // 6. Enqueue jobs
        if let Err(e) = enqueue_notification_jobs(ctx, notif).await {
            warn!(
                error = %e,
                follower_id = %follower.id,
                "Failed to enqueue token_event launch notification jobs"
            );
        } else {
            info!(
                follower_id = %follower.id,
                "Enqueued token_event launch notification jobs"
            );
        }
    }

    Ok(())
}

async fn handle_follow(ctx: &AppContext, follower_id: Uuid, followed_id: Uuid) -> Result<()> {
    // 1. Fetch follower (for username/avatar/etc.)
    let follower = ctx
        .user_queries
        .get_user_by_id(follower_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("Follower {} not found", follower_id))?;

    let follower_username = follower.username.clone();

    // 2. Load per-channel notification settings for the followed user
    let settings = ctx
        .notification_settings_queries
        .get_settings(followed_id)
        .await?;

    // 3. Respect follow preference
    if !settings.follow {
        info!(
            followed_id = %followed_id,
            "Skipping follow notification due to settings.follow = false"
        );
        return Ok(());
    }

    // 4. Build ResolvedNotification for the followed user
    let title = "You have a new follower".to_string();
    let body = format!("{} started following you.", follower_username);

    let notif = ResolvedNotification {
        user_id: followed_id,
        notif_type: "follow",
        title,
        body,
        deep_link: Some(format!("https://staging.stream.fun/users/{}", follower_id)),
        metadata: json!({
            "follower_id": follower_id,
        }),
        should_push: true,    // table: Push? Yes for follow
        high_priority: false, // not as time-critical as go_live
    };

    // 5. Enqueue jobs
    if let Err(e) = enqueue_notification_jobs(ctx, notif).await {
        warn!(
            error = %e,
            follower_id = %follower_id,
            followed_id = %followed_id,
            "Failed to enqueue follow notification jobs"
        );
    } else {
        info!(
            follower_id = %follower_id,
            followed_id = %followed_id,
            "Enqueued follow notification jobs"
        );
    }

    Ok(())
}

async fn handle_wallet_transaction(
    ctx: &AppContext,
    user_id: Uuid,
    direction: String,
    amount: f64,
    currency: String,
) -> Result<()> {
    // Respect user settings.
    let settings = ctx
        .notification_settings_queries
        .get_settings(user_id)
        .await?;
    if !settings.wallet_transaction {
        info!(
            user_id = %user_id,
            "Skipping wallet_transaction notification due to settings.wallet_transaction = false"
        );
        return Ok(());
    }

    let direction_lc = direction.to_lowercase();
    let (title, body, event_kind) = if direction_lc == "received" || direction_lc == "inbound" {
        (
            "Funds received".to_string(),
            format!("You received {:.6} {}", amount, currency),
            "received",
        )
    } else {
        (
            "Funds sent".to_string(),
            format!("You sent {:.6} {}", amount, currency),
            "sent",
        )
    };

    let notif = ResolvedNotification {
        user_id,
        notif_type: "wallet_transaction",
        title,
        body,
        deep_link: Some("https://staging.stream.fun/wallet/activity".to_string()),
        metadata: json!({
            "event": event_kind,
            "amount": amount,
            "currency": currency,
        }),
        // Received: push enabled (per earlier requirement). Sent: in-app only.
        should_push: direction_lc == "received" || direction_lc == "inbound",
        high_priority: false,
    };

    if let Err(e) = enqueue_notification_jobs(ctx, notif).await {
        warn!(
            error = %e,
            user_id = %user_id,
            "Failed to enqueue wallet_transaction notification jobs"
        );
    } else {
        info!(user_id = %user_id, "Enqueued wallet_transaction notification jobs");
    }

    Ok(())
}
