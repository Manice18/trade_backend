use anyhow::Result;
use chrono::{DateTime, Utc};
use sqlx::Row;
use uuid::Uuid;

use crate::config::DatabaseManager;

/// Single persisted notification for a user.
#[derive(Debug, Clone)]
pub struct NotificationRecord {
    pub id: Uuid,
    pub user_id: Uuid,
    pub notification_type: String,
    pub title: String,
    pub body: String,
    pub is_read: bool,
    pub deep_link: Option<String>,
    pub actor_user_id: Option<Uuid>,
    pub metadata: Option<serde_json::Value>,
    pub created_at: DateTime<Utc>,
}

/// Per-user notification preferences (excluding go_live which lives on user_profiles).
#[derive(Debug, Clone)]
pub struct UserNotificationSettings {
    pub user_id: Uuid,
    pub follow: bool,
    pub token_event: bool,
    pub wallet_transaction: bool,
    pub account_update: bool,
    pub system_critical: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Registered push device (FCM).
#[derive(Debug, Clone)]
pub struct PushDeviceRecord {
    pub id: Uuid,
    pub user_id: Uuid,
    pub token: String,
    pub platform: String,
    pub token_type: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Clone)]
pub struct NotificationQueries {
    db_manager: DatabaseManager,
}

impl NotificationQueries {
    pub fn new(db_manager: DatabaseManager) -> Self {
        Self { db_manager }
    }

    /// Create and persist a new notification.
    pub async fn create_notification(
        &self,
        user_id: Uuid,
        notification_type: &str,
        title: &str,
        body: &str,
        deep_link: Option<&str>,
        actor_user_id: Option<Uuid>,
        metadata: Option<serde_json::Value>,
    ) -> Result<NotificationRecord> {
        let id = Uuid::new_v4();
        let row = sqlx::query(
            r#"
            INSERT INTO user_notifications (
                id,
                user_id,
                notification_type,
                title,
                body,
                is_read,
                deep_link,
                actor_user_id,
                metadata,
                created_at
            )
            VALUES ($1, $2, $3, $4, $5, FALSE, $6, $7, $8, NOW())
            RETURNING
                id,
                user_id,
                notification_type,
                title,
                body,
                is_read,
                deep_link,
                actor_user_id,
                metadata,
                created_at
            "#,
        )
        .bind(id)
        .bind(user_id)
        .bind(notification_type)
        .bind(title)
        .bind(body)
        .bind(deep_link)
        .bind(actor_user_id)
        .bind(metadata)
        .fetch_one(self.db_manager.write_pool())
        .await?;

        Ok(NotificationRecord {
            id: row.get("id"),
            user_id: row.get("user_id"),
            notification_type: row.get("notification_type"),
            title: row.get("title"),
            body: row.get("body"),
            is_read: row.get("is_read"),
            deep_link: row.get("deep_link"),
            actor_user_id: row.get("actor_user_id"),
            metadata: row.get("metadata"),
            created_at: row.get("created_at"),
        })
    }

    /// List notifications for a user with keyset pagination.
    ///
    /// If `cursor` is provided, returns items strictly before (created_at, id).
    /// Returns (notifications, has_more, total_unread).
    pub async fn list_notifications(
        &self,
        user_id: Uuid,
        cursor: Option<(DateTime<Utc>, Uuid)>,
        limit: i64,
        unread_only: bool,
    ) -> Result<(Vec<NotificationRecord>, bool, i64)> {
        let limit_plus_one = (limit.max(1)).min(100) + 1;

        let rows = if let Some((cursor_created_at, cursor_id)) = cursor {
            sqlx::query(
                r#"
                SELECT
                    id,
                    user_id,
                    notification_type,
                    title,
                    body,
                    is_read,
                    deep_link,
                    actor_user_id,
                    metadata,
                    created_at
                FROM user_notifications
                WHERE user_id = $1
                  AND ($4 = FALSE OR is_read = FALSE)
                  AND (
                        created_at < $2
                        OR (created_at = $2 AND id < $3)
                  )
                ORDER BY created_at DESC, id DESC
                LIMIT $5
                "#,
            )
            .bind(user_id)
            .bind(cursor_created_at)
            .bind(cursor_id)
            .bind(unread_only)
            .bind(limit_plus_one)
            .fetch_all(self.db_manager.read_pool())
            .await?
        } else {
            sqlx::query(
                r#"
                SELECT
                    id,
                    user_id,
                    notification_type,
                    title,
                    body,
                    is_read,
                    deep_link,
                    actor_user_id,
                    metadata,
                    created_at
                FROM user_notifications
                WHERE user_id = $1
                  AND ($2 = FALSE OR is_read = FALSE)
                ORDER BY created_at DESC, id DESC
                LIMIT $3
                "#,
            )
            .bind(user_id)
            .bind(unread_only)
            .bind(limit_plus_one)
            .fetch_all(self.db_manager.read_pool())
            .await?
        };

        let has_more = rows.len() as i64 > limit;
        let rows = rows.into_iter().take(limit as usize).collect::<Vec<_>>();

        let notifications = rows
            .into_iter()
            .map(|row| NotificationRecord {
                id: row.get("id"),
                user_id: row.get("user_id"),
                notification_type: row.get("notification_type"),
                title: row.get("title"),
                body: row.get("body"),
                is_read: row.get("is_read"),
                deep_link: row.get("deep_link"),
                actor_user_id: row.get("actor_user_id"),
                metadata: row.get("metadata"),
                created_at: row.get("created_at"),
            })
            .collect::<Vec<_>>();

        let total_unread: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)
            FROM user_notifications
            WHERE user_id = $1 AND is_read = FALSE
            "#,
        )
        .bind(user_id)
        .fetch_one(self.db_manager.read_pool())
        .await
        .unwrap_or(0);

        Ok((notifications, has_more, total_unread))
    }

    /// Count unread notifications for badge polling.
    pub async fn count_unread(&self, user_id: Uuid) -> Result<i64> {
        let count: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)
            FROM user_notifications
            WHERE user_id = $1 AND is_read = FALSE
            "#,
        )
        .bind(user_id)
        .fetch_one(self.db_manager.read_pool())
        .await
        .unwrap_or(0);

        Ok(count)
    }

    /// Mark specific notifications as read for a user. Returns number of rows affected.
    pub async fn mark_notifications_read(
        &self,
        user_id: Uuid,
        notification_ids: &[Uuid],
    ) -> Result<u64> {
        if notification_ids.is_empty() {
            return Ok(0);
        }

        let result = sqlx::query(
            r#"
            UPDATE user_notifications
            SET is_read = TRUE
            WHERE user_id = $1
              AND id = ANY($2)
              AND is_read = FALSE
            "#,
        )
        .bind(user_id)
        .bind(notification_ids)
        .execute(self.db_manager.write_pool())
        .await?;

        Ok(result.rows_affected())
    }

    /// Mark all notifications as read for a user. Returns number of rows affected.
    pub async fn mark_all_read(&self, user_id: Uuid) -> Result<u64> {
        let result = sqlx::query(
            r#"
            UPDATE user_notifications
            SET is_read = TRUE
            WHERE user_id = $1
              AND is_read = FALSE
            "#,
        )
        .bind(user_id)
        .execute(self.db_manager.write_pool())
        .await?;

        Ok(result.rows_affected())
    }
}

#[derive(Clone)]
pub struct NotificationSettingsQueries {
    db_manager: DatabaseManager,
}

impl NotificationSettingsQueries {
    pub fn new(db_manager: DatabaseManager) -> Self {
        Self { db_manager }
    }

    /// Get notification settings or return defaults if no row exists.
    pub async fn get_settings(&self, user_id: Uuid) -> Result<UserNotificationSettings> {
        let row = sqlx::query(
            r#"
            SELECT
                user_id,
                follow,
                token_event,
                wallet_transaction,
                account_update,
                system_critical,
                created_at,
                updated_at
            FROM user_notification_settings
            WHERE user_id = $1
            "#,
        )
        .bind(user_id)
        .fetch_optional(self.db_manager.read_pool())
        .await?;

        if let Some(row) = row {
            Ok(UserNotificationSettings {
                user_id: row.get("user_id"),
                follow: row.get("follow"),
                token_event: row.get("token_event"),
                wallet_transaction: row.get("wallet_transaction"),
                account_update: row.get("account_update"),
                system_critical: row.get("system_critical"),
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
            })
        } else {
            let now = Utc::now();
            Ok(UserNotificationSettings {
                user_id,
                follow: true,
                token_event: true,
                wallet_transaction: true,
                account_update: true,
                system_critical: true,
                created_at: now,
                updated_at: now,
            })
        }
    }

    /// Upsert notification settings for a user.
    pub async fn upsert_settings(
        &self,
        user_id: Uuid,
        follow: bool,
        token_event: bool,
        wallet_transaction: bool,
        account_update: bool,
        system_critical: bool,
    ) -> Result<UserNotificationSettings> {
        let row = sqlx::query(
            r#"
            INSERT INTO user_notification_settings (
                user_id,
                follow,
                token_event,
                wallet_transaction,
                account_update,
                system_critical,
                created_at,
                updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, NOW(), NOW())
            ON CONFLICT (user_id)
            DO UPDATE SET
                follow = EXCLUDED.follow,
                token_event = EXCLUDED.token_event,
                wallet_transaction = EXCLUDED.wallet_transaction,
                account_update = EXCLUDED.account_update,
                -- system_critical is intentionally not updatable by user in most flows,
                -- but we still persist the provided value to keep the API flexible for admin tools.
                system_critical = EXCLUDED.system_critical,
                updated_at = NOW()
            RETURNING
                user_id,
                follow,
                token_event,
                wallet_transaction,
                account_update,
                system_critical,
                created_at,
                updated_at
            "#,
        )
        .bind(user_id)
        .bind(follow)
        .bind(token_event)
        .bind(wallet_transaction)
        .bind(account_update)
        .bind(system_critical)
        .fetch_one(self.db_manager.write_pool())
        .await?;

        Ok(UserNotificationSettings {
            user_id: row.get("user_id"),
            follow: row.get("follow"),
            token_event: row.get("token_event"),
            wallet_transaction: row.get("wallet_transaction"),
            account_update: row.get("account_update"),
            system_critical: row.get("system_critical"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        })
    }
}

#[derive(Clone)]
pub struct PushDeviceQueries {
    db_manager: DatabaseManager,
}

impl PushDeviceQueries {
    pub fn new(db_manager: DatabaseManager) -> Self {
        Self { db_manager }
    }

    /// Register or update a push device token for a user.
    pub async fn register_device(
        &self,
        user_id: Uuid,
        token: &str,
        platform: &str,
        token_type: &str,
    ) -> Result<PushDeviceRecord> {
        let id = Uuid::new_v4();
        let row = sqlx::query(
            r#"
            INSERT INTO user_push_devices (
                id,
                user_id,
                token,
                platform,
                token_type,
                created_at,
                updated_at
            )
            VALUES ($1, $2, $3, $4, $5, NOW(), NOW())
            ON CONFLICT (user_id, token)
            DO UPDATE SET
                platform = EXCLUDED.platform,
                token_type = EXCLUDED.token_type,
                updated_at = NOW()
            RETURNING
                id,
                user_id,
                token,
                platform,
                token_type,
                created_at,
                updated_at
            "#,
        )
        .bind(id)
        .bind(user_id)
        .bind(token)
        .bind(platform)
        .bind(token_type)
        .fetch_one(self.db_manager.write_pool())
        .await?;

        Ok(PushDeviceRecord {
            id: row.get("id"),
            user_id: row.get("user_id"),
            token: row.get("token"),
            platform: row.get("platform"),
            token_type: row.get("token_type"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        })
    }

    /// Unregister a push device token for a user. Returns number of rows removed.
    pub async fn unregister_device(&self, user_id: Uuid, token: &str) -> Result<u64> {
        let result = sqlx::query(
            r#"
            DELETE FROM user_push_devices
            WHERE user_id = $1 AND token = $2
            "#,
        )
        .bind(user_id)
        .bind(token)
        .execute(self.db_manager.write_pool())
        .await?;

        Ok(result.rows_affected())
    }

    /// List all registered push devices for a user.
    pub async fn list_devices_for_user(&self, user_id: Uuid) -> Result<Vec<PushDeviceRecord>> {
        let rows = sqlx::query(
            r#"
            SELECT
                id,
                user_id,
                token,
                platform,
                token_type,
                created_at,
                updated_at
            FROM user_push_devices
            WHERE user_id = $1
            "#,
        )
        .bind(user_id)
        .fetch_all(self.db_manager.read_pool())
        .await?;

        Ok(rows
            .into_iter()
            .map(|row| PushDeviceRecord {
                id: row.get("id"),
                user_id: row.get("user_id"),
                token: row.get("token"),
                platform: row.get("platform"),
                token_type: row.get("token_type"),
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
            })
            .collect())
    }
}
