use anyhow::{anyhow, Result};
use chrono::{DateTime, Utc};
use rust_decimal::prelude::ToPrimitive;
use shared::types::{User, UserProfile};
use sqlx::{Pool, Postgres, Row};
use std::str::FromStr;
use uuid::Uuid;

/// Escape special SQL LIKE pattern characters to prevent injection.
/// This ensures that user input containing %, _, or \ is treated as literal characters.
fn escape_like_pattern(input: &str) -> String {
    input
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

fn decimal_to_f64(value: Option<rust_decimal::Decimal>) -> Option<f64> {
    value.and_then(|v| v.to_f64())
}

#[derive(Debug, Clone)]
pub struct IndexedTokenSearchResult {
    pub token_mint: String,
    pub token_name: String,
    pub token_symbol: String,
    pub token_uri: String,
    pub sort_timestamp: DateTime<Utc>,
}

#[derive(Clone)]
pub struct UserQueries {
    pool: Pool<Postgres>,
}

impl UserQueries {
    pub fn new(pool: Pool<Postgres>) -> Self {
        Self { pool }
    }

    pub async fn health_check(&self) -> Result<()> {
        sqlx::query("SELECT 1").execute(&self.pool).await?;
        Ok(())
    }

    pub async fn create_user(
        &self,
        username: &str,
        email: Option<&str>,
        password_hash: Option<&str>,
    ) -> Result<User> {
        let user_id = Uuid::new_v4();

        sqlx::query(
            r#"
            INSERT INTO users (id, username, email, password_hash, created_at, updated_at)
            VALUES ($1, $2, $3, $4, NOW(), NOW())
            "#,
        )
        .bind(user_id)
        .bind(username)
        .bind(email)
        .bind(password_hash)
        .execute(&self.pool)
        .await?;

        Ok(User {
            id: user_id,
            username: username.to_string(),
            email: email.map(|e| e.to_string()),
            wallet_address: None,
            wallet_provider: None,
            wallet_type: Some("privy_embedded".to_string()),
            privy_user_id: None,
            delegation_status: None,
            server_wallet_id: None,
            server_wallet_address: None,
        })
    }

    pub async fn get_user_by_id(&self, user_id: Uuid) -> Result<Option<User>> {
        let row = sqlx::query_as::<_, (Uuid, String, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>)>(
            "SELECT id, username, email, wallet_address, wallet_provider, wallet_type, privy_user_id, delegation_status, server_wallet_id, server_wallet_address FROM users WHERE id = $1 AND deleted_at IS NULL",
        )
        .bind(user_id)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(
            |(
                id,
                username,
                email,
                wallet_address,
                wallet_provider,
                wallet_type,
                privy_user_id,
                delegation_status,
                server_wallet_id,
                server_wallet_address,
            )| User {
                id,
                username,
                email,
                wallet_address,
                wallet_provider,
                wallet_type,
                privy_user_id,
                delegation_status,
                server_wallet_id,
                server_wallet_address,
            },
        ))
    }

    pub async fn get_user_by_email(&self, email: &str) -> Result<Option<User>> {
        let row = sqlx::query_as::<_, (Uuid, String, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>)>(
            "SELECT id, username, email, wallet_address, wallet_provider, wallet_type, privy_user_id, delegation_status, server_wallet_id, server_wallet_address FROM users WHERE email = $1 AND deleted_at IS NULL",
        )
        .bind(email)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(
            |(
                id,
                username,
                email,
                wallet_address,
                wallet_provider,
                wallet_type,
                privy_user_id,
                delegation_status,
                server_wallet_id,
                server_wallet_address,
            )| User {
                id,
                username,
                email,
                wallet_address,
                wallet_provider,
                wallet_type,
                privy_user_id,
                delegation_status,
                server_wallet_id,
                server_wallet_address,
            },
        ))
    }

    /// Hard delete a user by email (permanent deletion).
    /// This cascades to all related tables due to ON DELETE CASCADE constraints.
    /// Intended for testing environments only.
    pub async fn hard_delete_user_by_email(&self, email: &str) -> Result<bool> {
        let result = sqlx::query("DELETE FROM users WHERE email = $1")
            .bind(email)
            .execute(&self.pool)
            .await?;

        Ok(result.rows_affected() > 0)
    }

    /// Soft delete a user by setting deleted_at timestamp.
    /// Returns the timestamp when deactivated, or None if user was already deleted or not found.
    pub async fn soft_delete_user(&self, user_id: Uuid) -> Result<Option<DateTime<Utc>>> {
        let now = Utc::now();
        let result = sqlx::query(
            r#"
            UPDATE users
            SET deleted_at = $2, updated_at = $2
            WHERE id = $1 AND deleted_at IS NULL
            "#,
        )
        .bind(user_id)
        .bind(now)
        .execute(&self.pool)
        .await?;

        if result.rows_affected() > 0 {
            Ok(Some(now))
        } else {
            Ok(None)
        }
    }

    /// Check if a user is already soft-deleted (has deleted_at set).
    pub async fn is_user_soft_deleted(&self, user_id: Uuid) -> Result<Option<bool>> {
        let row = sqlx::query_as::<_, (Option<DateTime<Utc>>,)>(
            "SELECT deleted_at FROM users WHERE id = $1",
        )
        .bind(user_id)
        .fetch_optional(&self.pool)
        .await?;

        match row {
            Some((deleted_at,)) => Ok(Some(deleted_at.is_some())),
            None => Ok(None), // User not found
        }
    }

    /// Hard delete a user by ID (permanent deletion).
    /// This cascades to all related tables due to ON DELETE CASCADE constraints.
    pub async fn hard_delete_user_by_id(&self, user_id: Uuid) -> Result<bool> {
        let result = sqlx::query("DELETE FROM users WHERE id = $1")
            .bind(user_id)
            .execute(&self.pool)
            .await?;

        Ok(result.rows_affected() > 0)
    }

    /// Update logical account status (e.g. active/disabled) for a user.
    pub async fn update_account_status(&self, user_id: Uuid, status: &str) -> Result<()> {
        sqlx::query(
            r#"
            UPDATE users
            SET account_status = $1,
                updated_at = NOW()
            WHERE id = $2
            "#,
        )
        .bind(status)
        .bind(user_id)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    /// Ensure account is marked active (used on successful login).
    pub async fn reactivate_account(&self, user_id: Uuid) -> Result<()> {
        sqlx::query(
            r#"
            UPDATE users
            SET account_status = 'active',
                updated_at = NOW()
            WHERE id = $1
              AND account_status = 'disabled'
            "#,
        )
        .bind(user_id)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn get_user_by_username(&self, username: &str) -> Result<Option<User>> {
        let row = sqlx::query_as::<_, (Uuid, String, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>)>(
            "SELECT id, username, email, wallet_address, wallet_provider, wallet_type, privy_user_id, delegation_status, server_wallet_id, server_wallet_address FROM users WHERE LOWER(username) = LOWER($1) AND deleted_at IS NULL",
        )
        .bind(username)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(
            |(
                id,
                username,
                email,
                wallet_address,
                wallet_provider,
                wallet_type,
                privy_user_id,
                delegation_status,
                server_wallet_id,
                server_wallet_address,
            )| User {
                id,
                username,
                email,
                wallet_address,
                wallet_provider,
                wallet_type,
                privy_user_id,
                delegation_status,
                server_wallet_id,
                server_wallet_address,
            },
        ))
    }

    pub async fn get_user_password_hash(&self, email: &str) -> Result<Option<String>> {
        let row = sqlx::query_as::<_, (Option<String>,)>(
            "SELECT password_hash FROM users WHERE email = $1 AND deleted_at IS NULL",
        )
        .bind(email)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.and_then(|(password_hash,)| password_hash))
    }

    pub async fn get_user_by_wallet(&self, wallet_address: &str) -> Result<Option<User>> {
        let row = sqlx::query_as::<_, (Uuid, String, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>)>(
            "SELECT id, username, email, wallet_address, wallet_provider, wallet_type, privy_user_id, delegation_status, server_wallet_id, server_wallet_address FROM users WHERE wallet_address = $1 AND deleted_at IS NULL",
        )
        .bind(wallet_address)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(
            |(
                id,
                username,
                email,
                wallet_address,
                wallet_provider,
                wallet_type,
                privy_user_id,
                delegation_status,
                server_wallet_id,
                server_wallet_address,
            )| User {
                id,
                username,
                email,
                wallet_address,
                wallet_provider,
                wallet_type,
                privy_user_id,
                delegation_status,
                server_wallet_id,
                server_wallet_address,
            },
        ))
    }

    pub async fn create_external_wallet_user(
        &self,
        username: Option<&str>,
        email: Option<&str>,
        wallet_address: &str,
        wallet_provider: &str,
    ) -> Result<User> {
        self.create_external_wallet_user_with_platform_code(
            username,
            email,
            wallet_address,
            wallet_provider,
            None,
        )
        .await
    }

    pub async fn create_external_wallet_user_with_platform_code(
        &self,
        username: Option<&str>,
        email: Option<&str>,
        wallet_address: &str,
        wallet_provider: &str,
        platform_code_id: Option<Uuid>,
    ) -> Result<User> {
        let user_id = Uuid::new_v4();

        // Generate collision-resistant username if not provided
        let final_username = if let Some(provided_username) = username {
            provided_username.to_string()
        } else {
            // Use UUID v5 (deterministic hash) of wallet address for uniqueness
            let username_uuid = Uuid::new_v5(&Uuid::NAMESPACE_URL, wallet_address.as_bytes());
            // Take first 12 chars of hex representation (sufficient for collision resistance)
            format!(
                "wallet_{}",
                &username_uuid.to_string().replace("-", "")[..12]
            )
        };

        sqlx::query(
            r#"
            INSERT INTO users (
                id, username, email, wallet_address,
                auth_method, wallet_provider, wallet_type,
                platform_code_id,
                created_at, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW(), NOW())
            "#,
        )
        .bind(user_id)
        .bind(&final_username)
        .bind(email)
        .bind(wallet_address)
        .bind("wallet_connect")
        .bind(wallet_provider)
        .bind("external_wallet")
        .bind(platform_code_id)
        .execute(&self.pool)
        .await?;

        Ok(User {
            id: user_id,
            username: username.unwrap_or(&final_username).to_string(),
            email: email.map(|e| e.to_string()),
            wallet_address: Some(wallet_address.to_string()),
            wallet_provider: Some(wallet_provider.to_string()),
            wallet_type: Some("external_wallet".to_string()),
            privy_user_id: None,
            delegation_status: None,
            server_wallet_id: None,
            server_wallet_address: None,
        })
    }

    pub async fn link_wallet_to_user(
        &self,
        user_id: Uuid,
        wallet_address: &str,
        wallet_provider: &str,
    ) -> Result<User> {
        sqlx::query(
            r#"
            UPDATE users
            SET wallet_address = $1,
                wallet_provider = $2,
                wallet_type = 'external_wallet',
                updated_at = NOW()
            WHERE id = $3
            "#,
        )
        .bind(wallet_address)
        .bind(wallet_provider)
        .bind(user_id)
        .execute(&self.pool)
        .await?;

        self.get_user_by_id(user_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("User {user_id} not found"))
    }

    pub async fn follow_user(&self, follower_id: Uuid, following_id: Uuid) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO follows (follower_id, following_id, created_at)
            VALUES ($1, $2, NOW())
            ON CONFLICT (follower_id, following_id) DO NOTHING
            "#,
        )
        .bind(follower_id)
        .bind(following_id)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn unfollow_user(&self, follower_id: Uuid, following_id: Uuid) -> Result<()> {
        sqlx::query(
            r#"
            DELETE FROM follows
            WHERE follower_id = $1 AND following_id = $2
            "#,
        )
        .bind(follower_id)
        .bind(following_id)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn get_followers(&self, user_id: Uuid) -> Result<Vec<User>> {
        let rows = sqlx::query_as::<_, (Uuid, String, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>)>(
            r#"
            SELECT u.id, u.username, u.email, u.wallet_address, u.wallet_provider, u.wallet_type, u.privy_user_id, u.delegation_status, u.server_wallet_id, u.server_wallet_address
            FROM users u
            INNER JOIN follows f ON u.id = f.follower_id
            WHERE f.following_id = $1
              AND u.deleted_at IS NULL
              AND COALESCE(u.account_status, 'active') = 'active'
            ORDER BY f.created_at DESC
            "#,
        )
        .bind(user_id)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .map(
                |(
                    id,
                    username,
                    email,
                    wallet_address,
                    wallet_provider,
                    wallet_type,
                    privy_user_id,
                    delegation_status,
                    server_wallet_id,
                    server_wallet_address,
                )| User {
                    id,
                    username,
                    email,
                    wallet_address,
                    wallet_provider,
                    wallet_type,
                    privy_user_id,
                    delegation_status,
                    server_wallet_id,
                    server_wallet_address,
                },
            )
            .collect())
    }

    pub async fn get_following(&self, user_id: Uuid) -> Result<Vec<User>> {
        let rows = sqlx::query_as::<_, (Uuid, String, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>)>(
            r#"
            SELECT u.id, u.username, u.email, u.wallet_address, u.wallet_provider, u.wallet_type, u.privy_user_id, u.delegation_status, u.server_wallet_id, u.server_wallet_address
            FROM users u
            INNER JOIN follows f ON u.id = f.following_id
            WHERE f.follower_id = $1
              AND u.deleted_at IS NULL
              AND COALESCE(u.account_status, 'active') = 'active'
            ORDER BY f.created_at DESC
            "#,
        )
        .bind(user_id)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .map(
                |(
                    id,
                    username,
                    email,
                    wallet_address,
                    wallet_provider,
                    wallet_type,
                    privy_user_id,
                    delegation_status,
                    server_wallet_id,
                    server_wallet_address,
                )| User {
                    id,
                    username,
                    email,
                    wallet_address,
                    wallet_provider,
                    wallet_type,
                    privy_user_id,
                    delegation_status,
                    server_wallet_id,
                    server_wallet_address,
                },
            )
            .collect())
    }

    pub async fn is_following(&self, follower_id: Uuid, following_id: Uuid) -> Result<bool> {
        let row = sqlx::query_as::<_, (i64,)>(
            "SELECT COUNT(*) FROM follows WHERE follower_id = $1 AND following_id = $2",
        )
        .bind(follower_id)
        .bind(following_id)
        .fetch_one(&self.pool)
        .await?;

        Ok(row.0 > 0)
    }

    // User Profile Methods

    pub async fn get_user_profile(&self, user_id: Uuid) -> Result<Option<UserProfile>> {
        let row = sqlx::query_as::<
            _,
            (
                Uuid,
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
                i32,
                Option<String>,
                Option<String>,
                Option<String>,
                String,
                bool,
                DateTime<Utc>,
                DateTime<Utc>,
            ),
        >(
            r#"
            SELECT user_id, bio, location, twitter, instagram, follower_count,
                   avatar_url, cover_image_url, featured_token_mint, notification_preference, show_in_home_feed,
                   created_at, updated_at
            FROM user_profiles
            WHERE user_id = $1
            "#,
        )
        .bind(user_id)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(
            |(
                user_id,
                bio,
                location,
                twitter,
                instagram,
                follower_count,
                avatar_url,
                cover_image_url,
                featured_token_mint,
                notification_preference,
                show_in_home_feed,
                created_at,
                updated_at,
            )| UserProfile {
                user_id,
                bio,
                location,
                twitter,
                instagram,
                follower_count,
                avatar_url,
                cover_image_url,
                featured_token_mint,
                notification_preference,
                show_in_home_feed,
                created_at,
                updated_at,
            },
        ))
    }

    pub async fn upsert_user_profile(
        &self,
        user_id: Uuid,
        bio: Option<&str>,
        location: Option<&str>,
        twitter: Option<&str>,
        instagram: Option<&str>,
    ) -> Result<UserProfile> {
        let row = sqlx::query_as::<_, (
            Uuid,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            i32,
            Option<String>,
            Option<String>,
            Option<String>,
            String,
            bool,
            DateTime<Utc>,
            DateTime<Utc>,
        )>(
            r#"
            INSERT INTO user_profiles (user_id, bio, location, twitter, instagram, show_in_home_feed, created_at, updated_at)
            VALUES ($1, $2, $3, $4, $5, COALESCE($6, TRUE), NOW(), NOW())
            ON CONFLICT (user_id)
            DO UPDATE SET
                bio = COALESCE($2, user_profiles.bio),
                location = COALESCE($3, user_profiles.location),
                twitter = COALESCE($4, user_profiles.twitter),
                instagram = COALESCE($5, user_profiles.instagram),
                updated_at = NOW()
            RETURNING user_id, bio, location, twitter, instagram, follower_count,
                      avatar_url, cover_image_url, featured_token_mint, notification_preference, show_in_home_feed,
                      created_at, updated_at
            "#,
        )
        .bind(user_id)
        .bind(bio)
        .bind(location)
        .bind(twitter)
        .bind(instagram)
        .fetch_one(&self.pool)
        .await?;

        Ok(UserProfile {
            user_id: row.0,
            bio: row.1,
            location: row.2,
            twitter: row.3,
            instagram: row.4,
            follower_count: row.5,
            avatar_url: row.6,
            cover_image_url: row.7,
            featured_token_mint: row.8,
            notification_preference: row.9,
            show_in_home_feed: row.10,
            created_at: row.11,
            updated_at: row.12,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn update_user_and_profile(
        &self,
        user_id: Uuid,
        username: Option<&str>,
        bio: Option<&str>,
        location: Option<&str>,
        twitter: Option<&str>,
        instagram: Option<&str>,
        show_in_home_feed: Option<bool>,
    ) -> Result<(User, UserProfile)> {
        let mut tx = self.pool.begin().await?;

        // Update username in users table if provided
        if let Some(new_username) = username {
            // Fetch current username for audit log
            let old_username: Option<String> =
                sqlx::query_scalar("SELECT username FROM users WHERE id = $1")
                    .bind(user_id)
                    .fetch_one(&mut *tx)
                    .await?;

            // Check for case-insensitive uniqueness
            let existing = sqlx::query_as::<_, (Uuid,)>(
                "SELECT id FROM users WHERE LOWER(username) = LOWER($1) AND id != $2 AND deleted_at IS NULL",
            )
            .bind(new_username)
            .bind(user_id)
            .fetch_optional(&mut *tx)
            .await?;

            if existing.is_some() {
                return Err(anyhow!("Username '{new_username}' is already taken"));
            }

            // Update username
            sqlx::query("UPDATE users SET username = $1, updated_at = NOW() WHERE id = $2")
                .bind(new_username)
                .bind(user_id)
                .execute(&mut *tx)
                .await?;

            // Log username change to audit table
            sqlx::query(
                "INSERT INTO username_changes (user_id, old_username, new_username, changed_at)
                 VALUES ($1, $2, $3, NOW())",
            )
            .bind(user_id)
            .bind(old_username)
            .bind(new_username)
            .execute(&mut *tx)
            .await?;
        }

        // Upsert user_profiles table
        let profile = sqlx::query_as::<_, (
            Uuid,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            i32,
            Option<String>,
            Option<String>,
            Option<String>,
            String,
            bool,
            DateTime<Utc>,
            DateTime<Utc>,
        )>(
            r#"
            INSERT INTO user_profiles (user_id, bio, location, twitter, instagram, created_at, updated_at)
            VALUES ($1, $2, $3, $4, $5, NOW(), NOW())
            ON CONFLICT (user_id)
            DO UPDATE SET
                bio = COALESCE($2, user_profiles.bio),
                location = COALESCE($3, user_profiles.location),
                twitter = COALESCE($4, user_profiles.twitter),
                instagram = COALESCE($5, user_profiles.instagram),
                show_in_home_feed = COALESCE($6, user_profiles.show_in_home_feed),
                updated_at = NOW()
            RETURNING user_id, bio, location, twitter, instagram, follower_count,
                      avatar_url, cover_image_url, featured_token_mint, notification_preference, show_in_home_feed,
                      created_at, updated_at
            "#,
        )
        .bind(user_id)
        .bind(bio)
        .bind(location)
        .bind(twitter)
        .bind(instagram)
        .bind(show_in_home_feed)
        .fetch_one(&mut *tx)
        .await?;

        // Fetch updated user record
        let user = sqlx::query_as::<_, (
            Uuid,
            String,
            Option<String>,
            Option<String>,
            bool,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
        )>(
            "SELECT id, username, email, wallet_address, wallet_provider, wallet_type, privy_user_id, delegation_status, server_wallet_id, server_wallet_address
             FROM users WHERE id = $1 AND deleted_at IS NULL"
        )
        .bind(user_id)
        .fetch_one(&mut *tx)
        .await?;

        tx.commit().await?;

        Ok((
            User {
                id: user.0,
                username: user.1,
                email: user.2,
                wallet_address: user.3,
                wallet_provider: user.5,
                wallet_type: user.6,
                privy_user_id: user.7,
                delegation_status: user.8,
                server_wallet_id: user.9,
                server_wallet_address: user.10,
            },
            UserProfile {
                user_id: profile.0,
                bio: profile.1,
                location: profile.2,
                twitter: profile.3,
                instagram: profile.4,
                follower_count: profile.5,
                avatar_url: profile.6,
                cover_image_url: profile.7,
                featured_token_mint: profile.8,
                notification_preference: profile.9,
                show_in_home_feed: profile.10,
                created_at: profile.11,
                updated_at: profile.12,
            },
        ))
    }

    pub async fn sync_follower_count(&self, user_id: Uuid) -> Result<i32> {
        let count: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*) FROM follows WHERE following_id = $1
            "#,
        )
        .bind(user_id)
        .fetch_one(&self.pool)
        .await?;

        let count = count as i32;

        // Ensure user profile exists before updating
        sqlx::query(
            r#"
            INSERT INTO user_profiles (user_id, follower_count, created_at, updated_at)
            VALUES ($1, $2, NOW(), NOW())
            ON CONFLICT (user_id)
            DO UPDATE SET follower_count = $2, updated_at = NOW()
            "#,
        )
        .bind(user_id)
        .bind(count)
        .execute(&self.pool)
        .await?;

        Ok(count)
    }

    pub async fn sync_all_follower_counts(&self) -> Result<u64> {
        // Update follower counts for all users who have profiles
        let result = sqlx::query(
            r#"
            INSERT INTO user_profiles (user_id, follower_count, created_at, updated_at)
            SELECT u.id, COUNT(f.follower_id)::INTEGER, NOW(), NOW()
            FROM users u
            LEFT JOIN follows f ON u.id = f.following_id
            WHERE u.deleted_at IS NULL
            GROUP BY u.id
            ON CONFLICT (user_id)
            DO UPDATE SET
                follower_count = EXCLUDED.follower_count,
                updated_at = NOW()
            "#,
        )
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected())
    }

    // ==================== Profile Enhancement Methods ====================

    /// Update user avatar URL
    pub async fn update_avatar_url(&self, user_id: Uuid, avatar_url: Option<&str>) -> Result<()> {
        sqlx::query(
            r#"
            UPDATE user_profiles
            SET avatar_url = $2, updated_at = NOW()
            WHERE user_id = $1
            "#,
        )
        .bind(user_id)
        .bind(avatar_url)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    /// Update user cover image URL
    pub async fn update_cover_image_url(
        &self,
        user_id: Uuid,
        cover_image_url: Option<&str>,
    ) -> Result<()> {
        sqlx::query(
            r#"
            UPDATE user_profiles
            SET cover_image_url = $2, updated_at = NOW()
            WHERE user_id = $1
            "#,
        )
        .bind(user_id)
        .bind(cover_image_url)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    /// Set user's featured token
    pub async fn set_featured_token(&self, user_id: Uuid, token_mint: Option<&str>) -> Result<()> {
        sqlx::query(
            r#"
            UPDATE user_profiles
            SET featured_token_mint = $2, updated_at = NOW()
            WHERE user_id = $1
            "#,
        )
        .bind(user_id)
        .bind(token_mint)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    /// Update user notification preference
    /// Valid values: "always_on", "go_live_only", "off"
    pub async fn update_notification_preference(
        &self,
        user_id: Uuid,
        preference: &str,
    ) -> Result<()> {
        sqlx::query(
            r#"
            UPDATE user_profiles
            SET notification_preference = $2, updated_at = NOW()
            WHERE user_id = $1
            "#,
        )
        .bind(user_id)
        .bind(preference)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    // ==================== Privy-specific queries ====================

    /// Get user by Privy user ID (e.g., "did:privy:abc123")
    pub async fn get_user_by_privy_id(&self, privy_user_id: &str) -> Result<Option<User>> {
        let row = sqlx::query_as::<_, (Uuid, String, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>)>(
            r#"
            SELECT id, username, email, wallet_address, wallet_provider, wallet_type, privy_user_id, delegation_status, server_wallet_id, server_wallet_address
            FROM users
            WHERE privy_user_id = $1 AND deleted_at IS NULL
            "#,
        )
        .bind(privy_user_id)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(
            |(
                id,
                username,
                email,
                wallet_address,
                wallet_provider,
                wallet_type,
                privy_user_id,
                delegation_status,
                server_wallet_id,
                server_wallet_address,
            )| User {
                id,
                username,
                email,
                wallet_address,
                wallet_provider,
                wallet_type,
                privy_user_id,
                delegation_status,
                server_wallet_id,
                server_wallet_address,
            },
        ))
    }

    /// Create a new user from Privy authentication
    #[allow(clippy::too_many_arguments)]
    pub async fn create_privy_user(
        &self,
        privy_user_id: &str,
        wallet_address: &str,
        username: Option<&str>,
        email: Option<&str>,
        delegation_status: &str,
        platform_code_id: Option<Uuid>,
        server_wallet_id: Option<&str>,
        server_wallet_address: Option<&str>,
    ) -> Result<User> {
        let user_id = Uuid::new_v4();

        // Generate username if not provided
        let final_username = match username {
            Some(name) if !name.is_empty() => name.to_string(),
            _ => {
                let username_uuid = Uuid::new_v5(&Uuid::NAMESPACE_URL, privy_user_id.as_bytes());
                format!("user_{}", &username_uuid.to_string().replace("-", "")[..12])
            }
        };

        sqlx::query(
            r#"
            INSERT INTO users (
                id, username, email, wallet_address,
                wallet_provider, wallet_type,
                privy_user_id, delegation_status,
                platform_code_id,
                server_wallet_id, server_wallet_address,
                created_at, updated_at
            )
            VALUES ($1, $2, $3, $4, 'privy', 'privy_embedded', $5, $6, $7, $8, $9, NOW(), NOW())
            "#,
        )
        .bind(user_id)
        .bind(&final_username)
        .bind(email)
        .bind(wallet_address)
        .bind(privy_user_id)
        .bind(delegation_status)
        .bind(platform_code_id)
        .bind(server_wallet_id)
        .bind(server_wallet_address)
        .execute(&self.pool)
        .await?;

        self.get_user_by_id(user_id)
            .await?
            .ok_or_else(|| anyhow!("Failed to fetch created user"))
    }

    /// Update user's server wallet (for trading operations)
    pub async fn update_user_server_wallet(
        &self,
        user_id: Uuid,
        server_wallet_id: &str,
        server_wallet_address: &str,
    ) -> Result<User> {
        let result = sqlx::query(
            r#"
            UPDATE users
            SET server_wallet_id = $1,
                server_wallet_address = $2,
                updated_at = NOW()
            WHERE id = $3
              AND (
                    (server_wallet_id IS NULL AND server_wallet_address IS NULL)
                    OR (server_wallet_id = $1 AND server_wallet_address = $2)
                  )
            "#,
        )
        .bind(server_wallet_id)
        .bind(server_wallet_address)
        .bind(user_id)
        .execute(&self.pool)
        .await?;

        if result.rows_affected() > 0 {
            return self
                .get_user_by_id(user_id)
                .await?
                .ok_or_else(|| anyhow!("User not found after update"));
        }

        let current_user = self
            .get_user_by_id(user_id)
            .await?
            .ok_or_else(|| anyhow!("User not found after wallet update attempt"))?;

        if current_user.server_wallet_id.is_some() || current_user.server_wallet_address.is_some() {
            // Another concurrent request likely assigned the wallet first.
            return Ok(current_user);
        }

        Err(anyhow!(
            "Failed to assign server wallet; user has no persisted wallet after guarded update"
        ))
    }

    /// Update user's delegation status and sync email/wallet from Privy
    pub async fn update_user_delegation(
        &self,
        user_id: Uuid,
        delegation_status: &str,
        email: Option<&str>,
        wallet_address: Option<&str>,
    ) -> Result<User> {
        let now = if delegation_status == "active" {
            Some(chrono::Utc::now())
        } else {
            None
        };

        sqlx::query(
            r#"
            UPDATE users
            SET delegation_status = $1,
                delegation_granted_at = COALESCE($2, delegation_granted_at),
                wallet_type = CASE WHEN $1 = 'active' THEN 'privy_delegated' ELSE wallet_type END,
                email = COALESCE($4, email),
                wallet_address = COALESCE($5, wallet_address),
                updated_at = NOW()
            WHERE id = $3
            "#,
        )
        .bind(delegation_status)
        .bind(now)
        .bind(user_id)
        .bind(email)
        .bind(wallet_address)
        .execute(&self.pool)
        .await?;

        self.get_user_by_id(user_id)
            .await?
            .ok_or_else(|| anyhow!("User not found after update"))
    }

    /// Log a delegation event for audit purposes
    pub async fn log_delegation_event(
        &self,
        user_id: Uuid,
        event_type: &str,
        privy_wallet_id: Option<&str>,
        metadata: Option<serde_json::Value>,
    ) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO privy_delegation_events (user_id, event_type, privy_wallet_id, metadata)
            VALUES ($1, $2, $3, $4)
            "#,
        )
        .bind(user_id)
        .bind(event_type)
        .bind(privy_wallet_id)
        .bind(metadata)
        .execute(&self.pool)
        .await?;

        Ok(())
    }
}

pub struct RecommendedCreator {
    pub user_id: Uuid,
    pub username: String,
    pub name: String, // Using username as name for now
    pub avatar_url: Option<String>,
    pub total_views: i64,
}

/// Live stream data for browse page

#[derive(Clone)]
pub struct BrowseQueries {
    pool: Pool<Postgres>,
}

impl BrowseQueries {
    pub fn new(pool: Pool<Postgres>) -> Self {
        Self { pool }
    }

    /// Get recommended creators sorted by total views with cursor-based pagination
    /// Returns (creators, has_more). Pass exclude_user_ids to hide blocked users (e.g. for authenticated viewer).
    pub async fn get_recommended_creators(
        &self,
        cursor: Option<(i64, Uuid)>, // (total_views, user_id)
        limit: usize,
        exclude_user_ids: &[Uuid],
    ) -> Result<(Vec<RecommendedCreator>, bool)> {
        let limit_plus_one = limit + 1; // Fetch one extra to determine has_more

        let query = if let Some((cursor_views, cursor_user_id)) = cursor {
            // Cursor-based pagination: get creators with views < cursor_views OR (views = cursor_views AND user_id < cursor_user_id)
            sqlx::query_as::<_, (Uuid, String, Option<String>, i64)>(
                r#"
                SELECT 
                    u.id,
                    u.username,
                    up.avatar_url,
                    COALESCE(up.follower_count, 0)::bigint as total_views
                FROM users u
                LEFT JOIN user_profiles up ON u.id = up.user_id
                WHERE u.deleted_at IS NULL
                  AND COALESCE(u.account_status, 'active') = 'active'
                    AND (cardinality($4::uuid[]) = 0 OR u.id != ALL($4::uuid[]))
                    AND (
                        COALESCE(up.follower_count, 0) < $1
                        OR (
                            COALESCE(up.follower_count, 0) = $1
                            AND u.id < $2
                        )
                    )
                ORDER BY COALESCE(up.follower_count, 0) DESC, u.id DESC
                LIMIT $3
                "#,
            )
            .bind(cursor_views)
            .bind(cursor_user_id)
            .bind(limit_plus_one as i64)
            .bind(exclude_user_ids)
        } else {
            // First page: get top creators by views
            sqlx::query_as::<_, (Uuid, String, Option<String>, i64)>(
                r#"
                SELECT 
                    u.id,
                    u.username,
                    up.avatar_url,
                    COALESCE(up.follower_count, 0)::bigint as total_views
                FROM users u
                LEFT JOIN user_profiles up ON u.id = up.user_id
                WHERE u.deleted_at IS NULL
                  AND COALESCE(u.account_status, 'active') = 'active'
                    AND (cardinality($2::uuid[]) = 0 OR u.id != ALL($2::uuid[]))
                ORDER BY COALESCE(up.follower_count, 0) DESC, u.id DESC
                LIMIT $1
                "#,
            )
            .bind(limit_plus_one as i64)
            .bind(exclude_user_ids)
        };

        let rows = query.fetch_all(&self.pool).await?;

        let has_more = rows.len() > limit;
        let creators = rows
            .into_iter()
            .take(limit)
            .map(|(user_id, username, avatar_url, total_views)| {
                RecommendedCreator {
                    user_id,
                    username: username.clone(),
                    name: username, // Using username as name
                    avatar_url,
                    total_views,
                }
            })
            .collect();

        Ok((creators, has_more))
    }

    pub async fn search_creators_by_username(
        &self,
        query: &str,
        limit: usize,
        offset: usize,
        exclude_user_ids: &[Uuid],
    ) -> Result<(Vec<RecommendedCreator>, bool)> {
        let limit_plus_one = limit + 1;
        let pattern = format!("%{}%", escape_like_pattern(query));

        let rows = sqlx::query_as::<_, (Uuid, String, Option<String>, i64)>(
            r#"
            SELECT
                u.id,
                u.username,
                up.avatar_url,
                0::bigint AS total_views
            FROM users u
            LEFT JOIN user_profiles up ON u.id = up.user_id
            WHERE u.deleted_at IS NULL
              AND COALESCE(u.account_status, 'active') = 'active'
              AND u.username ILIKE $1 ESCAPE '\'
              AND (cardinality($4::uuid[]) = 0 OR u.id != ALL($4::uuid[]))
            ORDER BY u.username ASC, u.id ASC
            LIMIT $2 OFFSET $3
            "#,
        )
        .bind(pattern)
        .bind(limit_plus_one as i64)
        .bind(offset as i64)
        .bind(exclude_user_ids)
        .fetch_all(&self.pool)
        .await?;

        let has_more = rows.len() > limit;
        let creators = rows
            .into_iter()
            .take(limit)
            .map(|(user_id, username, avatar_url, total_views)| RecommendedCreator {
                user_id,
                username: username.clone(),
                name: username,
                avatar_url,
                total_views,
            })
            .collect();

        Ok((creators, has_more))
    }

    pub async fn search_stream_native_tokens(
        &self,
        query: &str,
        limit: usize,
    ) -> Result<Vec<IndexedTokenSearchResult>> {
        let rows = sqlx::query(
            r#"
            SELECT token_mint, token_name, token_symbol, token_uri, created_at
            FROM indexed_tokens
            WHERE token_name ILIKE $1 ESCAPE '\'
               OR token_symbol ILIKE $1 ESCAPE '\'
               OR token_mint ILIKE $1 ESCAPE '\'
            ORDER BY created_at DESC, id DESC
            LIMIT $2
            "#,
        )
        .bind(format!("%{}%", escape_like_pattern(query)))
        .bind(limit.max(1) as i64)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .map(|row| IndexedTokenSearchResult {
                token_mint: row.get("token_mint"),
                token_name: row.get("token_name"),
                token_symbol: row.get("token_symbol"),
                token_uri: row.get("token_uri"),
                sort_timestamp: row.get("created_at"),
            })
            .collect())
    }

    /// Fetch usernames and bios from user_profiles for dummy data
    pub async fn get_user_profiles_for_dummy(
        &self,
        limit: usize,
    ) -> Result<Vec<(String, Option<String>)>> {
        let rows = sqlx::query_as::<_, (String, Option<String>)>(
            r#"
            SELECT u.username, up.bio
            FROM users u
            INNER JOIN user_profiles up ON u.id = up.user_id
            WHERE u.deleted_at IS NULL
            ORDER BY up.created_at DESC
            LIMIT $1
            "#,
        )
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_escape_like_pattern_no_special_chars() {
        assert_eq!(escape_like_pattern("hello"), "hello");
        assert_eq!(escape_like_pattern("test user"), "test user");
    }

    #[test]
    fn test_escape_like_pattern_percent() {
        assert_eq!(escape_like_pattern("test%user"), "test\\%user");
        assert_eq!(escape_like_pattern("%prefix"), "\\%prefix");
        assert_eq!(escape_like_pattern("suffix%"), "suffix\\%");
        assert_eq!(escape_like_pattern("100%"), "100\\%");
    }

    #[test]
    fn test_escape_like_pattern_underscore() {
        assert_eq!(escape_like_pattern("hello_world"), "hello\\_world");
        assert_eq!(escape_like_pattern("_prefix"), "\\_prefix");
        assert_eq!(escape_like_pattern("suffix_"), "suffix\\_");
    }

    #[test]
    fn test_escape_like_pattern_backslash() {
        assert_eq!(escape_like_pattern("path\\to"), "path\\\\to");
        assert_eq!(escape_like_pattern("\\prefix"), "\\\\prefix");
        assert_eq!(escape_like_pattern("suffix\\"), "suffix\\\\");
    }

    #[test]
    fn test_escape_like_pattern_mixed() {
        assert_eq!(escape_like_pattern("a%b_c\\d"), "a\\%b\\_c\\\\d");
        assert_eq!(escape_like_pattern("%_\\"), "\\%\\_\\\\");
    }

    #[test]
    fn test_escape_like_pattern_empty() {
        assert_eq!(escape_like_pattern(""), "");
    }
}
