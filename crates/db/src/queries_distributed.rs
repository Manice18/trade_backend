use anyhow::{anyhow, Result};
use chrono::{DateTime, Utc};
use rust_decimal::prelude::ToPrimitive;
use shared::types::{User, UserProfile};
use sqlx::{Pool, Postgres, QueryBuilder, Row};
use std::str::FromStr;
use uuid::Uuid;

use crate::config::DatabaseManager;

// Enhanced User Queries with read/write splitting
#[derive(Clone)]
pub struct DistributedUserQueries {
    db_manager: DatabaseManager,
}

impl DistributedUserQueries {
    pub fn new(db_manager: DatabaseManager) -> Self {
        Self { db_manager }
    }

    pub async fn health_check(&self) -> Result<()> {
        self.db_manager.health_check().await
    }

    // WRITE OPERATIONS (use write pool)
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
        .execute(self.db_manager.write_pool())
        .await?;

        // Create default user profile
        sqlx::query(
            r#"
            INSERT INTO user_profiles (user_id, bio, location, twitter, instagram, follower_count, created_at, updated_at)
            VALUES ($1, NULL, NULL, NULL, NULL, 0, NOW(), NOW())
            ON CONFLICT (user_id) DO NOTHING
            "#,
        )
        .bind(user_id)
        .execute(self.db_manager.write_pool())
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

    pub async fn update_user_wallet(&self, user_id: Uuid, wallet_address: &str) -> Result<()> {
        sqlx::query("UPDATE users SET wallet_address = $1, updated_at = NOW() WHERE id = $2")
            .bind(wallet_address)
            .bind(user_id)
            .execute(self.db_manager.write_pool())
            .await?;

        Ok(())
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
        .fetch_optional(self.db_manager.read_pool())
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
        .fetch_one(self.db_manager.write_pool())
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
        let mut tx = self.db_manager.write_pool().begin().await?;

        // Update username in users table if provided
        if let Some(new_username) = username {
            // Fetch current username for audit log
            let old_username: Option<String> = sqlx::query_scalar(
                "SELECT username FROM users WHERE id = $1 AND deleted_at IS NULL",
            )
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
        .fetch_one(self.db_manager.read_pool())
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
        .execute(self.db_manager.write_pool())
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
        .execute(self.db_manager.write_pool())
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
        .execute(self.db_manager.write_pool())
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
        .execute(self.db_manager.write_pool())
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
        .execute(self.db_manager.write_pool())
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
        .execute(self.db_manager.write_pool())
        .await?;

        Ok(())
    }

    /// Check if user A follows user B
    pub async fn is_following(&self, follower_id: Uuid, following_id: Uuid) -> Result<bool> {
        let exists: bool = sqlx::query_scalar(
            r#"
            SELECT EXISTS(
                SELECT 1 FROM follows
                WHERE follower_id = $1 AND following_id = $2
            )
            "#,
        )
        .bind(follower_id)
        .bind(following_id)
        .fetch_one(self.db_manager.read_pool())
        .await?;

        Ok(exists)
    }

    // READ OPERATIONS (use read pool)
    pub async fn get_user_by_id(&self, user_id: Uuid) -> Result<Option<User>> {
        let row = sqlx::query_as::<_, (Uuid, String, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>)>(
            "SELECT id, username, email, wallet_address, wallet_provider, wallet_type, privy_user_id, delegation_status, server_wallet_id, server_wallet_address FROM users WHERE id = $1 AND deleted_at IS NULL",
        )
        .bind(user_id)
        .fetch_optional(self.db_manager.read_pool())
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
        .fetch_optional(self.db_manager.read_pool())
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
            .execute(self.db_manager.write_pool())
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
        .execute(self.db_manager.write_pool())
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
        .fetch_optional(self.db_manager.read_pool())
        .await?;

        match row {
            Some((deleted_at,)) => Ok(Some(deleted_at.is_some())),
            None => Ok(None), // User not found
        }
    }

    /// Clear deleted_at for a user (reactivate after cooling period). No-op if not soft-deleted.
    pub async fn clear_soft_deleted_at(&self, user_id: Uuid) -> Result<()> {
        sqlx::query(
            r#"
            UPDATE users
            SET deleted_at = NULL, updated_at = NOW()
            WHERE id = $1 AND deleted_at IS NOT NULL
            "#,
        )
        .bind(user_id)
        .execute(self.db_manager.write_pool())
        .await?;
        Ok(())
    }

    /// Get user by Privy user ID including soft-deleted (for login reactivation).
    pub async fn get_user_by_privy_id_include_deleted(
        &self,
        privy_user_id: &str,
    ) -> Result<Option<User>> {
        let row = sqlx::query_as::<_, (Uuid, String, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>)>(
            r#"
            SELECT id, username, email, wallet_address, wallet_provider, wallet_type, privy_user_id, delegation_status, server_wallet_id, server_wallet_address
            FROM users
            WHERE privy_user_id = $1
            "#,
        )
        .bind(privy_user_id)
        .fetch_optional(self.db_manager.read_pool())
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

    /// Hard delete a user by ID (permanent deletion).
    /// This cascades to all related tables due to ON DELETE CASCADE constraints.
    pub async fn hard_delete_user_by_id(&self, user_id: Uuid) -> Result<bool> {
        let result = sqlx::query("DELETE FROM users WHERE id = $1")
            .bind(user_id)
            .execute(self.db_manager.write_pool())
            .await?;

        Ok(result.rows_affected() > 0)
    }

    pub async fn get_user_by_username(&self, username: &str) -> Result<Option<User>> {
        let row = sqlx::query_as::<_, (Uuid, String, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>)>(
            "SELECT id, username, email, wallet_address, wallet_provider, wallet_type, privy_user_id, delegation_status, server_wallet_id, server_wallet_address FROM users WHERE LOWER(username) = LOWER($1) AND deleted_at IS NULL",
        )
        .bind(username)
        .fetch_optional(self.db_manager.read_pool())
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
        .fetch_optional(self.db_manager.read_pool())
        .await?;

        Ok(row.and_then(|(password_hash,)| password_hash))
    }

    pub async fn get_user_by_wallet(&self, wallet_address: &str) -> Result<Option<User>> {
        let row = sqlx::query_as::<_, (Uuid, String, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>)>(
            "SELECT id, username, email, wallet_address, wallet_provider, wallet_type, privy_user_id, delegation_status, server_wallet_id, server_wallet_address FROM users WHERE wallet_address = $1 AND deleted_at IS NULL",
        )
        .bind(wallet_address)
        .fetch_optional(self.db_manager.read_pool())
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

    /// Check if a user has admin privileges
    pub async fn is_user_admin(&self, user_id: Uuid) -> Result<bool> {
        let row = sqlx::query_as::<_, (bool,)>(
            "SELECT COALESCE(is_admin, false) FROM users WHERE id = $1 AND deleted_at IS NULL",
        )
        .bind(user_id)
        .fetch_optional(self.db_manager.read_pool())
        .await?;

        Ok(row.map(|(is_admin,)| is_admin).unwrap_or(false))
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

        // Auto-generate username from wallet address if not provided
        let generated_username = username.unwrap_or_else(|| {
            // Use first 8 characters of wallet address
            &wallet_address[..8.min(wallet_address.len())]
        });
        let final_username = format!("wallet_{generated_username}");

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
        .bind(username.unwrap_or(&final_username))
        .bind(email)
        .bind(wallet_address)
        .bind("wallet_connect")
        .bind(wallet_provider)
        .bind("external_wallet")
        .bind(platform_code_id)
        .execute(self.db_manager.write_pool())
        .await?;

        // Create default user profile
        sqlx::query(
            r#"
            INSERT INTO user_profiles (user_id, bio, location, twitter, instagram, follower_count, created_at, updated_at)
            VALUES ($1, NULL, NULL, NULL, NULL, 0, NOW(), NOW())
            ON CONFLICT (user_id) DO NOTHING
            "#,
        )
        .bind(user_id)
        .execute(self.db_manager.write_pool())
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
        .execute(self.db_manager.write_pool())
        .await?;

        self.get_user_by_id(user_id)
            .await?
            .ok_or_else(|| anyhow!("User {user_id} not found"))
    }

    // Search operations with pagination
    pub async fn search_users_by_username(
        &self,
        username_pattern: &str,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<User>> {
        let rows = sqlx::query_as::<_, (Uuid, String, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>)>(
            "SELECT id, username, email, wallet_address, wallet_provider, wallet_type, privy_user_id, delegation_status, server_wallet_id, server_wallet_address FROM users WHERE username ILIKE $1 AND deleted_at IS NULL ORDER BY username LIMIT $2 OFFSET $3",
        )
        .bind(format!("%{username_pattern}%"))
        .bind(limit)
        .bind(offset)
        .fetch_all(self.db_manager.read_pool())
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

    // Social features - WRITE OPERATIONS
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
        .execute(self.db_manager.write_pool())
        .await?;

        // Sync follower count for the followed user
        self.sync_follower_count(following_id).await?;

        Ok(())
    }

    pub async fn unfollow_user(&self, follower_id: Uuid, following_id: Uuid) -> Result<()> {
        sqlx::query("DELETE FROM follows WHERE follower_id = $1 AND following_id = $2")
            .bind(follower_id)
            .bind(following_id)
            .execute(self.db_manager.write_pool())
            .await?;

        // Sync follower count for the unfollowed user
        self.sync_follower_count(following_id).await?;

        Ok(())
    }

    // Social features - READ OPERATIONS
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
        .fetch_all(self.db_manager.read_pool())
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

    /// Return just the UUIDs of users that `user_id` follows (lightweight version of get_following).
    pub async fn list_following_user_ids(&self, user_id: Uuid) -> Result<Vec<Uuid>> {
        let ids: Vec<Uuid> = sqlx::query_scalar(
            r#"
            SELECT f.following_id
            FROM follows f
            INNER JOIN users u ON u.id = f.following_id
            WHERE f.follower_id = $1
              AND u.deleted_at IS NULL
              AND COALESCE(u.account_status, 'active') = 'active'
            "#,
        )
        .bind(user_id)
        .fetch_all(self.db_manager.read_pool())
        .await?;

        Ok(ids)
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
        .fetch_all(self.db_manager.read_pool())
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
        .execute(self.db_manager.write_pool())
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
        .execute(self.db_manager.write_pool())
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
        .execute(self.db_manager.write_pool())
        .await?;

        Ok(())
    }

    pub async fn is_account_disabled(&self, user_id: Uuid) -> Result<bool> {
        let row = sqlx::query_as::<_, (String,)>(
            r#"
            SELECT COALESCE(account_status, 'active')
            FROM users
            WHERE id = $1 AND deleted_at IS NULL
            "#,
        )
        .bind(user_id)
        .fetch_optional(self.db_manager.read_pool())
        .await?;

        Ok(row.is_some_and(|(status,)| status == "disabled"))
    }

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
        .execute(self.db_manager.write_pool())
        .await?;

        Ok(())
    }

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
        .execute(self.db_manager.write_pool())
        .await?;

        Ok(())
    }

    pub async fn get_user_by_privy_id(&self, privy_user_id: &str) -> Result<Option<User>> {
        let row = sqlx::query_as::<_, (Uuid, String, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>)>(
            r#"
            SELECT id, username, email, wallet_address, wallet_provider, wallet_type, privy_user_id, delegation_status, server_wallet_id, server_wallet_address
            FROM users
            WHERE privy_user_id = $1 AND deleted_at IS NULL
            "#,
        )
        .bind(privy_user_id)
        .fetch_optional(self.db_manager.read_pool())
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
        let final_username = match username {
            Some(name) if !name.is_empty() => name.to_string(),
            _ => {
                let username_uuid = Uuid::new_v5(&Uuid::NAMESPACE_URL, privy_user_id.as_bytes());
                format!("user_{}", &username_uuid.to_string().replace('-', "")[..12])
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
        .execute(self.db_manager.write_pool())
        .await?;

        sqlx::query(
            r#"
            INSERT INTO user_profiles (user_id, bio, location, twitter, instagram, follower_count, created_at, updated_at)
            VALUES ($1, NULL, NULL, NULL, NULL, 0, NOW(), NOW())
            ON CONFLICT (user_id) DO NOTHING
            "#,
        )
        .bind(user_id)
        .execute(self.db_manager.write_pool())
        .await?;

        self.get_user_by_id(user_id)
            .await?
            .ok_or_else(|| anyhow!("Failed to fetch created user"))
    }
}