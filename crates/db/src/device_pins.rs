use anyhow::{Context, Result};
use argon2::{
    password_hash::{rand_core::OsRng, PasswordHash, PasswordHasher, PasswordVerifier, SaltString},
    Argon2,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::str::FromStr;
use uuid::Uuid;

use crate::config::DatabaseManager;

/// PIN state enum matching database CHECK constraint
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum PinState {
    #[default]
    Active,
    Forgotten,
    Locked,
}

impl PinState {
    pub fn as_str(&self) -> &'static str {
        match self {
            PinState::Active => "active",
            PinState::Forgotten => "forgotten",
            PinState::Locked => "locked",
        }
    }
}

impl FromStr for PinState {
    type Err = ();

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "active" => Ok(PinState::Active),
            "forgotten" => Ok(PinState::Forgotten),
            "locked" => Ok(PinState::Locked),
            _ => Err(()),
        }
    }
}

/// Device PIN record from database
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DevicePin {
    pub id: Uuid,
    pub user_id: Uuid,
    pub device_id: String,
    pub pin_hash: String,
    pub failed_attempts: i32,
    pub locked_at: Option<DateTime<Utc>>,
    pub last_verified_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub pin_state: PinState,
}

/// PIN status response (safe to expose to client)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PinStatus {
    pub has_pin: bool,
    pub is_locked: bool,
    pub failed_attempts: i32,
    pub last_verified_at: Option<DateTime<Utc>>,
}

/// Store for device PIN operations
#[derive(Clone)]
pub struct DevicePinStore {
    db_manager: DatabaseManager,
}

impl DevicePinStore {
    pub fn new(db_manager: DatabaseManager) -> Self {
        Self { db_manager }
    }

    /// Hash a PIN using Argon2id
    pub fn hash_pin(pin: &str) -> Result<String> {
        let salt = SaltString::generate(&mut OsRng);
        let argon2 = Argon2::default();
        let hash = argon2
            .hash_password(pin.as_bytes(), &salt)
            .map_err(|e| anyhow::anyhow!("Failed to hash PIN: {e}"))?;
        Ok(hash.to_string())
    }

    /// Verify a PIN against a hash using constant-time comparison
    pub fn verify_pin(pin: &str, hash: &str) -> Result<bool> {
        let parsed_hash =
            PasswordHash::new(hash).map_err(|e| anyhow::anyhow!("Invalid PIN hash: {e}"))?;
        Ok(Argon2::default()
            .verify_password(pin.as_bytes(), &parsed_hash)
            .is_ok())
    }

    /// Get PIN status for a device (safe to expose to client)
    /// Returns has_pin=false when pin_state is 'forgotten' (user needs to set up again)
    pub async fn get_pin_status(&self, user_id: Uuid, device_id: &str) -> Result<PinStatus> {
        let row = sqlx::query(
            r#"
            SELECT failed_attempts, locked_at, last_verified_at, pin_state
            FROM device_pins
            WHERE user_id = $1 AND device_id = $2
            "#,
        )
        .bind(user_id)
        .bind(device_id)
        .fetch_optional(self.db_manager.read_pool())
        .await?;

        match row {
            Some(row) => {
                let pin_state_str: String = row.get("pin_state");
                let pin_state = pin_state_str.parse().unwrap_or(PinState::Active);

                Ok(PinStatus {
                    // Return has_pin=false when forgotten (user needs to set up again)
                    has_pin: pin_state != PinState::Forgotten,
                    is_locked: pin_state == PinState::Locked,
                    failed_attempts: row.get("failed_attempts"),
                    last_verified_at: row.get("last_verified_at"),
                })
            }
            None => Ok(PinStatus {
                has_pin: false,
                is_locked: false,
                failed_attempts: 0,
                last_verified_at: None,
            }),
        }
    }

    /// Get device PIN record (internal use only - contains hash)
    pub async fn get_device_pin(
        &self,
        user_id: Uuid,
        device_id: &str,
    ) -> Result<Option<DevicePin>> {
        let row = sqlx::query(
            r#"
            SELECT id, user_id, device_id, pin_hash, failed_attempts, locked_at,
                   last_verified_at, created_at, updated_at, pin_state
            FROM device_pins
            WHERE user_id = $1 AND device_id = $2
            "#,
        )
        .bind(user_id)
        .bind(device_id)
        .fetch_optional(self.db_manager.read_pool())
        .await?;

        Ok(row.map(|row| {
            let pin_state_str: String = row.get("pin_state");
            DevicePin {
                id: row.get("id"),
                user_id: row.get("user_id"),
                device_id: row.get("device_id"),
                pin_hash: row.get("pin_hash"),
                failed_attempts: row.get("failed_attempts"),
                locked_at: row.get("locked_at"),
                last_verified_at: row.get("last_verified_at"),
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
                pin_state: pin_state_str.parse().unwrap_or(PinState::Active),
            }
        }))
    }

    /// Create a new PIN for a device
    /// Returns error if PIN already exists for this device
    pub async fn create_pin(&self, user_id: Uuid, device_id: &str, pin: &str) -> Result<DevicePin> {
        let pin_hash = Self::hash_pin(pin)?;
        let id = Uuid::new_v4();

        let row = sqlx::query(
            r#"
            INSERT INTO device_pins (id, user_id, device_id, pin_hash, pin_state)
            VALUES ($1, $2, $3, $4, 'active')
            RETURNING id, user_id, device_id, pin_hash, failed_attempts, locked_at,
                      last_verified_at, created_at, updated_at, pin_state
            "#,
        )
        .bind(id)
        .bind(user_id)
        .bind(device_id)
        .bind(&pin_hash)
        .fetch_one(self.db_manager.write_pool())
        .await
        .context("Failed to create PIN - may already exist for this device")?;

        let pin_state_str: String = row.get("pin_state");
        Ok(DevicePin {
            id: row.get("id"),
            user_id: row.get("user_id"),
            device_id: row.get("device_id"),
            pin_hash: row.get("pin_hash"),
            failed_attempts: row.get("failed_attempts"),
            locked_at: row.get("locked_at"),
            last_verified_at: row.get("last_verified_at"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
            pin_state: pin_state_str.parse().unwrap_or(PinState::Active),
        })
    }

    /// Verify PIN and update tracking
    /// Returns (success, remaining_attempts) tuple
    pub async fn verify_and_update(
        &self,
        user_id: Uuid,
        device_id: &str,
        pin: &str,
        max_attempts: i32,
    ) -> Result<(bool, i32)> {
        // Get current PIN record
        let device_pin = self
            .get_device_pin(user_id, device_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("PIN not set for this device"))?;

        // Check if locked (by state or locked_at for backward compatibility)
        if device_pin.pin_state == PinState::Locked || device_pin.locked_at.is_some() {
            return Ok((false, 0));
        }

        // Verify PIN
        let is_valid = Self::verify_pin(pin, &device_pin.pin_hash)?;

        if is_valid {
            // Reset failed attempts and update last_verified_at, ensure state is active
            sqlx::query(
                r#"
                UPDATE device_pins
                SET failed_attempts = 0, last_verified_at = NOW(), locked_at = NULL, pin_state = 'active'
                WHERE user_id = $1 AND device_id = $2
                "#,
            )
            .bind(user_id)
            .bind(device_id)
            .execute(self.db_manager.write_pool())
            .await?;

            Ok((true, max_attempts))
        } else {
            // Increment failed attempts
            let new_attempts = device_pin.failed_attempts + 1;
            let should_lock = new_attempts >= max_attempts;

            if should_lock {
                // Lock the device and set pin_state to 'locked'
                sqlx::query(
                    r#"
                    UPDATE device_pins
                    SET failed_attempts = $3, locked_at = NOW(), pin_state = 'locked'
                    WHERE user_id = $1 AND device_id = $2
                    "#,
                )
                .bind(user_id)
                .bind(device_id)
                .bind(new_attempts)
                .execute(self.db_manager.write_pool())
                .await?;
            } else {
                sqlx::query(
                    r#"
                    UPDATE device_pins
                    SET failed_attempts = $3
                    WHERE user_id = $1 AND device_id = $2
                    "#,
                )
                .bind(user_id)
                .bind(device_id)
                .bind(new_attempts)
                .execute(self.db_manager.write_pool())
                .await?;
            }

            let remaining = max_attempts - new_attempts;
            Ok((false, remaining.max(0)))
        }
    }

    /// Reset PIN (unlocks device and sets new PIN)
    /// Used internally - the forgot flow uses mark_forgotten + setup_or_reset_pin
    pub async fn reset_pin(&self, user_id: Uuid, device_id: &str, new_pin: &str) -> Result<()> {
        let new_pin_hash = Self::hash_pin(new_pin)?;

        // Upsert: update if exists, insert if not
        sqlx::query(
            r#"
            INSERT INTO device_pins (id, user_id, device_id, pin_hash, failed_attempts, locked_at, pin_state)
            VALUES (gen_random_uuid(), $1, $2, $3, 0, NULL, 'active')
            ON CONFLICT (user_id, device_id) DO UPDATE
            SET pin_hash = $3, failed_attempts = 0, locked_at = NULL, last_verified_at = NOW(), pin_state = 'active'
            "#,
        )
        .bind(user_id)
        .bind(device_id)
        .bind(&new_pin_hash)
        .execute(self.db_manager.write_pool())
        .await?;

        Ok(())
    }

    /// Mark a PIN as forgotten - user must re-set up PIN after re-authentication
    /// Clears locked_at and failed_attempts to allow forgot flow even when locked
    pub async fn mark_forgotten(&self, user_id: Uuid, device_id: &str) -> Result<bool> {
        let result = sqlx::query(
            r#"
            UPDATE device_pins
            SET pin_state = 'forgotten', failed_attempts = 0, locked_at = NULL
            WHERE user_id = $1 AND device_id = $2
            "#,
        )
        .bind(user_id)
        .bind(device_id)
        .execute(self.db_manager.write_pool())
        .await?;

        Ok(result.rows_affected() > 0)
    }

    /// Set up PIN - creates new or updates existing forgotten PIN
    /// Returns error if PIN already exists and is active/locked
    pub async fn setup_or_reset_pin(
        &self,
        user_id: Uuid,
        device_id: &str,
        pin: &str,
    ) -> Result<DevicePin> {
        let pin_hash = Self::hash_pin(pin)?;
        let id = Uuid::new_v4();

        // Use UPSERT: insert if not exists, update if exists and forgotten
        let row = sqlx::query(
            r#"
            INSERT INTO device_pins (id, user_id, device_id, pin_hash, pin_state)
            VALUES ($1, $2, $3, $4, 'active')
            ON CONFLICT (user_id, device_id) DO UPDATE
            SET pin_hash = EXCLUDED.pin_hash,
                pin_state = 'active',
                failed_attempts = 0,
                locked_at = NULL,
                last_verified_at = NOW()
            WHERE device_pins.pin_state = 'forgotten'
            RETURNING id, user_id, device_id, pin_hash, failed_attempts, locked_at,
                      last_verified_at, created_at, updated_at, pin_state
            "#,
        )
        .bind(id)
        .bind(user_id)
        .bind(device_id)
        .bind(&pin_hash)
        .fetch_optional(self.db_manager.write_pool())
        .await?;

        match row {
            Some(row) => {
                let pin_state_str: String = row.get("pin_state");
                Ok(DevicePin {
                    id: row.get("id"),
                    user_id: row.get("user_id"),
                    device_id: row.get("device_id"),
                    pin_hash: row.get("pin_hash"),
                    failed_attempts: row.get("failed_attempts"),
                    locked_at: row.get("locked_at"),
                    last_verified_at: row.get("last_verified_at"),
                    created_at: row.get("created_at"),
                    updated_at: row.get("updated_at"),
                    pin_state: pin_state_str.parse().unwrap_or(PinState::Active),
                })
            }
            None => {
                // No row returned means conflict hit but pin_state was not 'forgotten'
                anyhow::bail!("PIN already exists and is not in forgotten state")
            }
        }
    }

    /// Delete PIN for a device
    pub async fn delete_pin(&self, user_id: Uuid, device_id: &str) -> Result<bool> {
        let result = sqlx::query(
            r#"
            DELETE FROM device_pins
            WHERE user_id = $1 AND device_id = $2
            "#,
        )
        .bind(user_id)
        .bind(device_id)
        .execute(self.db_manager.write_pool())
        .await?;

        Ok(result.rows_affected() > 0)
    }

    /// Get all PINs for a user (for listing devices)
    pub async fn get_user_devices(&self, user_id: Uuid) -> Result<Vec<DevicePin>> {
        let rows = sqlx::query(
            r#"
            SELECT id, user_id, device_id, pin_hash, failed_attempts, locked_at,
                   last_verified_at, created_at, updated_at, pin_state
            FROM device_pins
            WHERE user_id = $1
            ORDER BY created_at DESC
            "#,
        )
        .bind(user_id)
        .fetch_all(self.db_manager.read_pool())
        .await?;

        Ok(rows
            .into_iter()
            .map(|row| {
                let pin_state_str: String = row.get("pin_state");
                DevicePin {
                    id: row.get("id"),
                    user_id: row.get("user_id"),
                    device_id: row.get("device_id"),
                    pin_hash: row.get("pin_hash"),
                    failed_attempts: row.get("failed_attempts"),
                    locked_at: row.get("locked_at"),
                    last_verified_at: row.get("last_verified_at"),
                    created_at: row.get("created_at"),
                    updated_at: row.get("updated_at"),
                    pin_state: pin_state_str.parse().unwrap_or(PinState::Active),
                }
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pin_hashing() {
        let pin = "1234";
        let hash = DevicePinStore::hash_pin(pin).unwrap();

        // Hash should be different from input
        assert_ne!(hash, pin);

        // Should verify correctly
        assert!(DevicePinStore::verify_pin(pin, &hash).unwrap());

        // Wrong PIN should not verify
        assert!(!DevicePinStore::verify_pin("5678", &hash).unwrap());
    }

    #[test]
    fn test_pin_format_validation() {
        // Valid PINs
        assert!(DevicePinStore::hash_pin("1234").is_ok());
        assert!(DevicePinStore::hash_pin("123456").is_ok());

        // Empty PIN still hashes (validation should be in handler)
        assert!(DevicePinStore::hash_pin("").is_ok());
    }
}
