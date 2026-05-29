use aes_gcm::aead::{rand_core::RngCore, Aead, OsRng};
use aes_gcm::{Aes256Gcm, KeyInit, Nonce};
use anyhow::{anyhow, Result};
use base64::{engine::general_purpose::STANDARD as BASE64_STANDARD, Engine};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, QueryBuilder};
use std::sync::OnceLock;
use uuid::Uuid;

const VANITY_KEYPAIR_ENCRYPTION_KEY_ENV: &str = "VANITY_KEYPAIR_ENCRYPTION_KEY";
const VANITY_KEYPAIR_ENCRYPTION_VERSION: u8 = 1;
const VANITY_KEYPAIR_NONCE_LEN: usize = 12;

static VANITY_KEYPAIR_CRYPTO: OnceLock<VanityKeypairCrypto> = OnceLock::new();

#[derive(Clone, Serialize, Deserialize, sqlx::FromRow)]
pub struct VanityKeypair {
    pub id: Uuid,
    pub public_key: String,
    #[serde(skip_serializing)] // Never serialize secret key
    pub secret_key: Vec<u8>,
    pub status: String,
    pub created_at: DateTime<Utc>,
    pub consumed_at: Option<DateTime<Utc>>,
    pub consumed_by: Option<Uuid>,
}

impl std::fmt::Debug for VanityKeypair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VanityKeypair")
            .field("id", &self.id)
            .field("public_key", &self.public_key)
            .field("secret_key", &"[REDACTED]")
            .field("status", &self.status)
            .field("created_at", &self.created_at)
            .field("consumed_at", &self.consumed_at)
            .field("consumed_by", &self.consumed_by)
            .finish()
    }
}

#[derive(Debug, Clone)]
struct VanityKeypairCrypto {
    key: Option<[u8; 32]>,
    allow_plaintext: bool,
}

#[derive(Debug)]
struct DecryptedSecret {
    plaintext: Vec<u8>,
    was_encrypted: bool,
}

impl VanityKeypairCrypto {
    fn from_env() -> Result<Self> {
        let environment = shared::types::Environment::from_env();
        let allow_plaintext = environment.is_local();

        let key = match std::env::var(VANITY_KEYPAIR_ENCRYPTION_KEY_ENV) {
            Ok(raw) => Some(Self::parse_key(&raw)?),
            Err(_) => None,
        };

        if key.is_none() && !allow_plaintext {
            return Err(anyhow!(
                "{VANITY_KEYPAIR_ENCRYPTION_KEY_ENV} must be set in non-local environments"
            ));
        }

        if key.is_none() && allow_plaintext {
            tracing::warn!(
                "{} not set; vanity keypair secrets will be stored in plaintext (local only)",
                VANITY_KEYPAIR_ENCRYPTION_KEY_ENV
            );
        }

        Ok(Self {
            key,
            allow_plaintext,
        })
    }

    fn parse_key(raw: &str) -> Result<[u8; 32]> {
        let decoded = BASE64_STANDARD.decode(raw.trim()).map_err(|e| {
            anyhow!("Invalid base64 key for {VANITY_KEYPAIR_ENCRYPTION_KEY_ENV}: {e}")
        })?;
        if decoded.len() != 32 {
            return Err(anyhow!(
                "{VANITY_KEYPAIR_ENCRYPTION_KEY_ENV} must decode to 32 bytes (got {})",
                decoded.len()
            ));
        }
        let mut key = [0u8; 32];
        key.copy_from_slice(&decoded);
        Ok(key)
    }

    fn can_encrypt(&self) -> bool {
        self.key.is_some()
    }

    fn is_encrypted(data: &[u8]) -> bool {
        data.len() > 1 + VANITY_KEYPAIR_NONCE_LEN && data[0] == VANITY_KEYPAIR_ENCRYPTION_VERSION
    }

    fn encrypt(&self, plaintext: &[u8]) -> Result<Vec<u8>> {
        let Some(key) = self.key else {
            if self.allow_plaintext {
                return Ok(plaintext.to_vec());
            }
            return Err(anyhow!(
                "{VANITY_KEYPAIR_ENCRYPTION_KEY_ENV} not set; refusing to store plaintext vanity keypair secret"
            ));
        };

        let cipher =
            Aes256Gcm::new_from_slice(&key).map_err(|e| anyhow!("Failed to init AES-GCM: {e}"))?;
        let mut nonce_bytes = [0u8; VANITY_KEYPAIR_NONCE_LEN];
        OsRng.fill_bytes(&mut nonce_bytes);
        #[allow(deprecated)]
        let nonce = Nonce::from_slice(&nonce_bytes);
        let ciphertext = cipher
            .encrypt(nonce, plaintext)
            .map_err(|e| anyhow!("Failed to encrypt vanity keypair secret: {e}"))?;

        let mut out = Vec::with_capacity(1 + VANITY_KEYPAIR_NONCE_LEN + ciphertext.len());
        out.push(VANITY_KEYPAIR_ENCRYPTION_VERSION);
        out.extend_from_slice(&nonce_bytes);
        out.extend_from_slice(&ciphertext);
        Ok(out)
    }

    fn decrypt(&self, data: &[u8]) -> Result<DecryptedSecret> {
        if !Self::is_encrypted(data) {
            if self.key.is_none() && !self.allow_plaintext {
                return Err(anyhow!(
                    "Plaintext vanity keypair secret found but {VANITY_KEYPAIR_ENCRYPTION_KEY_ENV} is not set"
                ));
            }

            if self.key.is_some() && !self.allow_plaintext {
                tracing::warn!(
                    "Plaintext vanity keypair secret found; consider migrating to encrypted storage"
                );
            }

            return Ok(DecryptedSecret {
                plaintext: data.to_vec(),
                was_encrypted: false,
            });
        }

        let Some(key) = self.key else {
            return Err(anyhow!(
                "Encrypted vanity keypair secret found but {VANITY_KEYPAIR_ENCRYPTION_KEY_ENV} is not set"
            ));
        };

        if data.len() <= 1 + VANITY_KEYPAIR_NONCE_LEN {
            return Err(anyhow!("Encrypted vanity keypair secret is too short"));
        }

        #[allow(deprecated)]
        let nonce = Nonce::from_slice(&data[1..1 + VANITY_KEYPAIR_NONCE_LEN]);
        let ciphertext = &data[1 + VANITY_KEYPAIR_NONCE_LEN..];
        let cipher =
            Aes256Gcm::new_from_slice(&key).map_err(|e| anyhow!("Failed to init AES-GCM: {e}"))?;
        let plaintext = cipher
            .decrypt(nonce, ciphertext)
            .map_err(|e| anyhow!("Failed to decrypt vanity keypair secret: {e}"))?;

        Ok(DecryptedSecret {
            plaintext,
            was_encrypted: true,
        })
    }
}

fn vanity_keypair_crypto() -> Result<&'static VanityKeypairCrypto> {
    if let Some(crypto) = VANITY_KEYPAIR_CRYPTO.get() {
        return Ok(crypto);
    }

    let crypto = VanityKeypairCrypto::from_env()?;
    let _ = VANITY_KEYPAIR_CRYPTO.set(crypto);
    VANITY_KEYPAIR_CRYPTO
        .get()
        .ok_or_else(|| anyhow!("Failed to initialize vanity keypair crypto"))
}

#[derive(Debug, Clone)]
pub struct VanityKeypairQueries {
    pool: PgPool,
}

impl VanityKeypairQueries {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Get the count of available keypairs
    pub async fn count_available(&self) -> Result<i64> {
        let result = sqlx::query_scalar!(
            r#"
            SELECT COUNT(*) as "count!"
            FROM vanity_keypairs
            WHERE status = 'available'
            "#
        )
        .fetch_one(&self.pool)
        .await?;

        Ok(result)
    }

    /// Get the total count of all keypairs
    pub async fn count_total(&self) -> Result<i64> {
        let result = sqlx::query_scalar!(
            r#"
            SELECT COUNT(*) as "count!"
            FROM vanity_keypairs
            "#
        )
        .fetch_one(&self.pool)
        .await?;

        Ok(result)
    }

    /// Insert a batch of keypairs
    pub async fn insert_batch(&self, keypairs: Vec<(String, Vec<u8>)>) -> Result<usize> {
        if keypairs.is_empty() {
            return Ok(0);
        }

        let crypto = vanity_keypair_crypto()?;
        let mut tx = self.pool.begin().await?;
        let mut inserted = 0;

        for (public_key, secret_key) in keypairs {
            let encrypted_secret = crypto.encrypt(&secret_key)?;
            let result = sqlx::query!(
                r#"
                INSERT INTO vanity_keypairs (public_key, secret_key, status)
                VALUES ($1, $2, 'available')
                ON CONFLICT (public_key) DO NOTHING
                "#,
                public_key,
                encrypted_secret
            )
            .execute(&mut *tx)
            .await?;

            inserted += result.rows_affected() as usize;
        }

        tx.commit().await?;

        Ok(inserted)
    }

    /// Consume one available keypair (atomic operation)
    /// Returns the keypair if available, None otherwise
    pub async fn consume_one(&self, user_id: Option<Uuid>) -> Result<Option<VanityKeypair>> {
        let mut keypair = sqlx::query_as!(
            VanityKeypair,
            r#"
            UPDATE vanity_keypairs
            SET 
                status = 'consumed',
                consumed_at = NOW(),
                consumed_by = $1
            WHERE id = (
                SELECT id 
                FROM vanity_keypairs 
                WHERE status = 'available'
                ORDER BY created_at ASC
                LIMIT 1
                FOR UPDATE SKIP LOCKED
            )
            RETURNING id, public_key, secret_key, status, created_at, consumed_at, consumed_by
            "#,
            user_id
        )
        .fetch_optional(&self.pool)
        .await?;

        if let Some(ref mut kp) = keypair {
            let crypto = vanity_keypair_crypto()?;
            let decrypted = crypto.decrypt(&kp.secret_key)?;
            kp.secret_key = decrypted.plaintext;

            if !decrypted.was_encrypted && crypto.can_encrypt() {
                let encrypted = crypto.encrypt(&kp.secret_key)?;
                let _ = sqlx::query!(
                    r#"
                    UPDATE vanity_keypairs
                    SET secret_key = $1
                    WHERE id = $2
                    "#,
                    encrypted,
                    kp.id
                )
                .execute(&self.pool)
                .await?;
            }
        }

        Ok(keypair)
    }

    /// Get pool statistics
    pub async fn get_stats(&self) -> Result<VanityKeypairStats> {
        let stats = sqlx::query_as!(
            VanityKeypairStats,
            r#"
            SELECT 
                COUNT(*) FILTER (WHERE status = 'available') as "available_count!",
                COUNT(*) FILTER (WHERE status = 'consumed') as "consumed_count!",
                COUNT(*) as "total_count!"
            FROM vanity_keypairs
            "#
        )
        .fetch_one(&self.pool)
        .await?;

        Ok(stats)
    }

    /// Return a consumed keypair back to available status (rollback on failure)
    /// Returns true if the keypair was successfully returned, false if not found or already available
    pub async fn return_keypair(&self, keypair_id: Uuid) -> Result<bool> {
        let result = sqlx::query!(
            r#"
            UPDATE vanity_keypairs
            SET
                status = 'available',
                consumed_at = NULL,
                consumed_by = NULL
            WHERE id = $1 AND status = 'consumed'
            "#,
            keypair_id
        )
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected() > 0)
    }

    /// Delete old consumed keypairs (for cleanup)
    pub async fn delete_old_consumed(&self, older_than_hours: i64) -> Result<u64> {
        let result = sqlx::query!(
            r#"
            DELETE FROM vanity_keypairs
            WHERE status = 'consumed'
            AND consumed_at < NOW() - INTERVAL '1 hour' * $1
            "#,
            older_than_hours as f64
        )
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected())
    }

    /// Get a list of available keypairs (for inspection/debugging)
    pub async fn list_available(&self, limit: i64) -> Result<Vec<VanityKeypair>> {
        let mut keypairs = sqlx::query_as!(
            VanityKeypair,
            r#"
            SELECT id, public_key, secret_key, status, created_at, consumed_at, consumed_by
            FROM vanity_keypairs
            WHERE status = 'available'
            ORDER BY created_at ASC
            LIMIT $1
            "#,
            limit
        )
        .fetch_all(&self.pool)
        .await?;

        let crypto = vanity_keypair_crypto()?;
        for keypair in &mut keypairs {
            let decrypted = crypto.decrypt(&keypair.secret_key)?;
            keypair.secret_key = decrypted.plaintext;
        }

        Ok(keypairs)
    }

    /// Backfill encryption for all vanity keypair secrets.
    /// Returns the number of rows updated.
    pub async fn backfill_encrypt_secrets(&self) -> Result<usize> {
        let crypto = vanity_keypair_crypto()?;
        if !crypto.can_encrypt() {
            return Err(anyhow!(
                "{VANITY_KEYPAIR_ENCRYPTION_KEY_ENV} must be set to backfill encryption"
            ));
        }

        let rows = sqlx::query!(
            r#"
            SELECT id, secret_key
            FROM vanity_keypairs
            "#
        )
        .fetch_all(&self.pool)
        .await?;

        let mut updates: Vec<(Uuid, Vec<u8>)> = Vec::new();
        for row in rows {
            if VanityKeypairCrypto::is_encrypted(&row.secret_key) {
                continue;
            }

            let encrypted = crypto.encrypt(&row.secret_key)?;
            updates.push((row.id, encrypted));
        }

        const BATCH_SIZE: usize = 250;
        let mut updated = 0usize;
        for chunk in updates.chunks(BATCH_SIZE) {
            let mut builder = QueryBuilder::new(
                "UPDATE vanity_keypairs AS vk SET secret_key = v.secret_key FROM (",
            );
            builder.push_values(chunk, |mut row, record| {
                row.push_bind(record.0).push_bind(&record.1);
            });
            builder.push(") AS v(id, secret_key) WHERE vk.id = v.id");

            builder.build().execute(&self.pool).await?;
            updated += chunk.len();
        }

        Ok(updated)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow)]
pub struct VanityKeypairStats {
    pub available_count: i64,
    pub consumed_count: i64,
    pub total_count: i64,
}
