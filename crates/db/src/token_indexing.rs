use anyhow::Result;
use chrono::{DateTime, Utc};
use rust_decimal::{
    prelude::{FromPrimitive, ToPrimitive},
    Decimal,
};
use serde_json::{json, Value};
use sqlx::{postgres::PgRow, Row};
use std::collections::HashMap;
use std::str::FromStr;
use uuid::Uuid;

use crate::config::DatabaseManager;

#[derive(Debug, Clone)]
pub struct IndexedToken {
    pub id: uuid::Uuid,
    pub token_mint: String,
    pub create_transaction_hash: String,
    pub creator_address: String,
    pub token_name: String,
    pub token_symbol: String,
    pub token_uri: String,
    pub virtual_pool_address: Option<String>,
    pub config_address: Option<String>,
    pub escrow_address: Option<String>,
    pub total_supply: Decimal,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct IndexedTrade {
    pub id: uuid::Uuid,
    pub token_mint: String,
    pub transaction_hash: String,
    pub transaction_type: String,
    pub current_price_in_sol: Decimal,
    pub amount_sol: Decimal,
    pub amount_token: Decimal,
    pub user_address: String,
    pub virtual_pool: String,
    pub bonding_curve_progress: Decimal,
    pub market_cap: Decimal,
    pub quote_reserve: Option<Decimal>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct WalletPositionTrade {
    pub id: uuid::Uuid,
    pub transaction_hash: String,
    pub token_mint: String,
    pub transaction_type: String,
    pub amount_sol: Decimal,
    pub amount_token: Decimal,
    pub sol_usd_price: Option<Decimal>,
    pub created_at: DateTime<Utc>,
}

/// Token holder entry for aggregated profile API
#[derive(Debug, Clone)]
pub struct TokenHolderRow {
    pub user_address: String,
    pub net_holdings: Decimal,
    pub first_bought_at: DateTime<Utc>,
    pub total_buys: i64,
    pub total_sells: i64,
}

/// Trade activity entry for profile API
#[derive(Debug, Clone)]
pub struct TradeActivityRow {
    pub id: Uuid,
    pub transaction_hash: String,
    pub transaction_type: String,
    pub user_address: String,
    pub amount_sol: Decimal,
    pub amount_token: Decimal,
    pub current_price_in_sol: Decimal,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone)]
pub struct TokenIndexingQueries {
    db_manager: DatabaseManager,
}

impl TokenIndexingQueries {
    pub fn new(db_manager: DatabaseManager) -> Self {
        Self { db_manager }
    }

    /// Create or update a token entry from Create transaction
    #[allow(clippy::too_many_arguments)]
    pub async fn upsert_token(
        &self,
        token_mint: &str,
        create_transaction_hash: &str,
        creator_address: &str,
        token_name: &str,
        token_symbol: &str,
        token_uri: &str,
        virtual_pool_address: Option<&str>,
        config_address: Option<&str>,
        escrow_address: Option<&str>,
        created_at: Option<DateTime<Utc>>,
    ) -> Result<IndexedToken> {
        let row: PgRow = if created_at.is_some() {
            sqlx::query(
                r#"
                INSERT INTO indexed_tokens (
                    token_mint, create_transaction_hash,
                    creator_address, token_name, token_symbol, token_uri,
                    virtual_pool_address, config_address, escrow_address, created_at
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                ON CONFLICT (token_mint) 
                DO UPDATE SET
                    create_transaction_hash = EXCLUDED.create_transaction_hash,
                    creator_address = EXCLUDED.creator_address,
                    token_name = EXCLUDED.token_name,
                    token_symbol = EXCLUDED.token_symbol,
                    token_uri = EXCLUDED.token_uri,
                    virtual_pool_address = EXCLUDED.virtual_pool_address,
                    config_address = EXCLUDED.config_address,
                    escrow_address = EXCLUDED.escrow_address,
                    created_at = EXCLUDED.created_at
                RETURNING *
                "#,
            )
            .bind(token_mint)
            .bind(create_transaction_hash)
            .bind(creator_address)
            .bind(token_name)
            .bind(token_symbol)
            .bind(token_uri)
            .bind(virtual_pool_address)
            .bind(config_address)
            .bind(escrow_address)
            .bind(created_at)
            .fetch_one(self.db_manager.write_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to upsert token: {:?}", e);
                e
            })?
        } else {
            sqlx::query(
                r#"
                INSERT INTO indexed_tokens (
                    token_mint, create_transaction_hash,
                    creator_address, token_name, token_symbol, token_uri,
                    virtual_pool_address, config_address, escrow_address
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                ON CONFLICT (token_mint) 
                DO UPDATE SET
                    create_transaction_hash = EXCLUDED.create_transaction_hash,
                    creator_address = EXCLUDED.creator_address,
                    token_name = EXCLUDED.token_name,
                    token_symbol = EXCLUDED.token_symbol,
                    token_uri = EXCLUDED.token_uri,
                    virtual_pool_address = EXCLUDED.virtual_pool_address,
                    config_address = EXCLUDED.config_address,
                    escrow_address = EXCLUDED.escrow_address
                RETURNING *
                "#,
            )
            .bind(token_mint)
            .bind(create_transaction_hash)
            .bind(creator_address)
            .bind(token_name)
            .bind(token_symbol)
            .bind(token_uri)
            .bind(virtual_pool_address)
            .bind(config_address)
            .bind(escrow_address)
            .fetch_one(self.db_manager.write_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to upsert token: {:?}", e);
                e
            })?
        };

        Ok(IndexedToken {
            id: row.get("id"),
            token_mint: row.get("token_mint"),
            create_transaction_hash: row.get("create_transaction_hash"),
            creator_address: row.get("creator_address"),
            token_name: row.get("token_name"),
            token_symbol: row.get("token_symbol"),
            token_uri: row.get("token_uri"),
            virtual_pool_address: row.get("virtual_pool_address"),
            config_address: row.get("config_address"),
            escrow_address: row.get("escrow_address"),
            total_supply: row.get("total_supply"),
            created_at: row.get("created_at"),
        })
    }

    /// Get token by mint address
    pub async fn get_token_by_mint(&self, token_mint: &str) -> Result<Option<IndexedToken>> {
        let row = sqlx::query("SELECT * FROM indexed_tokens WHERE token_mint = $1")
            .bind(token_mint)
            .fetch_optional(self.db_manager.read_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to get token by mint: {:?}", e);
                e
            })?;

        Ok(row.map(|r| IndexedToken {
            id: r.get("id"),
            token_mint: r.get("token_mint"),
            create_transaction_hash: r.get("create_transaction_hash"),
            creator_address: r.get("creator_address"),
            token_name: r.get("token_name"),
            token_symbol: r.get("token_symbol"),
            token_uri: r.get("token_uri"),
            virtual_pool_address: r.get("virtual_pool_address"),
            config_address: r.get("config_address"),
            escrow_address: r.get("escrow_address"),
            total_supply: r.get("total_supply"),
            created_at: r.get("created_at"),
        }))
    }

    /// Fetch multiple tokens by their mint addresses.
    pub async fn get_tokens_by_mints(&self, token_mints: &[String]) -> Result<Vec<IndexedToken>> {
        if token_mints.is_empty() {
            return Ok(Vec::new());
        }

        let rows = sqlx::query(
            r#"
            SELECT *
            FROM indexed_tokens
            WHERE token_mint = ANY($1)
            "#,
        )
        .bind(token_mints)
        .fetch_all(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to get tokens by mints: {:?}", e);
            e
        })?;

        Ok(rows
            .into_iter()
            .map(|r| IndexedToken {
                id: r.get("id"),
                token_mint: r.get("token_mint"),
                create_transaction_hash: r.get("create_transaction_hash"),
                creator_address: r.get("creator_address"),
                token_name: r.get("token_name"),
                token_symbol: r.get("token_symbol"),
                token_uri: r.get("token_uri"),
                virtual_pool_address: r.get("virtual_pool_address"),
                config_address: r.get("config_address"),
                escrow_address: r.get("escrow_address"),
                total_supply: r.get("total_supply"),
                created_at: r.get("created_at"),
            })
            .collect())
    }

    fn escape_like_pattern(input: &str) -> String {
        input
            .replace('\\', "\\\\")
            .replace('%', "\\%")
            .replace('_', "\\_")
    }

    /// List Streamfun tokens (mint suffix `STM`) with optional search query.
    ///
    /// Search matches token name, symbol, or mint (case-insensitive).
    pub async fn get_streamfun_tokens(
        &self,
        search_query: Option<&str>,
        limit: i64,
    ) -> Result<Vec<IndexedToken>> {
        let rows = if let Some(q) = search_query {
            let escaped = format!("%{}%", Self::escape_like_pattern(q));
            sqlx::query(
                r#"
                SELECT *
                FROM indexed_tokens
                WHERE token_mint LIKE '%STM'
                  AND (
                      token_name ILIKE $1 ESCAPE '\'
                      OR token_symbol ILIKE $1 ESCAPE '\'
                      OR token_mint ILIKE $1 ESCAPE '\'
                  )
                ORDER BY created_at DESC, id DESC
                LIMIT $2
                "#,
            )
            .bind(escaped)
            .bind(limit)
            .fetch_all(self.db_manager.read_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to get streamfun tokens with search: {:?}", e);
                e
            })?
        } else {
            sqlx::query(
                r#"
                SELECT *
                FROM indexed_tokens
                WHERE token_mint LIKE '%STM'
                ORDER BY created_at DESC, id DESC
                LIMIT $1
                "#,
            )
            .bind(limit)
            .fetch_all(self.db_manager.read_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to get streamfun tokens: {:?}", e);
                e
            })?
        };

        Ok(rows
            .into_iter()
            .map(|r| IndexedToken {
                id: r.get("id"),
                token_mint: r.get("token_mint"),
                create_transaction_hash: r.get("create_transaction_hash"),
                creator_address: r.get("creator_address"),
                token_name: r.get("token_name"),
                token_symbol: r.get("token_symbol"),
                token_uri: r.get("token_uri"),
                virtual_pool_address: r.get("virtual_pool_address"),
                config_address: r.get("config_address"),
                escrow_address: r.get("escrow_address"),
                total_supply: r.get("total_supply"),
                created_at: r.get("created_at"),
            })
            .collect())
    }

    /// Check if a token create has already been recorded by create transaction hash
    pub async fn token_exists_by_create_hash(&self, tx_hash: &str) -> Result<bool> {
        let exists =
            sqlx::query("SELECT 1 FROM indexed_tokens WHERE create_transaction_hash = $1 LIMIT 1")
                .bind(tx_hash)
                .fetch_optional(self.db_manager.read_pool())
                .await
                .map_err(|e| {
                    tracing::error!("Failed to check if token exists by create hash: {:?}", e);
                    e
                })?
                .is_some();
        Ok(exists)
    }

    /// Get new tokens ordered by creation date
    pub async fn get_new_tokens(&self, limit: i64) -> Result<Vec<IndexedToken>> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM indexed_tokens
            ORDER BY created_at DESC
            LIMIT $1
            "#,
        )
        .bind(limit)
        .fetch_all(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to get new tokens: {:?}", e);
            e
        })?;

        Ok(rows
            .into_iter()
            .map(|r| IndexedToken {
                id: r.get("id"),
                token_mint: r.get("token_mint"),
                create_transaction_hash: r.get("create_transaction_hash"),
                creator_address: r.get("creator_address"),
                token_name: r.get("token_name"),
                token_symbol: r.get("token_symbol"),
                token_uri: r.get("token_uri"),
                virtual_pool_address: r.get("virtual_pool_address"),
                config_address: r.get("config_address"),
                total_supply: r.get("total_supply"),
                created_at: r.get("created_at"),
                escrow_address: r.get("escrow_address"),
            })
            .collect())
    }

    /// Cursor-based pagination for new tokens (ordered by created_at DESC, id DESC)
    pub async fn get_new_tokens_paginated(
        &self,
        cursor: Option<(DateTime<Utc>, Uuid)>,
        limit: i64,
    ) -> Result<(Vec<IndexedToken>, bool)> {
        let fetch_limit = limit + 1;

        let rows = if let Some((cursor_created_at, cursor_id)) = cursor {
            sqlx::query(
                r#"
                SELECT *
                FROM indexed_tokens
                WHERE created_at < $1
                   OR (created_at = $1 AND id < $2)
                ORDER BY created_at DESC, id DESC
                LIMIT $3
                "#,
            )
            .bind(cursor_created_at)
            .bind(cursor_id)
            .bind(fetch_limit)
            .fetch_all(self.db_manager.read_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to get new tokens paginated: {:?}", e);
                e
            })?
        } else {
            sqlx::query(
                r#"
                SELECT *
                FROM indexed_tokens
                ORDER BY created_at DESC, id DESC
                LIMIT $1
                "#,
            )
            .bind(fetch_limit)
            .fetch_all(self.db_manager.read_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to get new tokens paginated: {:?}", e);
                e
            })?
        };

        let has_more = rows.len() > limit as usize;
        let tokens = rows
            .into_iter()
            .take(limit as usize)
            .map(|r| IndexedToken {
                id: r.get("id"),
                token_mint: r.get("token_mint"),
                create_transaction_hash: r.get("create_transaction_hash"),
                creator_address: r.get("creator_address"),
                token_name: r.get("token_name"),
                token_symbol: r.get("token_symbol"),
                token_uri: r.get("token_uri"),
                virtual_pool_address: r.get("virtual_pool_address"),
                config_address: r.get("config_address"),
                total_supply: r.get("total_supply"),
                created_at: r.get("created_at"),
                escrow_address: r.get("escrow_address"),
            })
            .collect();

        Ok((tokens, has_more))
    }

    /// Get all tokens launched by a specific creator address
    /// Get all tokens launched by a specific creator address
    pub async fn get_tokens_by_creator(
        &self,
        creator_address: &str,
    ) -> Result<Vec<(String, String)>> {
        let rows = sqlx::query(
            r#"
        SELECT token_mint, virtual_pool_address
        FROM indexed_tokens
        WHERE creator_address = $1
        ORDER BY created_at DESC
        "#,
        )
        .bind(creator_address)
        .fetch_all(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to get tokens by creator: {:?}", e);
            e
        })?;

        Ok(rows
            .into_iter()
            .map(|r| (r.get("token_mint"), r.get("virtual_pool_address")))
            .collect())
    }

    /// Ensure token_rewards rows exist for the given creator + token mints.
    /// Also updates updated_at so we can reason about staleness.
    pub async fn upsert_token_rewards_for_creator(
        &self,
        creator_address: &str,
        token_mints: &[String],
    ) -> Result<()> {
        if token_mints.is_empty() {
            return Ok(());
        }

        sqlx::query(
            r#"
            INSERT INTO token_rewards (token_mint, creator_address, total_claimed_lamports, created_at, updated_at)
            SELECT UNNEST($1::text[]), $2, 0, NOW(), NOW()
            ON CONFLICT (token_mint)
            DO UPDATE SET
                creator_address = EXCLUDED.creator_address,
                updated_at = NOW()
            "#,
        )
        .bind(token_mints)
        .bind(creator_address)
        .execute(self.db_manager.write_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to upsert token_rewards rows: {:?}", e);
            e
        })?;

        Ok(())
    }

    /// Get total claimed lamports for a set of token mints.
    pub async fn get_claimed_lamports_by_token_mints(
        &self,
        token_mints: &[String],
    ) -> Result<HashMap<String, Decimal>> {
        if token_mints.is_empty() {
            return Ok(HashMap::new());
        }

        let rows = sqlx::query(
            r#"
            SELECT token_mint, total_claimed_lamports
            FROM token_rewards
            WHERE token_mint = ANY($1)
            "#,
        )
        .bind(token_mints)
        .fetch_all(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!(
                "Failed to fetch claimed lamports from token_rewards: {:?}",
                e
            );
            e
        })?;

        Ok(rows
            .into_iter()
            .map(|r| {
                let mint: String = r.get("token_mint");
                let claimed: Decimal = r.get("total_claimed_lamports");
                (mint, claimed)
            })
            .collect())
    }

    /// Add claimed lamports for a token (increment total_claimed_lamports).
    /// Uses UPSERT so the row is created if missing.
    pub async fn add_claimed_lamports_for_token(
        &self,
        creator_address: &str,
        token_mint: &str,
        claimed_lamports: u64,
    ) -> Result<()> {
        let claimed = Decimal::from(claimed_lamports);

        sqlx::query(
            r#"
            INSERT INTO token_rewards (token_mint, creator_address, total_claimed_lamports, created_at, updated_at)
            VALUES ($1, $2, $3, NOW(), NOW())
            ON CONFLICT (token_mint)
            DO UPDATE SET
                creator_address = EXCLUDED.creator_address,
                total_claimed_lamports = token_rewards.total_claimed_lamports + EXCLUDED.total_claimed_lamports,
                updated_at = NOW()
            "#,
        )
        .bind(token_mint)
        .bind(creator_address)
        .bind(claimed)
        .execute(self.db_manager.write_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to add claimed lamports for token_rewards: {:?}", e);
            e
        })?;

        Ok(())
    }

    /// Get tokens launched by creator with cursor-based pagination
    /// Returns (tokens, has_more_pages)
    pub async fn get_tokens_by_creator_paginated(
        &self,
        creator_address: &str,
        cursor: Option<(DateTime<Utc>, Uuid)>, // (created_at, id) for stable pagination
        limit: i64,
    ) -> Result<(Vec<IndexedToken>, bool)> {
        // Fetch limit + 1 to determine if there are more pages
        let fetch_limit = limit + 1;

        let rows = if let Some((cursor_created_at, cursor_id)) = cursor {
            sqlx::query(
                r#"
                SELECT * FROM indexed_tokens
                WHERE creator_address = $1
                  AND (created_at < $2 OR (created_at = $2 AND id < $3))
                ORDER BY created_at DESC, id DESC
                LIMIT $4
                "#,
            )
            .bind(creator_address)
            .bind(cursor_created_at)
            .bind(cursor_id)
            .bind(fetch_limit)
            .fetch_all(self.db_manager.read_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to get tokens by creator paginated: {:?}", e);
                e
            })?
        } else {
            sqlx::query(
                r#"
                SELECT * FROM indexed_tokens
                WHERE creator_address = $1
                ORDER BY created_at DESC, id DESC
                LIMIT $2
                "#,
            )
            .bind(creator_address)
            .bind(fetch_limit)
            .fetch_all(self.db_manager.read_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to get tokens by creator paginated: {:?}", e);
                e
            })?
        };

        let has_more = rows.len() > limit as usize;
        let tokens: Vec<IndexedToken> = rows
            .into_iter()
            .take(limit as usize)
            .map(|r| IndexedToken {
                id: r.get("id"),
                token_mint: r.get("token_mint"),
                create_transaction_hash: r.get("create_transaction_hash"),
                creator_address: r.get("creator_address"),
                token_name: r.get("token_name"),
                token_symbol: r.get("token_symbol"),
                token_uri: r.get("token_uri"),
                virtual_pool_address: r.get("virtual_pool_address"),
                config_address: r.get("config_address"),
                escrow_address: r.get("escrow_address"),
                total_supply: r.get("total_supply"),
                created_at: r.get("created_at"),
            })
            .collect();

        Ok((tokens, has_more))
    }

    /// Get tokens launched by creators with cursor-based pagination
    /// Returns (tokens, has_more_pages)
    pub async fn get_tokens_by_creators_paginated(
        &self,
        creator_addresses: &[String],
        cursor: Option<(DateTime<Utc>, Uuid)>, // (created_at, id) for stable pagination
        limit: i64,
    ) -> Result<(Vec<IndexedToken>, bool)> {
        if creator_addresses.is_empty() {
            return Ok((Vec::new(), false));
        }

        let creator_addresses = creator_addresses.to_vec();
        let fetch_limit = limit + 1;

        let rows = if let Some((cursor_created_at, cursor_id)) = cursor {
            sqlx::query(
                r#"
                SELECT * FROM indexed_tokens
                WHERE creator_address = ANY($1)
                  AND (created_at < $2 OR (created_at = $2 AND id < $3))
                ORDER BY created_at DESC, id DESC
                LIMIT $4
                "#,
            )
            .bind(&creator_addresses)
            .bind(cursor_created_at)
            .bind(cursor_id)
            .bind(fetch_limit)
            .fetch_all(self.db_manager.read_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to get tokens by creators paginated: {:?}", e);
                e
            })?
        } else {
            sqlx::query(
                r#"
                SELECT * FROM indexed_tokens
                WHERE creator_address = ANY($1)
                ORDER BY created_at DESC, id DESC
                LIMIT $2
                "#,
            )
            .bind(&creator_addresses)
            .bind(fetch_limit)
            .fetch_all(self.db_manager.read_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to get tokens by creators paginated: {:?}", e);
                e
            })?
        };

        let has_more = rows.len() > limit as usize;
        let tokens: Vec<IndexedToken> = rows
            .into_iter()
            .take(limit as usize)
            .map(|r| IndexedToken {
                id: r.get("id"),
                token_mint: r.get("token_mint"),
                create_transaction_hash: r.get("create_transaction_hash"),
                creator_address: r.get("creator_address"),
                token_name: r.get("token_name"),
                token_symbol: r.get("token_symbol"),
                token_uri: r.get("token_uri"),
                virtual_pool_address: r.get("virtual_pool_address"),
                config_address: r.get("config_address"),
                escrow_address: r.get("escrow_address"),
                total_supply: r.get("total_supply"),
                created_at: r.get("created_at"),
            })
            .collect();

        Ok((tokens, has_more))
    }

    /// Get total count of tokens created by a specific address
    pub async fn count_tokens_by_creator(&self, creator_address: &str) -> Result<i64> {
        let row = sqlx::query(
            r#"
            SELECT COUNT(*) as total
            FROM indexed_tokens
            WHERE creator_address = $1
            "#,
        )
        .bind(creator_address)
        .fetch_one(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to count tokens by creator: {:?}", e);
            e
        })?;

        Ok(row.get::<i64, _>("total"))
    }

    /// Get total count of tokens created by any of the provided addresses
    pub async fn count_tokens_by_creators(&self, creator_addresses: &[String]) -> Result<i64> {
        if creator_addresses.is_empty() {
            return Ok(0);
        }

        let creator_addresses = creator_addresses.to_vec();
        let row = sqlx::query(
            r#"
            SELECT COUNT(*) as total
            FROM indexed_tokens
            WHERE creator_address = ANY($1)
            "#,
        )
        .bind(&creator_addresses)
        .fetch_one(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to count tokens by creators: {:?}", e);
            e
        })?;

        Ok(row.get::<i64, _>("total"))
    }
}

#[derive(Clone)]
pub struct TradeIndexingQueries {
    db_manager: DatabaseManager,
}

#[derive(Debug, Clone)]
pub struct TokenMetrics {
    pub current_price_in_sol: Decimal,
    pub current_price_in_usd: Decimal,
    pub volume_5m: Decimal,
    pub volume_1h: Decimal,
    pub volume_6h: Decimal,
    pub volume_24h: Decimal,
    pub pnl_5m: Decimal,
    pub pnl_1h: Decimal,
    pub pnl_6h: Decimal,
    pub pnl_24h: Decimal,
    pub trades: Value,
}

#[derive(Debug, Clone)]
pub struct TokenHeadlineMetrics {
    pub token_mint: String,
    pub bonding_curve_progress: Option<Decimal>,
    pub market_cap: Option<Decimal>,
    pub current_price_in_sol: Option<Decimal>,
    pub total_holders: i64,
}

#[derive(Debug, Clone)]
pub struct TradeStatistics {
    pub total_volume_usd: Decimal,
    pub unique_traders: i64,
    pub total_launched_tokens: i64,
}

#[derive(Debug, Clone)]
pub struct TokenSalesStats {
    pub unique_buyers: i64,
    pub volume_sol: Decimal,
    pub trades_count: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarketCapRepairSummary {
    pub trade_rows: i64,
    pub token_count: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarketCapRepairResult {
    pub summary: MarketCapRepairSummary,
    pub token_mints: Vec<String>,
}

impl TradeIndexingQueries {
    pub fn new(db_manager: DatabaseManager) -> Self {
        Self { db_manager }
    }

    /// Insert a trade (Buy/Sell transaction)
    #[allow(clippy::too_many_arguments)]
    pub async fn insert_trade(
        &self,
        token_mint: &str,
        transaction_hash: &str,
        transaction_type: &str,
        current_price_in_sol: Decimal,
        amount_sol: Decimal,
        amount_token: Decimal,
        user_address: &str,
        virtual_pool: &str,
        bonding_curve_progress: Decimal,
        market_cap: Decimal,
        quote_reserve: Option<Decimal>,
        created_at: Option<DateTime<Utc>>,
    ) -> Result<IndexedTrade> {
        let row: PgRow = if created_at.is_some() {
            sqlx::query(
                r#"
                INSERT INTO indexed_trades (
                    token_mint, transaction_hash, transaction_type,
                    current_price_in_sol, amount_sol, amount_token, user_address, virtual_pool, bonding_curve_progress, market_cap, quote_reserve, created_at
                )
                VALUES ($1, $2, $3, $4::numeric, $5::numeric, $6::numeric, $7, $8, $9::numeric, $10::numeric, $11::numeric, $12)
                RETURNING *
                "#,
            )
            .bind(token_mint)
            .bind(transaction_hash)
            .bind(transaction_type)
            .bind(current_price_in_sol.to_string())
            .bind(amount_sol.to_string())
            .bind(amount_token.to_string())
            .bind(user_address)
            .bind(virtual_pool)
            .bind(bonding_curve_progress.to_string())
            .bind(market_cap.to_string())
            .bind(quote_reserve.map(|q| q.to_string()))
            .bind(created_at)
            .fetch_one(self.db_manager.write_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to insert trade {:?}", e);
                e
            })?
        } else {
            sqlx::query(
                r#"
                INSERT INTO indexed_trades (
                    token_mint, transaction_hash, transaction_type,
                    current_price_in_sol, amount_sol, amount_token, user_address, virtual_pool, bonding_curve_progress, market_cap, quote_reserve, created_at
                )
                VALUES ($1, $2, $3, $4::numeric, $5::numeric, $6::numeric, $7, $8, $9::numeric, $10::numeric, $11::numeric, NOW())
                RETURNING *
                "#,
            )
            .bind(token_mint)
            .bind(transaction_hash)
            .bind(transaction_type)
            .bind(current_price_in_sol.to_string())
            .bind(amount_sol.to_string())
            .bind(amount_token.to_string())
            .bind(user_address)
            .bind(virtual_pool)
            .bind(bonding_curve_progress.to_string())
            .bind(market_cap.to_string())
            .bind(quote_reserve.map(|q| q.to_string()))
            .fetch_one(self.db_manager.write_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to insert trade {:?}", e);
                e
            })?
        };

        Ok(IndexedTrade {
            id: row.get("id"),
            token_mint: row.get("token_mint"),
            transaction_hash: row.get("transaction_hash"),
            transaction_type: row.get("transaction_type"),
            current_price_in_sol: row.get::<Decimal, _>("current_price_in_sol"),
            amount_sol: row.get::<Decimal, _>("amount_sol"),
            amount_token: row.get::<Decimal, _>("amount_token"),
            user_address: row.get("user_address"),
            virtual_pool: row.get("virtual_pool"),
            bonding_curve_progress: row.get::<Decimal, _>("bonding_curve_progress"),
            market_cap: row.get("market_cap"),
            quote_reserve: row.get("quote_reserve"),
            created_at: row.get("created_at"),
        })
    }

    pub async fn preview_full_supply_market_cap_repair(
        &self,
        migration_threshold: Decimal,
        token_mints: Option<&[String]>,
    ) -> Result<MarketCapRepairSummary> {
        let progress_scale = Decimal::from(1_000_000_000u64).to_string();
        let threshold = migration_threshold.to_string();

        let row = if let Some(token_mints) = token_mints.filter(|mints| !mints.is_empty()) {
            sqlx::query(
                r#"
                SELECT
                    COUNT(*) AS trade_rows,
                    COUNT(DISTINCT t.token_mint) AS token_count
                FROM indexed_trades t
                INNER JOIN indexed_tokens tok ON tok.token_mint = t.token_mint
                WHERE t.token_mint = ANY($3)
                  AND (
                      t.market_cap IS DISTINCT FROM (t.current_price_in_sol * tok.total_supply)
                      OR t.bonding_curve_progress IS DISTINCT FROM LEAST(
                          GREATEST(
                              ((t.current_price_in_sol * tok.total_supply * $1::numeric) / $2::numeric),
                              0::numeric
                          ),
                          1::numeric
                      )
                  )
                "#,
            )
            .bind(&progress_scale)
            .bind(&threshold)
            .bind(token_mints)
            .fetch_one(self.db_manager.read_pool())
            .await
        } else {
            sqlx::query(
                r#"
                SELECT
                    COUNT(*) AS trade_rows,
                    COUNT(DISTINCT t.token_mint) AS token_count
                FROM indexed_trades t
                INNER JOIN indexed_tokens tok ON tok.token_mint = t.token_mint
                WHERE
                    t.market_cap IS DISTINCT FROM (t.current_price_in_sol * tok.total_supply)
                    OR t.bonding_curve_progress IS DISTINCT FROM LEAST(
                        GREATEST(
                            ((t.current_price_in_sol * tok.total_supply * $1::numeric) / $2::numeric),
                            0::numeric
                        ),
                        1::numeric
                    )
                "#,
            )
            .bind(&progress_scale)
            .bind(&threshold)
            .fetch_one(self.db_manager.read_pool())
            .await
        }
        .map_err(|e| {
            tracing::error!("Failed to preview market cap repair: {:?}", e);
            e
        })?;

        Ok(MarketCapRepairSummary {
            trade_rows: row.get::<i64, _>("trade_rows"),
            token_count: row.get::<i64, _>("token_count"),
        })
    }

    pub async fn repair_full_supply_market_caps(
        &self,
        migration_threshold: Decimal,
        token_mints: Option<&[String]>,
    ) -> Result<MarketCapRepairResult> {
        let summary = self
            .preview_full_supply_market_cap_repair(migration_threshold, token_mints)
            .await?;
        let progress_scale = Decimal::from(1_000_000_000u64).to_string();
        let threshold = migration_threshold.to_string();

        let rows = if let Some(token_mints) = token_mints.filter(|mints| !mints.is_empty()) {
            sqlx::query(
                r#"
                WITH repaired AS (
                    UPDATE indexed_trades t
                    SET
                        market_cap = (t.current_price_in_sol * tok.total_supply),
                        bonding_curve_progress = LEAST(
                            GREATEST(
                                ((t.current_price_in_sol * tok.total_supply * $1::numeric) / $2::numeric),
                                0::numeric
                            ),
                            1::numeric
                        )
                    FROM indexed_tokens tok
                    WHERE t.token_mint = tok.token_mint
                      AND t.token_mint = ANY($3)
                      AND (
                          t.market_cap IS DISTINCT FROM (t.current_price_in_sol * tok.total_supply)
                          OR t.bonding_curve_progress IS DISTINCT FROM LEAST(
                              GREATEST(
                                  ((t.current_price_in_sol * tok.total_supply * $1::numeric) / $2::numeric),
                                  0::numeric
                              ),
                              1::numeric
                          )
                      )
                    RETURNING t.token_mint
                )
                SELECT DISTINCT token_mint
                FROM repaired
                ORDER BY token_mint
                "#,
            )
            .bind(&progress_scale)
            .bind(&threshold)
            .bind(token_mints)
            .fetch_all(self.db_manager.write_pool())
            .await
        } else {
            sqlx::query(
                r#"
                WITH repaired AS (
                    UPDATE indexed_trades t
                    SET
                        market_cap = (t.current_price_in_sol * tok.total_supply),
                        bonding_curve_progress = LEAST(
                            GREATEST(
                                ((t.current_price_in_sol * tok.total_supply * $1::numeric) / $2::numeric),
                                0::numeric
                            ),
                            1::numeric
                        )
                    FROM indexed_tokens tok
                    WHERE t.token_mint = tok.token_mint
                      AND (
                          t.market_cap IS DISTINCT FROM (t.current_price_in_sol * tok.total_supply)
                          OR t.bonding_curve_progress IS DISTINCT FROM LEAST(
                              GREATEST(
                                  ((t.current_price_in_sol * tok.total_supply * $1::numeric) / $2::numeric),
                                  0::numeric
                              ),
                              1::numeric
                          )
                      )
                    RETURNING t.token_mint
                )
                SELECT DISTINCT token_mint
                FROM repaired
                ORDER BY token_mint
                "#,
            )
            .bind(&progress_scale)
            .bind(&threshold)
            .fetch_all(self.db_manager.write_pool())
            .await
        }
        .map_err(|e| {
            tracing::error!("Failed to repair market cap drift: {:?}", e);
            e
        })?;

        Ok(MarketCapRepairResult {
            summary,
            token_mints: rows
                .into_iter()
                .map(|row| row.get::<String, _>("token_mint"))
                .collect(),
        })
    }

    /// Get token metrics with optimized SQL aggregation
    ///
    /// Uses separate queries for:
    /// 1. Aggregated volumes (SQL SUM with FILTER) - single pass over 24h data
    /// 2. Historical prices at specific time windows - indexed lookups
    /// 3. Recent 50 trades for display - limited fetch
    pub async fn get_token_metrics(
        &self,
        token_mint: &str,
        coingecko_sol_usd_price: f64,
    ) -> Result<TokenMetrics> {
        // Convert SOL/USD price to Decimal for calculations
        let sol_usd_price = Decimal::from_f64(coingecko_sol_usd_price).unwrap_or(Decimal::ZERO);

        // Query 1: Get aggregated volumes (in SOL units) and current price in a single SQL query.
        // Note: indexed_trades.amount_sol and amount_token are already stored in UI units
        // (SOL and whole tokens), so we do NOT divide by decimals here.
        let metrics_row = sqlx::query(
            r#"
            WITH trade_values AS (
                SELECT
                    created_at,
                    CASE
                        WHEN transaction_type = 'buy'
                        THEN ABS(amount_sol::numeric)
                        ELSE ABS(amount_token::numeric) * current_price_in_sol::numeric
                    END as trade_value_sol
                FROM indexed_trades
                WHERE token_mint = $1
                  AND created_at >= NOW() - INTERVAL '24 hours'
            )
            SELECT
                (SELECT current_price_in_sol FROM indexed_trades
                 WHERE token_mint = $1 ORDER BY created_at DESC LIMIT 1) as current_price,
                COALESCE(SUM(trade_value_sol) FILTER (WHERE created_at >= NOW() - INTERVAL '5 minutes'), 0) as vol_5m,
                COALESCE(SUM(trade_value_sol) FILTER (WHERE created_at >= NOW() - INTERVAL '1 hour'), 0) as vol_1h,
                COALESCE(SUM(trade_value_sol) FILTER (WHERE created_at >= NOW() - INTERVAL '6 hours'), 0) as vol_6h,
                COALESCE(SUM(trade_value_sol), 0) as vol_24h
            FROM trade_values
            "#,
        )
        .bind(token_mint)
        .fetch_one(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to get token metrics aggregates: {:?}", e);
            e
        })?;

        const DEFAULT_SQRT_PRICE: u128 = 1010369784169546209;
        let default_price_sol: f64 =
            get_token_price_from_sqrt_price(DEFAULT_SQRT_PRICE, 6, 9).unwrap_or(0.0000029);

        let current_price_sol: Decimal = metrics_row
            .get::<Option<Decimal>, _>("current_price")
            .unwrap_or(Decimal::from_f64(default_price_sol).unwrap());
        let volume_5m_sol: Decimal = metrics_row.get("vol_5m");
        let volume_1h_sol: Decimal = metrics_row.get("vol_1h");
        let volume_6h_sol: Decimal = metrics_row.get("vol_6h");
        let volume_24h_sol: Decimal = metrics_row.get("vol_24h");

        // Convert volumes to USD
        let volume_5m = volume_5m_sol * sol_usd_price;
        let volume_1h = volume_1h_sol * sol_usd_price;
        let volume_6h = volume_6h_sol * sol_usd_price;
        let volume_24h = volume_24h_sol * sol_usd_price;

        let current_price_usd = current_price_sol * sol_usd_price;

        // Query 2: Get historical prices at specific time windows
        // Uses indexed lookups instead of linear search through all trades
        let prices_row = sqlx::query(
            r#"
            SELECT
                (SELECT current_price_in_sol FROM indexed_trades
                 WHERE token_mint = $1 AND created_at <= NOW() - INTERVAL '5 minutes'
                 ORDER BY created_at DESC LIMIT 1) as price_5m,
                (SELECT current_price_in_sol FROM indexed_trades
                 WHERE token_mint = $1 AND created_at <= NOW() - INTERVAL '1 hour'
                 ORDER BY created_at DESC LIMIT 1) as price_1h,
                (SELECT current_price_in_sol FROM indexed_trades
                 WHERE token_mint = $1 AND created_at <= NOW() - INTERVAL '6 hours'
                 ORDER BY created_at DESC LIMIT 1) as price_6h,
                (SELECT current_price_in_sol FROM indexed_trades
                 WHERE token_mint = $1 AND created_at <= NOW() - INTERVAL '24 hours'
                 ORDER BY created_at DESC LIMIT 1) as price_24h,
                (SELECT current_price_in_sol FROM indexed_trades
                 WHERE token_mint = $1
                 ORDER BY created_at ASC LIMIT 1) as earliest_price
            "#,
        )
        .bind(token_mint)
        .fetch_one(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to get historical prices: {:?}", e);
            e
        })?;

        let earliest_price_sol: Option<Decimal> = prices_row.get("earliest_price");
        let price_5m_sol = resolve_historical_reference_price(
            prices_row.get("price_5m"),
            earliest_price_sol,
            current_price_sol,
        );
        let price_1h_sol = resolve_historical_reference_price(
            prices_row.get("price_1h"),
            earliest_price_sol,
            current_price_sol,
        );
        let price_6h_sol = resolve_historical_reference_price(
            prices_row.get("price_6h"),
            earliest_price_sol,
            current_price_sol,
        );
        let price_24h_sol = resolve_historical_reference_price(
            prices_row.get("price_24h"),
            earliest_price_sol,
            current_price_sol,
        );

        // Convert historical prices to USD
        let price_5m_usd = price_5m_sol * sol_usd_price;
        let price_1h_usd = price_1h_sol * sol_usd_price;
        let price_6h_usd = price_6h_sol * sol_usd_price;
        let price_24h_usd = price_24h_sol * sol_usd_price;

        // Query 3: Get recent 50 trades for JSON response (limited fetch)
        let trades_rows = sqlx::query(
            r#"
            SELECT
                transaction_hash,
                transaction_type,
                current_price_in_sol,
                amount_sol,
                amount_token,
                user_address,
                bonding_curve_progress,
                market_cap,
                quote_reserve,
                created_at
            FROM indexed_trades
            WHERE token_mint = $1
            ORDER BY created_at DESC
            LIMIT 50
            "#,
        )
        .bind(token_mint)
        .fetch_all(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to get recent trades: {:?}", e);
            e
        })?;

        let trades_json = trades_rows
            .iter()
            .map(|row| {
                let created_at: DateTime<Utc> = row.get("created_at");
                let price_sol: Decimal = row.get::<Decimal, _>("current_price_in_sol");
                let price_usd = price_sol * sol_usd_price;

                json!({
                    "transaction_hash": row.get::<String, _>("transaction_hash"),
                    "transaction_type": row.get::<String, _>("transaction_type"),
                    "current_price_in_sol": price_sol,
                    "current_price_in_usd": price_usd,
                    "amount_sol": row.get::<Decimal, _>("amount_sol"),
                    "amount_token": row.get::<Decimal, _>("amount_token"),
                    "user_address": row.get::<String, _>("user_address"),
                    "bonding_curve_progress": row.get::<Decimal, _>("bonding_curve_progress"),
                    "quote_reserve": row.get::<Decimal, _>("quote_reserve"),
                    "market_cap": row.get::<Decimal, _>("market_cap"),
                    "created_at": created_at.to_rfc3339(),
                })
            })
            .collect::<Vec<_>>();

        Ok(TokenMetrics {
            current_price_in_sol: current_price_sol,
            current_price_in_usd: current_price_usd,
            volume_5m,
            volume_1h,
            volume_6h,
            volume_24h,
            pnl_5m: calculate_percent_change(current_price_usd, price_5m_usd),
            pnl_1h: calculate_percent_change(current_price_usd, price_1h_usd),
            pnl_6h: calculate_percent_change(current_price_usd, price_6h_usd),
            pnl_24h: calculate_percent_change(current_price_usd, price_24h_usd),
            trades: Value::Array(trades_json),
        })
    }

    /// Check if a trade already exists by transaction hash
    pub async fn trade_exists_by_hash(&self, tx_hash: &str) -> Result<bool> {
        let exists =
            sqlx::query("SELECT 1 FROM indexed_trades WHERE transaction_hash = $1 LIMIT 1")
                .bind(tx_hash)
                .fetch_optional(self.db_manager.read_pool())
                .await
                .map_err(|e| {
                    tracing::error!("Failed to check if trade exists by hash: {:?}", e);
                    e
                })?
                .is_some();
        Ok(exists)
    }

    /// Get trending tokens by volume for a specific time window
    ///
    /// Uses SQL aggregation for efficiency instead of loading all trades to memory.
    /// Volume is calculated as: buy trades use amount_sol, sell trades use (amount_token * price)
    pub async fn get_trending_tokens_by_volume(
        &self,
        hours: i64,
        limit: i64,
        sol_usd_price: f64,
    ) -> Result<Vec<(String, Decimal)>> {
        let sol_usd_price_decimal = Decimal::from_f64(sol_usd_price).unwrap_or(Decimal::ZERO);

        // SQL aggregation: GROUP BY token_mint with SUM of trade values (in SOL units).
        // indexed_trades.amount_sol and amount_token are already stored in UI units, so we don't divide by decimals here.
        let rows = sqlx::query(
            r#"
            SELECT
                token_mint,
                SUM(
                    CASE
                        WHEN transaction_type = 'buy'
                        THEN ABS(amount_sol::numeric)
                        ELSE ABS(amount_token::numeric) * current_price_in_sol::numeric
                    END
                ) as volume_sol
            FROM indexed_trades
            WHERE created_at >= NOW() - make_interval(hours => $1::int)
            GROUP BY token_mint
            HAVING SUM(
                CASE
                    WHEN transaction_type = 'buy'
                    THEN ABS(amount_sol::numeric)
                    ELSE ABS(amount_token::numeric) * current_price_in_sol::numeric
                END
            ) > 0
            ORDER BY volume_sol DESC
            LIMIT $2
            "#,
        )
        .bind(hours as i32)
        .bind(limit)
        .fetch_all(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to get trending tokens by volume: {:?}", e);
            e
        })?;

        // Convert SOL volume to USD
        let result: Vec<(String, Decimal)> = rows
            .into_iter()
            .map(|row| {
                let token_mint: String = row.get("token_mint");
                let volume_sol: Decimal = row.get("volume_sol");
                let volume_usd = volume_sol * sol_usd_price_decimal;
                (token_mint, volume_usd)
            })
            .collect();

        Ok(result)
    }

    /// Fetch latest bonding curve progress, market cap, and holder counts for a set of tokens.
    pub async fn get_token_headline_metrics(
        &self,
        token_mints: &[String],
    ) -> Result<Vec<TokenHeadlineMetrics>> {
        if token_mints.is_empty() {
            return Ok(Vec::new());
        }

        let rows = sqlx::query(
            r#"
            WITH latest_trades AS (
                SELECT DISTINCT ON (token_mint)
                    token_mint,
                    current_price_in_sol,
                    bonding_curve_progress,
                    market_cap
                FROM indexed_trades
                WHERE token_mint = ANY($1)
                ORDER BY token_mint, created_at DESC
            ),
            holders AS (
                SELECT
                    token_mint,
                    COUNT(DISTINCT CASE WHEN transaction_type = 'buy' THEN user_address END) AS holders
                FROM indexed_trades
                WHERE token_mint = ANY($1)
                GROUP BY token_mint
            )
            SELECT
                COALESCE(lt.token_mint, h.token_mint) AS token_mint,
                lt.current_price_in_sol,
                lt.bonding_curve_progress,
                lt.market_cap,
                COALESCE(h.holders, 0) AS holders
            FROM latest_trades lt
            FULL OUTER JOIN holders h ON lt.token_mint = h.token_mint
            "#,
        )
        .bind(token_mints)
        .fetch_all(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to get token headline metrics: {:?}", e);
            e
        })?;

        Ok(rows
            .into_iter()
            .map(|row| TokenHeadlineMetrics {
                token_mint: row.get("token_mint"),
                bonding_curve_progress: row.get::<Option<Decimal>, _>("bonding_curve_progress"),
                market_cap: row.get::<Option<Decimal>, _>("market_cap"),
                current_price_in_sol: row.get::<Option<Decimal>, _>("current_price_in_sol"),
                total_holders: row.get::<i64, _>("holders"),
            })
            .collect())
    }

    /// Fetch latest price_in_sol and market_cap for multiple tokens in a single query
    /// Returns HashMap<token_mint, (price_in_sol, price_in_usd, market_cap)>
    pub async fn get_latest_prices_batch(
        &self,
        token_mints: &[String],
        sol_usd_price: f64,
    ) -> Result<HashMap<String, (Decimal, Decimal, Decimal)>> {
        if token_mints.is_empty() {
            return Ok(HashMap::new());
        }

        let sol_usd_price_decimal = Decimal::from_f64(sol_usd_price).unwrap_or(Decimal::from(140));

        let rows = sqlx::query(
            r#"
            SELECT DISTINCT ON (token_mint)
                token_mint,
                current_price_in_sol,
                market_cap
            FROM indexed_trades
            WHERE token_mint = ANY($1)
            ORDER BY token_mint, created_at DESC
            "#,
        )
        .bind(token_mints)
        .fetch_all(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to get latest prices batch: {:?}", e);
            e
        })?;

        let mut prices = HashMap::new();
        for row in rows {
            let token_mint: String = row.get("token_mint");
            let price_in_sol: Decimal = row.get("current_price_in_sol");
            let price_in_usd = price_in_sol * sol_usd_price_decimal;
            let market_cap: Decimal = row.get("market_cap");

            prices.insert(token_mint, (price_in_sol, price_in_usd, market_cap));
        }

        Ok(prices)
    }

    /// Fetch ordered indexed trades for a wallet across the provided token mints.
    ///
    /// Amounts in `indexed_trades` are stored in UI units (SOL / token units), so callers can
    /// use them directly for weighted-average cost accounting.
    pub async fn get_wallet_position_trades(
        &self,
        user_address: &str,
        token_mints: &[String],
    ) -> Result<Vec<WalletPositionTrade>> {
        if token_mints.is_empty() {
            return Ok(Vec::new());
        }

        let rows = sqlx::query(
            r#"
            SELECT
                id,
                transaction_hash,
                token_mint,
                transaction_type,
                amount_sol,
                amount_token,
                sol_usd_price,
                created_at
            FROM indexed_trades
            WHERE LOWER(user_address) = LOWER($1)
              AND token_mint = ANY($2)
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(user_address)
        .bind(token_mints)
        .fetch_all(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!(
                user_address = %user_address,
                error = %e,
                "Failed to get wallet position trades"
            );
            e
        })?;

        Ok(rows
            .into_iter()
            .map(|row| WalletPositionTrade {
                id: row.get("id"),
                transaction_hash: row.get("transaction_hash"),
                token_mint: row.get("token_mint"),
                transaction_type: row.get("transaction_type"),
                amount_sol: row.get("amount_sol"),
                amount_token: row.get("amount_token"),
                sol_usd_price: row.get("sol_usd_price"),
                created_at: row.get("created_at"),
            })
            .collect())
    }

    /// Per-token net SOL invested (buy SOL − sell SOL) from `user_metrics` for the given wallets.
    ///
    /// `user_metrics.total_sol_spent` is stored in UI SOL units, so this method returns SOL
    /// directly without additional scaling.
    ///
    /// Used for per-position unrealized PnL: `(ui_balance * price_sol) - net_sol_invested`.
    pub async fn get_net_sol_invested_by_mint_for_wallets(
        &self,
        wallet_addresses: &[String],
    ) -> Result<HashMap<String, Decimal>> {
        if wallet_addresses.is_empty() {
            return Ok(HashMap::new());
        }

        let lowered: Vec<String> = wallet_addresses.iter().map(|a| a.to_lowercase()).collect();

        let rows = sqlx::query(
            r#"
            SELECT
                token_mint,
                COALESCE(
                    SUM(CASE WHEN transaction_type = 'buy' THEN total_sol_spent ELSE 0 END),
                    0
                ) - COALESCE(
                    SUM(CASE WHEN transaction_type = 'sell' THEN total_sol_spent ELSE 0 END),
                    0
                ) AS net_sol_invested
            FROM user_metrics
            WHERE LOWER(user_address) = ANY($1)
            GROUP BY token_mint
            "#,
        )
        .bind(&lowered)
        .fetch_all(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to get net SOL invested per mint: {:?}", e);
            e
        })?;

        let mut out = HashMap::with_capacity(rows.len());
        for row in rows {
            let token_mint: String = row.get("token_mint");
            let net_sol: Decimal = row.get::<Decimal, _>("net_sol_invested");
            out.insert(token_mint, net_sol);
        }

        Ok(out)
    }

    /// Get overall trade statistics from indexed_trades
    /// Returns: total volume, unique traders, launched tokens (tokens with trades), and total launched tokens
    /// timeframe: "24h" for last 24 hours, "all" for all-time
    pub async fn get_trade_statistics(
        &self,
        sol_usd_price: f64,
        timeframe: &str,
    ) -> Result<TradeStatistics> {
        let sol_usd_price_decimal = Decimal::from_f64(sol_usd_price).unwrap_or(Decimal::ZERO);

        // Get unique traders count using SQL aggregation for better performance
        let stats_row = if timeframe == "24h" {
            sqlx::query(
                r#"
                SELECT 
                    COUNT(DISTINCT user_address) as unique_traders
                FROM indexed_trades
                WHERE created_at >= NOW() - INTERVAL '24 hours'
                "#,
            )
            .fetch_one(self.db_manager.read_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to get unique traders count: {:?}", e);
                e
            })?
        } else {
            sqlx::query(
                r#"
                SELECT 
                    COUNT(DISTINCT user_address) as unique_traders
                FROM indexed_trades
                "#,
            )
            .fetch_one(self.db_manager.read_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to get unique traders count: {:?}", e);
                e
            })?
        };

        let unique_traders: i64 = stats_row.get("unique_traders");

        // Get all trades to calculate total volume (need to process each trade for accurate volume calculation)
        let trades_rows = if timeframe == "24h" {
            sqlx::query(
                r#"
                SELECT 
                    transaction_type,
                    current_price_in_sol,
                    amount_sol,
                    amount_token
                FROM indexed_trades
                WHERE created_at >= NOW() - INTERVAL '24 hours'
                "#,
            )
            .fetch_all(self.db_manager.read_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to get trades rows: {:?}", e);
                e
            })?
        } else {
            sqlx::query(
                r#"
                SELECT 
                    transaction_type,
                    current_price_in_sol,
                    amount_sol,
                    amount_token
                FROM indexed_trades
                "#,
            )
            .fetch_all(self.db_manager.read_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to get trades rows: {:?}", e);
                e
            })?
        };

        // Calculate total volume. indexed_trades amounts are already in UI units (SOL / tokens),
        // so we don't divide by decimals here.
        let mut total_volume_usd = Decimal::ZERO;

        for row in &trades_rows {
            let transaction_type: String = row.get("transaction_type");
            let current_price_sol: Decimal = row.get::<Decimal, _>("current_price_in_sol");
            let amount_sol: Decimal = row.get::<Decimal, _>("amount_sol");
            let amount_token: Decimal = row.get::<Decimal, _>("amount_token");

            // Calculate trade value in SOL
            let trade_value_in_sol = if transaction_type == "buy" {
                amount_sol.abs()
            } else {
                amount_token.abs() * current_price_sol
            };

            // Convert to USD and add to total
            let trade_value_in_usd = trade_value_in_sol * sol_usd_price_decimal;
            total_volume_usd += trade_value_in_usd;
        }

        // Get total launched tokens from indexed_tokens table based on timeframe
        let total_launched_tokens_row = if timeframe == "24h" {
            sqlx::query(
                r#"
                SELECT COUNT(*) as total_count
                FROM indexed_tokens
                WHERE created_at >= NOW() - INTERVAL '24 hours'
                "#,
            )
            .fetch_one(self.db_manager.read_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to get total launched tokens: {:?}", e);
                e
            })?
        } else {
            sqlx::query(
                r#"
                SELECT COUNT(*) as total_count
                FROM indexed_tokens
                "#,
            )
            .fetch_one(self.db_manager.read_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to get total launched tokens: {:?}", e);
                e
            })?
        };

        let total_launched_tokens: i64 = total_launched_tokens_row.get("total_count");

        Ok(TradeStatistics {
            total_volume_usd,
            unique_traders,
            total_launched_tokens,
        })
    }

    /// Get sales statistics for a single token over a custom time window.
    ///
    /// Returns:
    /// - unique_buyers: distinct addresses that bought the token
    /// - volume_sol: total traded volume in SOL (buys + sells, using the same formula as trending)
    /// - volume_usd: total traded volume in USD using per-trade SOL/USD price
    /// - trades_count: total number of trades in the window
    pub async fn get_token_sales_for_period(
        &self,
        token_mint: &str,
        start_ts: DateTime<Utc>,
        end_ts: DateTime<Utc>,
    ) -> Result<TokenSalesStats> {
        // Use SQL aggregation for efficiency. Volume is computed in SOL units:
        // - buys: amount_sol in lamports -> SOL
        // - sells: amount_token in base units -> tokens * price_in_sol
        let row = sqlx::query(
            r#"
            WITH trade_values AS (
                SELECT
                    user_address,
                    transaction_type,
                    CASE
                        WHEN transaction_type = 'buy'
                        THEN ABS(amount_sol::numeric)
                        ELSE (ABS(amount_token::numeric)) * current_price_in_sol::numeric
                    END as trade_value_sol
                FROM indexed_trades
                WHERE token_mint = $1
                  AND created_at >= $2
                  AND created_at <= $3
            )
            SELECT
                COUNT(DISTINCT CASE WHEN transaction_type = 'buy' THEN user_address END) as unique_buyers,
                COALESCE(SUM(trade_value_sol), 0) as volume_sol,
                COUNT(*) as trades_count
            FROM trade_values
            "#,
        )
        .bind(token_mint)
        .bind(start_ts)
        .bind(end_ts)
        .fetch_one(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!(
                "Failed to get token sales for period for token {}: {:?}",
                token_mint,
                e
            );
            e
        })?;

        Ok(TokenSalesStats {
            unique_buyers: row.get::<i64, _>("unique_buyers"),
            volume_sol: row.get::<Decimal, _>("volume_sol"),
            trades_count: row.get::<i64, _>("trades_count"),
        })
    }

    /// Upsert OHLC candle data
    /// On conflict, updates high/low/close/volume/vwap using the provided logic
    #[allow(clippy::too_many_arguments)]
    pub async fn upsert_ohlc(
        &self,
        pair: &str,
        interval_ms: i64,
        bucket_ts: i64,
        open: Decimal,
        high: Decimal,
        low: Decimal,
        close: Decimal,
        volume: Decimal,
        vwap: Decimal,
    ) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO ohlc_candles (pair, interval_ms, bucket_ts, open, high, low, close, volume, vwap)
            VALUES ($1, $2, $3, $4::numeric, $5::numeric, $6::numeric, $7::numeric, $8::numeric, $9::numeric)
            ON CONFLICT (pair, interval_ms, bucket_ts)
            DO UPDATE SET
                high = GREATEST(ohlc_candles.high, EXCLUDED.high),
                low = LEAST(ohlc_candles.low, EXCLUDED.low),
                close = EXCLUDED.close,
                volume = ohlc_candles.volume + EXCLUDED.volume,
                vwap = CASE 
                    WHEN (ohlc_candles.volume + EXCLUDED.volume) = 0 
                    THEN EXCLUDED.vwap
                    ELSE ((ohlc_candles.vwap * ohlc_candles.volume) + (EXCLUDED.vwap * EXCLUDED.volume))
                         / (ohlc_candles.volume + EXCLUDED.volume)
                END,
                updated_at = NOW()
            "#,
        )
        .bind(pair)
        .bind(interval_ms)
        .bind(bucket_ts)
        .bind(open.to_string())
        .bind(high.to_string())
        .bind(low.to_string())
        .bind(close.to_string())
        .bind(volume.to_string())
        .bind(vwap.to_string())
        .execute(self.db_manager.write_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to upsert OHLC candle: {:?}", e);
            e
        })?;

        Ok(())
    }

    /// Batch upsert multiple OHLC candles in a single query
    ///
    /// This is more efficient than calling upsert_ohlc for each candle,
    /// as it uses a single INSERT statement with multiple VALUES.
    /// Used by the batched OHLC transformer for 250ms flush batches.
    pub async fn batch_upsert_ohlc_candles(&self, candles: &[OhlcCandle]) -> Result<u64> {
        if candles.is_empty() {
            return Ok(0);
        }

        // Build the multi-value INSERT with ON CONFLICT
        // For small batches, we build the query dynamically
        // For very large batches (>100), we'd want to chunk, but 250ms batches are typically small

        let mut query = String::from(
            r#"
            INSERT INTO ohlc_candles (pair, interval_ms, bucket_ts, open, high, low, close, volume, vwap)
            VALUES
            "#,
        );

        let mut params: Vec<String> = Vec::new();
        for (i, candle) in candles.iter().enumerate() {
            let offset = i * 9;
            if i > 0 {
                query.push_str(",\n");
            }
            query.push_str(&format!(
                "(${}, ${}, ${}, ${}::numeric, ${}::numeric, ${}::numeric, ${}::numeric, ${}::numeric, ${}::numeric)",
                offset + 1,
                offset + 2,
                offset + 3,
                offset + 4,
                offset + 5,
                offset + 6,
                offset + 7,
                offset + 8,
                offset + 9,
            ));
            params.push(candle.pair.clone());
            params.push(candle.interval_ms.to_string());
            params.push(candle.bucket_ts.to_string());
            params.push(candle.open.to_string());
            params.push(candle.high.to_string());
            params.push(candle.low.to_string());
            params.push(candle.close.to_string());
            params.push(candle.volume.to_string());
            params.push(candle.vwap.to_string());
        }

        query.push_str(
            r#"
            ON CONFLICT (pair, interval_ms, bucket_ts)
            DO UPDATE SET
                high = GREATEST(ohlc_candles.high, EXCLUDED.high),
                low = LEAST(ohlc_candles.low, EXCLUDED.low),
                close = EXCLUDED.close,
                volume = ohlc_candles.volume + EXCLUDED.volume,
                vwap = CASE
                    WHEN (ohlc_candles.volume + EXCLUDED.volume) = 0
                    THEN EXCLUDED.vwap
                    ELSE ((ohlc_candles.vwap * ohlc_candles.volume) + (EXCLUDED.vwap * EXCLUDED.volume))
                         / (ohlc_candles.volume + EXCLUDED.volume)
                END,
                updated_at = NOW()
            "#,
        );

        // Build and execute the query with all parameters
        let mut sqlx_query = sqlx::query(&query);
        for param in &params {
            sqlx_query = sqlx_query.bind(param);
        }

        let result = sqlx_query
            .execute(self.db_manager.write_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to batch upsert OHLC candles: {:?}", e);
                e
            })?;

        Ok(result.rows_affected())
    }

    /// Get OHLC candles for a specific pair and interval
    pub async fn get_ohlc_candles(
        &self,
        pair: &str,
        interval_ms: i64,
        limit: Option<i64>,
        start_ts: Option<i64>,
        end_ts: Option<i64>,
    ) -> Result<Vec<OhlcCandle>> {
        let limit = limit.unwrap_or(100);

        let query = if let (Some(start), Some(end)) = (start_ts, end_ts) {
            sqlx::query_as::<_, OhlcCandleRow>(
                r#"
                SELECT pair, interval_ms, bucket_ts, open, high, low, close, volume, vwap, created_at, updated_at
                FROM ohlc_candles
                WHERE pair = $1 AND interval_ms = $2 AND bucket_ts >= $3 AND bucket_ts <= $4
                ORDER BY bucket_ts DESC
                LIMIT $5
                "#,
            )
            .bind(pair)
            .bind(interval_ms)
            .bind(start)
            .bind(end)
            .bind(limit)
        } else if let Some(start) = start_ts {
            sqlx::query_as::<_, OhlcCandleRow>(
                r#"
                SELECT pair, interval_ms, bucket_ts, open, high, low, close, volume, vwap, created_at, updated_at
                FROM ohlc_candles
                WHERE pair = $1 AND interval_ms = $2 AND bucket_ts >= $3
                ORDER BY bucket_ts DESC
                LIMIT $4
                "#,
            )
            .bind(pair)
            .bind(interval_ms)
            .bind(start)
            .bind(limit)
        } else {
            sqlx::query_as::<_, OhlcCandleRow>(
                r#"
                SELECT pair, interval_ms, bucket_ts, open, high, low, close, volume, vwap, created_at, updated_at
                FROM ohlc_candles
                WHERE pair = $1 AND interval_ms = $2
                ORDER BY bucket_ts DESC
                LIMIT $3
                "#,
            )
            .bind(pair)
            .bind(interval_ms)
            .bind(limit)
        };

        let rows = query
            .fetch_all(self.db_manager.read_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to get OHLC candles: {:?}", e);
                e
            })?;

        Ok(rows.into_iter().map(|r| r.into()).collect())
    }

    /// Get the latest OHLC candle for a specific pair and interval
    pub async fn get_latest_ohlc_candle(
        &self,
        pair: &str,
        interval_ms: i64,
    ) -> Result<Option<OhlcCandle>> {
        let row = sqlx::query_as::<_, OhlcCandleRow>(
            r#"
            SELECT pair, interval_ms, bucket_ts, open, high, low, close, volume, vwap, created_at, updated_at
            FROM ohlc_candles
            WHERE pair = $1 AND interval_ms = $2
            ORDER BY bucket_ts DESC
            LIMIT 1
            "#,
        )
        .bind(pair)
        .bind(interval_ms)
        .fetch_optional(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to get latest OHLC candle: {:?}", e);
            e
        })?;

        Ok(row.map(|r| r.into()))
    }

    /// Get token metrics for multiple tokens in a single batch query.
    /// Returns a HashMap keyed by token_mint for efficient lookup.
    /// This eliminates the N+1 query problem when processing multiple tokens.
    pub async fn get_batch_token_metrics(
        &self,
        token_mints: &[String],
        sol_usd_price: f64,
    ) -> Result<HashMap<String, TokenMetrics>> {
        if token_mints.is_empty() {
            return Ok(HashMap::new());
        }

        let sol_usd = Decimal::from_f64(sol_usd_price).unwrap_or(Decimal::ZERO);

        // Query 1: Get aggregated volumes and current prices for all tokens in one query
        let metrics_rows = sqlx::query(
            r#"
            WITH trade_values AS (
                SELECT
                    token_mint,
                    created_at,
                    CASE
                        WHEN transaction_type = 'buy'
                        THEN ABS(amount_sol::numeric)
                        ELSE ABS(amount_token::numeric) * current_price_in_sol::numeric
                    END as trade_value_sol
                FROM indexed_trades
                WHERE token_mint = ANY($1)
                  AND created_at >= NOW() - INTERVAL '24 hours'
            ),
            latest_prices AS (
                SELECT DISTINCT ON (token_mint)
                    token_mint,
                    current_price_in_sol
                FROM indexed_trades
                WHERE token_mint = ANY($1)
                ORDER BY token_mint, created_at DESC
            )
            SELECT
                lp.token_mint,
                lp.current_price_in_sol as current_price,
                COALESCE(SUM(tv.trade_value_sol) FILTER (WHERE tv.created_at >= NOW() - INTERVAL '5 minutes'), 0) as vol_5m,
                COALESCE(SUM(tv.trade_value_sol) FILTER (WHERE tv.created_at >= NOW() - INTERVAL '1 hour'), 0) as vol_1h,
                COALESCE(SUM(tv.trade_value_sol) FILTER (WHERE tv.created_at >= NOW() - INTERVAL '6 hours'), 0) as vol_6h,
                COALESCE(SUM(tv.trade_value_sol), 0) as vol_24h
            FROM latest_prices lp
            LEFT JOIN trade_values tv ON lp.token_mint = tv.token_mint
            GROUP BY lp.token_mint, lp.current_price_in_sol
            "#,
        )
        .bind(token_mints)
        .fetch_all(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to get batch token metrics aggregates: {:?}", e);
            e
        })?;

        // Query 2: Get historical prices for all tokens in one query
        let prices_rows = sqlx::query(
            r#"
            WITH price_windows AS (
                SELECT
                    token_mint,
                    (SELECT current_price_in_sol FROM indexed_trades it2
                     WHERE it2.token_mint = t.token_mint AND it2.created_at <= NOW() - INTERVAL '5 minutes'
                     ORDER BY it2.created_at DESC LIMIT 1) as price_5m,
                    (SELECT current_price_in_sol FROM indexed_trades it2
                     WHERE it2.token_mint = t.token_mint AND it2.created_at <= NOW() - INTERVAL '1 hour'
                     ORDER BY it2.created_at DESC LIMIT 1) as price_1h,
                    (SELECT current_price_in_sol FROM indexed_trades it2
                     WHERE it2.token_mint = t.token_mint AND it2.created_at <= NOW() - INTERVAL '6 hours'
                     ORDER BY it2.created_at DESC LIMIT 1) as price_6h,
                    (SELECT current_price_in_sol FROM indexed_trades it2
                     WHERE it2.token_mint = t.token_mint AND it2.created_at <= NOW() - INTERVAL '24 hours'
                     ORDER BY it2.created_at DESC LIMIT 1) as price_24h,
                    (SELECT current_price_in_sol FROM indexed_trades it2
                     WHERE it2.token_mint = t.token_mint
                     ORDER BY it2.created_at ASC LIMIT 1) as earliest_price
                FROM (SELECT DISTINCT token_mint FROM indexed_trades WHERE token_mint = ANY($1)) t
            )
            SELECT * FROM price_windows
            "#,
        )
        .bind(token_mints)
        .fetch_all(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to get batch historical prices: {:?}", e);
            e
        })?;

        // Build price lookup map
        let mut price_map: HashMap<
            String,
            (
                Option<Decimal>,
                Option<Decimal>,
                Option<Decimal>,
                Option<Decimal>,
                Option<Decimal>,
            ),
        > = HashMap::new();
        for row in &prices_rows {
            let mint: String = row.get("token_mint");
            let price_5m: Option<Decimal> = row.get("price_5m");
            let price_1h: Option<Decimal> = row.get("price_1h");
            let price_6h: Option<Decimal> = row.get("price_6h");
            let price_24h: Option<Decimal> = row.get("price_24h");
            let earliest_price: Option<Decimal> = row.get("earliest_price");
            price_map.insert(
                mint,
                (price_5m, price_1h, price_6h, price_24h, earliest_price),
            );
        }

        // Build result map
        let mut result = HashMap::new();
        for row in metrics_rows {
            let mint: String = row.get("token_mint");
            let current_price_sol: Decimal = row
                .get::<Option<Decimal>, _>("current_price")
                .unwrap_or(Decimal::ZERO);

            let vol_5m_sol: Decimal = row.get("vol_5m");
            let vol_1h_sol: Decimal = row.get("vol_1h");
            let vol_6h_sol: Decimal = row.get("vol_6h");
            let vol_24h_sol: Decimal = row.get("vol_24h");

            let current_price_usd = current_price_sol * sol_usd;
            let (price_5m, price_1h, price_6h, price_24h, earliest_price) = price_map
                .get(&mint)
                .cloned()
                .unwrap_or((None, None, None, None, None));
            let price_5m =
                resolve_historical_reference_price(price_5m, earliest_price, current_price_sol);
            let price_1h =
                resolve_historical_reference_price(price_1h, earliest_price, current_price_sol);
            let price_6h =
                resolve_historical_reference_price(price_6h, earliest_price, current_price_sol);
            let price_24h =
                resolve_historical_reference_price(price_24h, earliest_price, current_price_sol);

            let price_5m_usd = price_5m * sol_usd;
            let price_1h_usd = price_1h * sol_usd;
            let price_6h_usd = price_6h * sol_usd;
            let price_24h_usd = price_24h * sol_usd;

            result.insert(
                mint,
                TokenMetrics {
                    current_price_in_sol: current_price_sol,
                    current_price_in_usd: current_price_usd,
                    volume_5m: vol_5m_sol * sol_usd,
                    volume_1h: vol_1h_sol * sol_usd,
                    volume_6h: vol_6h_sol * sol_usd,
                    volume_24h: vol_24h_sol * sol_usd,
                    pnl_5m: calculate_percent_change(current_price_usd, price_5m_usd),
                    pnl_1h: calculate_percent_change(current_price_usd, price_1h_usd),
                    pnl_6h: calculate_percent_change(current_price_usd, price_6h_usd),
                    pnl_24h: calculate_percent_change(current_price_usd, price_24h_usd),
                    trades: Value::Array(vec![]), // Empty trades for batch query (not needed for search)
                },
            );
        }

        Ok(result)
    }

    /// Get OHLC candles for multiple tokens in a single batch query.
    /// Returns a HashMap keyed by pair (token_mint) for efficient lookup.
    /// This eliminates the N+1 query problem when fetching chart data for multiple tokens.
    pub async fn get_batch_ohlc_candles(
        &self,
        pairs: &[String],
        interval_ms: i64,
        limit: Option<i64>,
    ) -> Result<HashMap<String, Vec<OhlcCandle>>> {
        if pairs.is_empty() {
            return Ok(HashMap::new());
        }

        let limit = limit.unwrap_or(20);

        // Use a lateral join to get the most recent N candles per pair
        let rows = sqlx::query_as::<_, OhlcCandleRow>(
            r#"
            SELECT o.pair, o.interval_ms, o.bucket_ts, o.open, o.high, o.low, o.close, o.volume, o.vwap, o.created_at, o.updated_at
            FROM unnest($1::text[]) AS p(pair)
            CROSS JOIN LATERAL (
                SELECT pair, interval_ms, bucket_ts, open, high, low, close, volume, vwap, created_at, updated_at
                FROM ohlc_candles oc
                WHERE oc.pair = p.pair AND oc.interval_ms = $2
                ORDER BY oc.bucket_ts DESC
                LIMIT $3
            ) o
            "#,
        )
        .bind(pairs)
        .bind(interval_ms)
        .bind(limit)
        .fetch_all(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to get batch OHLC candles: {:?}", e);
            e
        })?;

        // Group results by pair
        let mut result: HashMap<String, Vec<OhlcCandle>> = HashMap::new();
        for row in rows {
            let candle: OhlcCandle = row.into();
            result.entry(candle.pair.clone()).or_default().push(candle);
        }

        Ok(result)
    }

    /// Get token details specific metrics (holder count, ATH USD)
    /// Used only by /api/v1/token/{mint}/details endpoint
    ///
    /// - holder_count: Number of users with net-positive token balance
    /// - ath_usd: All-Time High price in USD (calculated from trades with sol_usd_price recorded)
    pub async fn get_token_details_metrics(&self, token_mint: &str) -> Result<TokenDetailsMetrics> {
        let row = sqlx::query(
            r#"
            WITH holders AS (
                SELECT COUNT(*) AS holder_count
                FROM (
                    SELECT user_address
                    FROM indexed_trades
                    WHERE token_mint = $1
                    GROUP BY user_address
                    HAVING SUM(CASE WHEN transaction_type = 'buy' THEN amount_token ELSE 0 END) -
                           SUM(CASE WHEN transaction_type = 'sell' THEN amount_token ELSE 0 END) > 0
                ) sub
            ),
            ath AS (
                SELECT MAX(current_price_in_sol * sol_usd_price) AS ath_usd
                FROM indexed_trades
                WHERE token_mint = $1 AND sol_usd_price IS NOT NULL
            )
            SELECT
                COALESCE(h.holder_count, 0) AS holder_count,
                a.ath_usd
            FROM holders h, ath a
            "#,
        )
        .bind(token_mint)
        .fetch_optional(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to get token details metrics: {:?}", e);
            e
        })?;

        Ok(match row {
            Some(r) => TokenDetailsMetrics {
                holder_count: r.get::<i64, _>("holder_count"),
                ath_usd: r.get::<Option<Decimal>, _>("ath_usd"),
            },
            None => TokenDetailsMetrics {
                holder_count: 0,
                ath_usd: None,
            },
        })
    }
}

/// Token details specific metrics (holder count, ATH USD)
/// Used only by /api/v1/token/{mint}/details endpoint
#[derive(Debug, Clone)]
pub struct TokenDetailsMetrics {
    /// Number of users with net-positive token balance
    pub holder_count: i64,
    /// All-Time High price in USD (from trades with sol_usd_price recorded)
    pub ath_usd: Option<Decimal>,
}

#[derive(Debug, Clone)]
pub struct OhlcCandle {
    pub pair: String,
    pub interval_ms: i64,
    pub bucket_ts: i64,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: Decimal,
    pub vwap: Decimal,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(sqlx::FromRow)]
struct OhlcCandleRow {
    pair: String,
    interval_ms: i64,
    bucket_ts: i64,
    open: Decimal,
    high: Decimal,
    low: Decimal,
    close: Decimal,
    volume: Decimal,
    vwap: Decimal,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

impl From<OhlcCandleRow> for OhlcCandle {
    fn from(row: OhlcCandleRow) -> Self {
        Self {
            pair: row.pair,
            interval_ms: row.interval_ms,
            bucket_ts: row.bucket_ts,
            open: row.open,
            high: row.high,
            low: row.low,
            close: row.close,
            volume: row.volume,
            vwap: row.vwap,
            created_at: row.created_at,
            updated_at: row.updated_at,
        }
    }
}

fn calculate_percent_change(current: Decimal, reference: Decimal) -> Decimal {
    if reference == Decimal::ZERO {
        Decimal::ZERO
    } else {
        ((current - reference) / reference) * Decimal::from(100)
    }
}

fn resolve_historical_reference_price(
    historical_price: Option<Decimal>,
    earliest_price: Option<Decimal>,
    current_price: Decimal,
) -> Decimal {
    historical_price
        .filter(|price| *price > Decimal::ZERO)
        .or_else(|| earliest_price.filter(|price| *price > Decimal::ZERO))
        .unwrap_or(current_price)
}

#[derive(Debug, Clone)]
pub struct UserMetrics {
    pub id: uuid::Uuid,
    pub user_address: String,
    pub token_mint: String,
    pub transaction_type: String,
    pub total_sol_spent: Decimal,
    pub total_token_spent: Decimal,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone)]
pub struct UserMetricsQueries {
    db_manager: DatabaseManager,
}

impl UserMetricsQueries {
    pub fn new(db_manager: DatabaseManager) -> Self {
        Self { db_manager }
    }

    /// Upsert user metrics for a buy/sell transaction.
    /// Uses ON CONFLICT to accumulate totals when user already has metrics for this token/type.
    /// This matches the transformer's behavior in batch_writer.rs.
    pub async fn update_user_metrics(
        &self,
        user_address: &str,
        token_mint: &str,
        transaction_type: &str, // "buy" or "sell"
        sol_amount: Decimal,
        token_amount: Decimal,
    ) -> Result<UserMetrics> {
        let row = sqlx::query(
            r#"
            INSERT INTO user_metrics (
                user_address, token_mint, transaction_type, total_sol_spent, total_token_spent
            )
            VALUES ($1, $2, $3, $4::numeric, $5::numeric)
            ON CONFLICT (user_address, token_mint, transaction_type)
            DO UPDATE SET
                total_sol_spent = user_metrics.total_sol_spent + EXCLUDED.total_sol_spent,
                total_token_spent = user_metrics.total_token_spent + EXCLUDED.total_token_spent
            RETURNING *
            "#,
        )
        .bind(user_address)
        .bind(token_mint)
        .bind(transaction_type)
        .bind(sol_amount.to_string())
        .bind(token_amount.to_string())
        .fetch_one(self.db_manager.write_pool())
        .await
        .inspect_err(|e| {
            tracing::error!(
                user_address = %user_address,
                token_mint = %token_mint,
                error = %e,
                "Failed to upsert user metrics"
            );
        })?;

        Ok(UserMetrics {
            id: row.get("id"),
            user_address: row.get("user_address"),
            token_mint: row.get("token_mint"),
            transaction_type: row.get("transaction_type"),
            total_sol_spent: row.get::<Decimal, _>("total_sol_spent"),
            total_token_spent: row.get::<Decimal, _>("total_token_spent"),
            created_at: row.get("created_at"),
        })
    }

    /// Get user metrics for a specific user and token
    pub async fn get_user_metrics(
        &self,
        user_address: &str,
        token_mint: &str,
    ) -> Result<Option<UserMetrics>> {
        let row = sqlx::query(
            r#"
            SELECT * FROM user_metrics
            WHERE user_address = $1 AND token_mint = $2
            "#,
        )
        .bind(user_address)
        .bind(token_mint)
        .fetch_optional(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to get user metrics: {:?}", e);
            e
        })?;

        Ok(row.map(|r| UserMetrics {
            id: r.get("id"),
            user_address: r.get("user_address"),
            token_mint: r.get("token_mint"),
            transaction_type: r.get("transaction_type"),
            total_sol_spent: r.get::<Decimal, _>("total_sol_spent"),
            total_token_spent: r.get::<Decimal, _>("total_token_spent"),
            created_at: r.get("created_at"),
        }))
    }

    /// Get all user metrics for a specific user (across all tokens)
    pub async fn get_all_user_metrics(&self, user_address: &str) -> Result<Vec<UserMetrics>> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM user_metrics
            WHERE user_address = $1
            ORDER BY created_at DESC
            "#,
        )
        .bind(user_address)
        .fetch_all(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to get all user metrics: {:?}", e);
            e
        })?;

        Ok(rows
            .into_iter()
            .map(|r| UserMetrics {
                id: r.get("id"),
                user_address: r.get("user_address"),
                token_mint: r.get("token_mint"),
                transaction_type: r.get("transaction_type"),
                total_sol_spent: r.get::<Decimal, _>("total_sol_spent"),
                total_token_spent: r.get::<Decimal, _>("total_token_spent"),
                created_at: r.get("created_at"),
            })
            .collect())
    }

    /// Get top traders by PnL with cursor-based pagination.
    /// Returns (wallet_address, pnl_sol, user_id, username)
    pub async fn get_top_traders_by_pnl(
        &self,
        cursor: Option<(Decimal, String)>,
        limit: i64,
    ) -> Result<(Vec<(String, Decimal, Option<Uuid>, Option<String>)>, bool)> {
        // Aggregate user metrics to calculate PnL
        // For each user, we need to:
        // 1. Sum all SOL spent on buys
        // 2. Sum all SOL received from sells (negative in total_sol_spent for sells)
        // 3. Get current token holdings and calculate their value
        // 4. PnL = (current token value) - (net SOL spent)
        let fetch_limit = limit + 1;

        let rows = if let Some((cursor_pnl, cursor_user)) = cursor {
            sqlx::query(
                r#"
                WITH user_aggregates AS (
                    SELECT 
                        user_address,
                        SUM(CASE WHEN transaction_type = 'buy' THEN total_sol_spent ELSE 0 END) as total_buy_sol,
                        SUM(CASE WHEN transaction_type = 'sell' THEN total_sol_spent ELSE 0 END) as total_sell_sol
                    FROM user_metrics
                    GROUP BY user_address
                ),
                current_prices AS (
                    SELECT DISTINCT ON (token_mint)
                        token_mint,
                        current_price_in_sol
                    FROM indexed_trades
                    ORDER BY token_mint, created_at DESC
                ),
                user_token_holdings AS (
                    SELECT 
                        um.user_address,
                        um.token_mint,
                        SUM(CASE WHEN um.transaction_type = 'buy' THEN um.total_token_spent ELSE -um.total_token_spent END) as net_tokens
                    FROM user_metrics um
                    GROUP BY um.user_address, um.token_mint
                ),
                user_pnl AS (
                    SELECT 
                        ua.user_address,
                        COALESCE(ua.total_buy_sol, 0) - COALESCE(ua.total_sell_sol, 0) as net_sol_invested,
                        COALESCE(SUM(
                            CASE 
                                WHEN uth.net_tokens > 0 THEN uth.net_tokens * cp.current_price_in_sol 
                                ELSE 0 
                            END
                        ), 0) as current_token_value
                    FROM user_aggregates ua
                    LEFT JOIN user_token_holdings uth ON ua.user_address = uth.user_address
                    LEFT JOIN current_prices cp ON uth.token_mint = cp.token_mint
                    GROUP BY ua.user_address, ua.total_buy_sol, ua.total_sell_sol
                )
                SELECT 
                    user_pnl.user_address,
                    (current_token_value - net_sol_invested) as pnl_sol,
                    u.id as user_id,
                    u.username
                FROM user_pnl
                LEFT JOIN users u ON LOWER(u.wallet_address) = LOWER(user_pnl.user_address) AND u.deleted_at IS NULL
                WHERE (current_token_value - net_sol_invested) != 0
                  AND (
                        (current_token_value - net_sol_invested) < $1
                        OR (
                            (current_token_value - net_sol_invested) = $1
                            AND user_pnl.user_address > $2
                        )
                  )
                ORDER BY pnl_sol DESC, user_pnl.user_address ASC
                LIMIT $3
                "#,
            )
            .bind(cursor_pnl)
            .bind(cursor_user)
            .bind(fetch_limit)
            .fetch_all(self.db_manager.read_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to get top traders by PnL: {:?}", e);
                e
            })?
        } else {
            sqlx::query(
                r#"
                WITH user_aggregates AS (
                    SELECT 
                        user_address,
                        SUM(CASE WHEN transaction_type = 'buy' THEN total_sol_spent ELSE 0 END) as total_buy_sol,
                        SUM(CASE WHEN transaction_type = 'sell' THEN total_sol_spent ELSE 0 END) as total_sell_sol
                    FROM user_metrics
                    GROUP BY user_address
                ),
                current_prices AS (
                    SELECT DISTINCT ON (token_mint)
                        token_mint,
                        current_price_in_sol
                    FROM indexed_trades
                    ORDER BY token_mint, created_at DESC
                ),
                user_token_holdings AS (
                    SELECT 
                        um.user_address,
                        um.token_mint,
                        SUM(CASE WHEN um.transaction_type = 'buy' THEN um.total_token_spent ELSE -um.total_token_spent END) as net_tokens
                    FROM user_metrics um
                    GROUP BY um.user_address, um.token_mint
                ),
                user_pnl AS (
                    SELECT 
                        ua.user_address,
                        COALESCE(ua.total_buy_sol, 0) - COALESCE(ua.total_sell_sol, 0) as net_sol_invested,
                        COALESCE(SUM(
                            CASE 
                                WHEN uth.net_tokens > 0 THEN uth.net_tokens * cp.current_price_in_sol 
                                ELSE 0 
                            END
                        ), 0) as current_token_value
                    FROM user_aggregates ua
                    LEFT JOIN user_token_holdings uth ON ua.user_address = uth.user_address
                    LEFT JOIN current_prices cp ON uth.token_mint = cp.token_mint
                    GROUP BY ua.user_address, ua.total_buy_sol, ua.total_sell_sol
                )
                SELECT 
                    user_pnl.user_address,
                    (current_token_value - net_sol_invested) as pnl_sol,
                    u.id as user_id,
                    u.username
                FROM user_pnl
                LEFT JOIN users u ON LOWER(u.wallet_address) = LOWER(user_pnl.user_address) AND u.deleted_at IS NULL
                WHERE (current_token_value - net_sol_invested) != 0
                ORDER BY pnl_sol DESC, user_pnl.user_address ASC
                LIMIT $1
                "#,
            )
            .bind(fetch_limit)
            .fetch_all(self.db_manager.read_pool())
            .await
            .map_err(|e| {
                tracing::error!("Failed to get top traders by PnL: {:?}", e);
                e
            })?
        };

        let has_more = rows.len() > limit as usize;
        let traders = rows
            .into_iter()
            .take(limit as usize)
            .map(|r| {
                let user_address: String = r.get("user_address");
                let pnl_sol: Decimal = r.get::<Decimal, _>("pnl_sol");
                let user_id: Option<Uuid> = r.try_get("user_id").ok();
                let username: Option<String> = r.try_get("username").ok();
                (user_address, pnl_sol, user_id, username)
            })
            .collect();

        Ok((traders, has_more))
    }

    /// Get aggregated PnL data for a specific wallet and token.
    /// Returns buy/sell totals from user_metrics plus current token price from indexed_trades.
    pub async fn get_wallet_token_pnl(
        &self,
        user_address: &str,
        token_mint: &str,
    ) -> Result<Option<WalletTokenPnl>> {
        let row = sqlx::query(
            r#"
            WITH user_aggregates AS (
                SELECT
                    user_address,
                    token_mint,
                    COALESCE(SUM(CASE WHEN transaction_type = 'buy' THEN total_sol_spent ELSE 0 END), 0) as total_buy_sol,
                    COALESCE(SUM(CASE WHEN transaction_type = 'sell' THEN total_sol_spent ELSE 0 END), 0) as total_sell_sol,
                    COALESCE(SUM(CASE WHEN transaction_type = 'buy' THEN total_token_spent ELSE 0 END), 0) as total_tokens_bought,
                    COALESCE(SUM(CASE WHEN transaction_type = 'sell' THEN total_token_spent ELSE 0 END), 0) as total_tokens_sold
                FROM user_metrics
                WHERE LOWER(user_address) = LOWER($1) AND token_mint = $2
                GROUP BY user_address, token_mint
            ),
            current_price AS (
                SELECT current_price_in_sol
                FROM indexed_trades
                WHERE token_mint = $2
                ORDER BY created_at DESC
                LIMIT 1
            )
            SELECT
                ua.user_address,
                ua.token_mint,
                ua.total_buy_sol,
                ua.total_sell_sol,
                ua.total_tokens_bought,
                ua.total_tokens_sold,
                (ua.total_tokens_bought - ua.total_tokens_sold) as net_token_balance,
                COALESCE(cp.current_price_in_sol, 0) as current_price_sol
            FROM user_aggregates ua
            LEFT JOIN current_price cp ON TRUE
            "#,
        )
        .bind(user_address)
        .bind(token_mint)
        .fetch_optional(self.db_manager.read_pool())
        .await
        .inspect_err(|e| {
            tracing::error!(
                user_address = %user_address,
                token_mint = %token_mint,
                error = %e,
                "Failed to get wallet token PnL"
            );
        })?;

        Ok(row.map(|r| WalletTokenPnl {
            user_address: r.get("user_address"),
            token_mint: r.get("token_mint"),
            total_buy_sol: r.get::<Decimal, _>("total_buy_sol"),
            total_sell_sol: r.get::<Decimal, _>("total_sell_sol"),
            total_tokens_bought: r.get::<Decimal, _>("total_tokens_bought"),
            total_tokens_sold: r.get::<Decimal, _>("total_tokens_sold"),
            net_token_balance: r.get::<Decimal, _>("net_token_balance"),
            current_price_sol: r.get::<Decimal, _>("current_price_sol"),
        }))
    }

    /// Fetch ordered indexed trades for a wallet across the provided token mints.
    ///
    /// Amounts in `indexed_trades` are stored in UI units (SOL / token units), so callers can
    /// use them directly for weighted-average cost accounting.
    pub async fn get_wallet_position_trades(
        &self,
        user_address: &str,
        token_mints: &[String],
    ) -> Result<Vec<WalletPositionTrade>> {
        if token_mints.is_empty() {
            return Ok(Vec::new());
        }

        let rows = sqlx::query(
            r#"
            SELECT
                id,
                transaction_hash,
                token_mint,
                transaction_type,
                amount_sol,
                amount_token,
                sol_usd_price,
                created_at
            FROM indexed_trades
            WHERE LOWER(user_address) = LOWER($1)
              AND token_mint = ANY($2)
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(user_address)
        .bind(token_mints)
        .fetch_all(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!(
                user_address = %user_address,
                error = %e,
                "Failed to get wallet position trades"
            );
            e
        })?;

        Ok(rows
            .into_iter()
            .map(|row| WalletPositionTrade {
                id: row.get("id"),
                transaction_hash: row.get("transaction_hash"),
                token_mint: row.get("token_mint"),
                transaction_type: row.get("transaction_type"),
                amount_sol: row.get("amount_sol"),
                amount_token: row.get("amount_token"),
                sol_usd_price: row.get("sol_usd_price"),
                created_at: row.get("created_at"),
            })
            .collect())
    }

    /// Get all token holdings with PnL data for a wallet address.
    ///
    /// Aggregates user_metrics by token, joins with indexed_tokens for metadata
    /// and indexed_trades for current prices. Returns only tokens with positive balance.
    ///
    /// Note: Values in user_metrics are stored in UI units (SOL / token units).
    pub async fn get_wallet_all_holdings_with_pnl(
        &self,
        user_address: &str,
    ) -> Result<Vec<WalletTokenHolding>> {
        let rows = sqlx::query(
            r#"
            WITH user_aggregates AS (
                SELECT
                    token_mint,
                    COALESCE(SUM(CASE WHEN transaction_type = 'buy' THEN total_sol_spent ELSE 0 END), 0) as total_buy_sol,
                    COALESCE(SUM(CASE WHEN transaction_type = 'sell' THEN total_sol_spent ELSE 0 END), 0) as total_sell_sol,
                    COALESCE(SUM(CASE WHEN transaction_type = 'buy' THEN total_token_spent ELSE 0 END), 0) as total_tokens_bought,
                    COALESCE(SUM(CASE WHEN transaction_type = 'sell' THEN total_token_spent ELSE 0 END), 0) as total_tokens_sold
                FROM user_metrics
                WHERE LOWER(user_address) = LOWER($1)
                GROUP BY token_mint
                HAVING COALESCE(SUM(CASE WHEN transaction_type = 'buy' THEN total_token_spent ELSE 0 END), 0)
                     - COALESCE(SUM(CASE WHEN transaction_type = 'sell' THEN total_token_spent ELSE 0 END), 0) > 0
            ),
            current_prices AS (
                SELECT DISTINCT ON (token_mint)
                    token_mint,
                    current_price_in_sol
                FROM indexed_trades
                ORDER BY token_mint, created_at DESC
            )
            SELECT
                ua.token_mint,
                it.token_symbol,
                it.token_name,
                ua.total_buy_sol,
                ua.total_sell_sol,
                ua.total_tokens_bought,
                ua.total_tokens_sold,
                (ua.total_tokens_bought - ua.total_tokens_sold) as net_balance,
                COALESCE(cp.current_price_in_sol, 0) as current_price_sol
            FROM user_aggregates ua
            LEFT JOIN current_prices cp ON ua.token_mint = cp.token_mint
            LEFT JOIN indexed_tokens it ON ua.token_mint = it.token_mint
            ORDER BY (ua.total_tokens_bought - ua.total_tokens_sold) * COALESCE(cp.current_price_in_sol, 0) DESC
            "#,
        )
        .bind(user_address)
        .fetch_all(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!(
                user_address = %user_address,
                error = %e,
                "Failed to get wallet holdings with PnL"
            );
            e
        })?;

        Ok(rows
            .into_iter()
            .map(|r| WalletTokenHolding {
                token_mint: r.get("token_mint"),
                token_symbol: r.try_get("token_symbol").ok().flatten(),
                token_name: r.try_get("token_name").ok().flatten(),
                total_buy_sol: r.get::<Decimal, _>("total_buy_sol"),
                total_sell_sol: r.get::<Decimal, _>("total_sell_sol"),
                total_tokens_bought: r.get::<Decimal, _>("total_tokens_bought"),
                total_tokens_sold: r.get::<Decimal, _>("total_tokens_sold"),
                net_balance: r.get::<Decimal, _>("net_balance"),
                current_price_sol: r.get::<Decimal, _>("current_price_sol"),
            })
            .collect())
    }
}

/// Token holding with PnL data for a wallet
#[derive(Debug, Clone)]
pub struct WalletTokenHolding {
    pub token_mint: String,
    pub token_symbol: Option<String>,
    pub token_name: Option<String>,
    pub total_buy_sol: Decimal,
    pub total_sell_sol: Decimal,
    pub total_tokens_bought: Decimal,
    pub total_tokens_sold: Decimal,
    pub net_balance: Decimal,
    pub current_price_sol: Decimal,
}

/// Aggregated PnL data for a wallet/token pair from user_metrics
#[derive(Debug, Clone)]
pub struct WalletTokenPnl {
    pub user_address: String,
    pub token_mint: String,
    pub total_buy_sol: Decimal,
    pub total_sell_sol: Decimal,
    pub total_tokens_bought: Decimal,
    pub total_tokens_sold: Decimal,
    pub net_token_balance: Decimal,
    pub current_price_sol: Decimal,
}

#[derive(Debug, Clone)]
pub struct TokenMigration {
    pub id: Uuid,
    pub token_mint: String,
    pub virtual_pool: Option<String>,
    pub config: Option<String>,
    pub threshold_value: Decimal,
    pub migration_metadata_signature: Option<String>,
    pub migration_signature: Option<String>,
    pub status: String, // "pending", "processing", "completed", "failed"
    pub created_at: DateTime<Utc>,
}

#[derive(Clone)]
pub struct TokenMigrationsQueries {
    db_manager: DatabaseManager,
}

/// Data retention queries for cleanup jobs
#[derive(Clone)]
pub struct RetentionQueries {
    db_manager: DatabaseManager,
}

impl RetentionQueries {
    pub fn new(db_manager: DatabaseManager) -> Self {
        Self { db_manager }
    }

    /// Fetch trades older than retention period (for archival before deletion)
    /// Returns trades in batches with limit for memory efficiency
    pub async fn fetch_old_trades(
        &self,
        retention_days: i64,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<IndexedTrade>> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, token_mint, transaction_hash, transaction_type,
                current_price_in_sol, amount_sol, amount_token,
                user_address, virtual_pool, bonding_curve_progress,
                market_cap, quote_reserve, created_at
            FROM indexed_trades
            WHERE created_at < NOW() - $1::interval
            ORDER BY created_at ASC
            LIMIT $2 OFFSET $3
            "#,
        )
        .bind(format!("{retention_days} days"))
        .bind(limit)
        .bind(offset)
        .fetch_all(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to fetch old trades for archival: {:?}", e);
            e
        })?;

        let trades = rows
            .into_iter()
            .map(|row| IndexedTrade {
                id: row.get("id"),
                token_mint: row.get("token_mint"),
                transaction_hash: row.get("transaction_hash"),
                transaction_type: row.get("transaction_type"),
                current_price_in_sol: row.get("current_price_in_sol"),
                amount_sol: row.get("amount_sol"),
                amount_token: row.get("amount_token"),
                user_address: row.get("user_address"),
                virtual_pool: row.get("virtual_pool"),
                bonding_curve_progress: row.get("bonding_curve_progress"),
                market_cap: row.get("market_cap"),
                quote_reserve: row.get("quote_reserve"),
                created_at: row.get("created_at"),
            })
            .collect();

        Ok(trades)
    }

    /// Count trades older than retention period
    pub async fn count_old_trades(&self, retention_days: i64) -> Result<i64> {
        let row: (i64,) = sqlx::query_as(
            r#"
            SELECT COUNT(*) FROM indexed_trades
            WHERE created_at < NOW() - $1::interval
            "#,
        )
        .bind(format!("{retention_days} days"))
        .fetch_one(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to count old trades: {:?}", e);
            e
        })?;

        Ok(row.0)
    }

    /// Delete old trades from indexed_trades table
    /// Returns the number of rows deleted
    pub async fn cleanup_old_trades(&self, retention_days: i64) -> Result<u64> {
        let result = sqlx::query(
            r#"
            DELETE FROM indexed_trades
            WHERE created_at < NOW() - $1::interval
            "#,
        )
        .bind(format!("{retention_days} days"))
        .execute(self.db_manager.write_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to cleanup old trades: {:?}", e);
            e
        })?;

        Ok(result.rows_affected())
    }

    /// Delete old OHLC candles based on interval
    /// - 1s candles: retention_1s_days
    /// - 1m candles: retention_1m_days
    /// - Higher intervals (1h, 4h, 1d): kept forever
    ///   Returns the number of rows deleted
    pub async fn cleanup_old_ohlc_candles(
        &self,
        retention_1s_days: i64,
        retention_1m_days: i64,
        retention_5m_days: i64,
        retention_15m_days: i64,
    ) -> Result<u64> {
        let now_ms = Utc::now().timestamp_millis();
        let ms_per_day: i64 = 86_400_000;

        // Calculate cutoff timestamps for each interval
        let cutoff_1s = now_ms - (retention_1s_days * ms_per_day);
        let cutoff_1m = now_ms - (retention_1m_days * ms_per_day);
        let cutoff_5m = now_ms - (retention_5m_days * ms_per_day);
        let cutoff_15m = now_ms - (retention_15m_days * ms_per_day);

        // Delete old candles based on interval
        // 1s = 1000ms, 1m = 60000ms, 5m = 300000ms, 15m = 900000ms
        let result = sqlx::query(
            r#"
            DELETE FROM ohlc_candles
            WHERE
                (interval_ms = 1000 AND bucket_ts < $1)
                OR (interval_ms = 60000 AND bucket_ts < $2)
                OR (interval_ms = 300000 AND bucket_ts < $3)
                OR (interval_ms = 900000 AND bucket_ts < $4)
            "#,
        )
        .bind(cutoff_1s)
        .bind(cutoff_1m)
        .bind(cutoff_5m)
        .bind(cutoff_15m)
        .execute(self.db_manager.write_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to cleanup old OHLC candles: {:?}", e);
            e
        })?;

        Ok(result.rows_affected())
    }

    /// Delete old user metrics entries
    /// Returns the number of rows deleted
    pub async fn cleanup_old_user_metrics(&self, retention_days: i64) -> Result<u64> {
        let result = sqlx::query(
            r#"
            DELETE FROM user_metrics
            WHERE created_at < NOW() - $1::interval
            "#,
        )
        .bind(format!("{retention_days} days"))
        .execute(self.db_manager.write_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to cleanup old user metrics: {:?}", e);
            e
        })?;

        Ok(result.rows_affected())
    }

    /// Run all retention cleanup tasks and return summary
    pub async fn run_full_cleanup(
        &self,
        trades_retention_days: i64,
        ohlc_1s_retention_days: i64,
        ohlc_1m_retention_days: i64,
        ohlc_5m_retention_days: i64,
        ohlc_15m_retention_days: i64,
        user_metrics_retention_days: i64,
    ) -> Result<RetentionCleanupResult> {
        let trades_deleted = self.cleanup_old_trades(trades_retention_days).await?;
        let candles_deleted = self
            .cleanup_old_ohlc_candles(
                ohlc_1s_retention_days,
                ohlc_1m_retention_days,
                ohlc_5m_retention_days,
                ohlc_15m_retention_days,
            )
            .await?;
        let user_metrics_deleted = self
            .cleanup_old_user_metrics(user_metrics_retention_days)
            .await?;

        Ok(RetentionCleanupResult {
            trades_deleted,
            candles_deleted,
            user_metrics_deleted,
        })
    }
}

#[derive(Debug, Clone)]
pub struct RetentionCleanupResult {
    pub trades_deleted: u64,
    pub candles_deleted: u64,
    pub user_metrics_deleted: u64,
}

impl TokenMigrationsQueries {
    pub fn new(db_manager: DatabaseManager) -> Self {
        Self { db_manager }
    }

    /// Create a new migration record
    #[allow(clippy::too_many_arguments)]
    pub async fn create_migration(
        &self,
        token_mint: &str,
        threshold_value: Decimal,
        status: &str,
        migration_metadata_signature: &str,
        migration_signature: &str,
        virtual_pool: &str,
        config: &str,
    ) -> Result<TokenMigration> {
        let row = sqlx::query(
            r#"
            INSERT INTO token_migrations (
                token_mint, virtual_pool_address, threshold_value, status, migration_metadata_signature, migration_signature
            )
            VALUES ($1, $2, $3::numeric, 'pending', $4, $5)
            RETURNING *
            "#,
        )
        .bind(token_mint)
        .bind(virtual_pool)
        .bind(threshold_value.to_string())
        .bind(status)
        .bind(migration_metadata_signature)
        .bind(migration_signature)
        .fetch_one(self.db_manager.write_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to create migration: {:?}", e);
            e
        })?;

        Ok(TokenMigration {
            id: row.get("id"),
            token_mint: row.get("token_mint"),
            threshold_value: row.get::<Decimal, _>("threshold_value"),
            virtual_pool: row.get("virtual_pool_address"),
            config: Some(config.to_string()),
            status: row.get("status"),
            migration_metadata_signature: row.get("migration_metadata_signature"),
            migration_signature: row.get("migration_signature"),
            created_at: row.get("created_at"),
        })
    }

    /// Update migration status
    pub async fn update_migration_status(
        &self,
        migration_id: &Uuid,
        status: &str,
        migration_metadata_signature: Option<&str>,
        migration_signature: Option<&str>,
    ) -> Result<()> {
        sqlx::query(
            r#"
            UPDATE token_migrations
            SET status = $1,
                migration_metadata_signature = COALESCE($2, migration_metadata_signature),
                migration_signature = COALESCE($3, migration_signature)
            WHERE id = $4
            "#,
        )
        .bind(status)
        .bind(migration_metadata_signature)
        .bind(migration_signature)
        .bind(migration_id)
        .execute(self.db_manager.write_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to update migration status: {:?}", e);
            e
        })?;

        Ok(())
    }

    /// Check if a migration already exists for a token
    pub async fn migration_exists_for_token(&self, token_mint: &str) -> Result<bool> {
        let exists = sqlx::query(
            r#"
            SELECT 1 FROM token_migrations
            WHERE token_mint = $1 AND status IN ('pending', 'processing')
            LIMIT 1
            "#,
        )
        .bind(token_mint)
        .fetch_optional(self.db_manager.read_pool())
        .await
        .map_err(|e| {
            tracing::error!("Failed to check if migration exists for token: {:?}", e);
            e
        })?
        .is_some();

        Ok(exists)
    }

    /// Create or update migration via virtual pool address (upsert)
    /// This is called when processing migration metadata to set status to 'processing'
    /// Returns the migration record (either newly inserted or existing unchanged)
    pub async fn create_migration_via_virtual_pool(
        &self,
        threshold_value: Decimal,
        virtual_pool_address: &str,
        migration_metadata_signature: &str,
        created_at: DateTime<Utc>,
    ) -> Result<TokenMigration> {
        // Try to insert or update - returns None if row exists with identical values
        let maybe_row = sqlx::query(
            r#"
            INSERT INTO token_migrations (
                threshold_value, virtual_pool_address, migration_metadata_signature, status, created_at
            )
            VALUES ($1::numeric, $2, $3, 'processing', $4)
            ON CONFLICT (virtual_pool_address)
            DO UPDATE SET
                threshold_value = EXCLUDED.threshold_value,
                migration_metadata_signature = EXCLUDED.migration_metadata_signature,
                status = CASE
                    WHEN token_migrations.status = 'completed' THEN token_migrations.status
                    ELSE EXCLUDED.status
                END,
                created_at = EXCLUDED.created_at
            WHERE token_migrations.migration_metadata_signature IS DISTINCT FROM EXCLUDED.migration_metadata_signature
               OR token_migrations.threshold_value IS DISTINCT FROM EXCLUDED.threshold_value
               OR (token_migrations.status IS DISTINCT FROM EXCLUDED.status AND token_migrations.status != 'completed')
            RETURNING *
            "#,
        )
        .bind(threshold_value.to_string())
        .bind(virtual_pool_address)
        .bind(migration_metadata_signature)
        .bind(created_at)
        .fetch_optional(self.db_manager.write_pool())
        .await?;

        // If no row returned (nothing changed), fetch the existing row
        let row = match maybe_row {
            Some(r) => r,
            None => {
                sqlx::query("SELECT * FROM token_migrations WHERE virtual_pool_address = $1")
                    .bind(virtual_pool_address)
                    .fetch_one(self.db_manager.read_pool())
                    .await?
            }
        };

        Ok(TokenMigration {
            id: row.get("id"),
            token_mint: row
                .get::<Option<String>, _>("token_mint")
                .unwrap_or_default(),
            threshold_value: row
                .get::<Option<Decimal>, _>("threshold_value")
                .unwrap_or(Decimal::ZERO),
            virtual_pool: row.get("virtual_pool_address"),
            config: None,
            status: row.get("status"),
            migration_metadata_signature: row.get("migration_metadata_signature"),
            migration_signature: row.get("migration_signature"),
            created_at: row.get("created_at"),
        })
    }
    /// Create or update migration record with token mint and set status to 'completed' for a given virtual pool (upsert)
    /// Returns the migration record (either newly inserted, updated, or existing unchanged)
    pub async fn update_migration_via_virtual_pool(
        &self,
        virtual_pool_address: &str,
        token_mint: &str,
        migration_signature: &str,
    ) -> Result<TokenMigration> {
        // Try to insert or update - returns None if row exists with identical values
        let maybe_row = sqlx::query(
            r#"
            INSERT INTO token_migrations (
                virtual_pool_address, token_mint, migration_signature, status
            )
            VALUES ($1, $2, $3, 'completed')
            ON CONFLICT (virtual_pool_address)
            DO UPDATE SET
                token_mint = COALESCE(NULLIF(EXCLUDED.token_mint, ''), token_migrations.token_mint),
                migration_signature = COALESCE(NULLIF(EXCLUDED.migration_signature, ''), token_migrations.migration_signature),
                status = EXCLUDED.status
            WHERE (token_migrations.token_mint IS NULL AND EXCLUDED.token_mint != '')
               OR (token_migrations.token_mint IS NOT NULL AND token_migrations.token_mint IS DISTINCT FROM EXCLUDED.token_mint AND EXCLUDED.token_mint != '')
               OR (token_migrations.migration_signature IS NULL AND EXCLUDED.migration_signature != '')
               OR (token_migrations.migration_signature IS NOT NULL AND token_migrations.migration_signature IS DISTINCT FROM EXCLUDED.migration_signature AND EXCLUDED.migration_signature != '')
               OR token_migrations.status IS DISTINCT FROM EXCLUDED.status
            RETURNING *
            "#,
        )
        .bind(virtual_pool_address)
        .bind(token_mint)
        .bind(migration_signature)
        .fetch_optional(self.db_manager.write_pool())
        .await?;

        // If no row returned (nothing changed), fetch the existing row
        let row = match maybe_row {
            Some(r) => r,
            None => {
                sqlx::query("SELECT * FROM token_migrations WHERE virtual_pool_address = $1")
                    .bind(virtual_pool_address)
                    .fetch_one(self.db_manager.read_pool())
                    .await?
            }
        };

        Ok(TokenMigration {
            id: row.get("id"),
            token_mint: row
                .get::<Option<String>, _>("token_mint")
                .unwrap_or_default(),
            threshold_value: row
                .get::<Option<Decimal>, _>("threshold_value")
                .unwrap_or(Decimal::ZERO),
            virtual_pool: row.get("virtual_pool_address"),
            config: None,
            status: row.get("status"),
            migration_metadata_signature: row.get("migration_metadata_signature"),
            migration_signature: row.get("migration_signature"),
            created_at: row.get("created_at"),
        })
    }
}

// ==================== Profile API Support Methods ====================
// Additional TradeIndexingQueries methods for profile API

impl TradeIndexingQueries {
    /// Get token holders with net holdings (buys - sells) and pagination
    /// Returns holders ordered by net holdings DESC
    pub async fn get_token_holders(
        &self,
        token_mint: &str,
        cursor: Option<(Decimal, String)>, // (holdings, user_address) for keyset pagination
        limit: i64,
    ) -> Result<(Vec<TokenHolderRow>, bool)> {
        let limit = limit.clamp(1, 100);
        let fetch_limit = limit + 1;

        let rows = if let Some((cursor_holdings, cursor_address)) = cursor {
            sqlx::query(
                r#"
                WITH holder_stats AS (
                    SELECT
                        user_address,
                        SUM(CASE WHEN transaction_type = 'buy' THEN amount_token ELSE 0 END) -
                        SUM(CASE WHEN transaction_type = 'sell' THEN amount_token ELSE 0 END) as net_holdings,
                        MIN(CASE WHEN transaction_type = 'buy' THEN created_at END) as first_bought_at,
                        COUNT(CASE WHEN transaction_type = 'buy' THEN 1 END) as total_buys,
                        COUNT(CASE WHEN transaction_type = 'sell' THEN 1 END) as total_sells
                    FROM indexed_trades
                    WHERE token_mint = $1
                    GROUP BY user_address
                    HAVING SUM(CASE WHEN transaction_type = 'buy' THEN amount_token ELSE 0 END) -
                           SUM(CASE WHEN transaction_type = 'sell' THEN amount_token ELSE 0 END) > 0
                )
                SELECT user_address, net_holdings, first_bought_at, total_buys, total_sells
                FROM holder_stats
                WHERE (net_holdings, user_address) < ($2, $3)
                ORDER BY net_holdings DESC, user_address DESC
                LIMIT $4
                "#,
            )
            .bind(token_mint)
            .bind(cursor_holdings)
            .bind(&cursor_address)
            .bind(fetch_limit)
            .fetch_all(self.db_manager.read_pool())
            .await?
        } else {
            sqlx::query(
                r#"
                WITH holder_stats AS (
                    SELECT
                        user_address,
                        SUM(CASE WHEN transaction_type = 'buy' THEN amount_token ELSE 0 END) -
                        SUM(CASE WHEN transaction_type = 'sell' THEN amount_token ELSE 0 END) as net_holdings,
                        MIN(CASE WHEN transaction_type = 'buy' THEN created_at END) as first_bought_at,
                        COUNT(CASE WHEN transaction_type = 'buy' THEN 1 END) as total_buys,
                        COUNT(CASE WHEN transaction_type = 'sell' THEN 1 END) as total_sells
                    FROM indexed_trades
                    WHERE token_mint = $1
                    GROUP BY user_address
                    HAVING SUM(CASE WHEN transaction_type = 'buy' THEN amount_token ELSE 0 END) -
                           SUM(CASE WHEN transaction_type = 'sell' THEN amount_token ELSE 0 END) > 0
                )
                SELECT user_address, net_holdings, first_bought_at, total_buys, total_sells
                FROM holder_stats
                ORDER BY net_holdings DESC, user_address DESC
                LIMIT $2
                "#,
            )
            .bind(token_mint)
            .bind(fetch_limit)
            .fetch_all(self.db_manager.read_pool())
            .await?
        };

        let has_more = rows.len() as i64 > limit;
        let holders: Vec<TokenHolderRow> = rows
            .into_iter()
            .take(limit as usize)
            .map(|row| TokenHolderRow {
                user_address: row.get("user_address"),
                net_holdings: row.get("net_holdings"),
                first_bought_at: row.get("first_bought_at"),
                total_buys: row.get("total_buys"),
                total_sells: row.get("total_sells"),
            })
            .collect();

        Ok((holders, has_more))
    }

    /// Get total holder count for a token
    pub async fn get_token_holder_count(&self, token_mint: &str) -> Result<i64> {
        let count: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(DISTINCT user_address)
            FROM indexed_trades
            WHERE token_mint = $1
            AND transaction_type = 'buy'
            "#,
        )
        .bind(token_mint)
        .fetch_one(self.db_manager.read_pool())
        .await?;

        Ok(count)
    }

    /// Get recent trades for a token (for activities section)
    /// Returns trades ordered by created_at DESC with pagination
    pub async fn get_token_activities(
        &self,
        token_mint: &str,
        cursor: Option<(DateTime<Utc>, Uuid)>, // (created_at, id) for keyset pagination
        limit: i64,
    ) -> Result<(Vec<TradeActivityRow>, bool)> {
        let limit = limit.clamp(1, 100);
        let fetch_limit = limit + 1;

        let rows = if let Some((cursor_time, cursor_id)) = cursor {
            sqlx::query(
                r#"
                SELECT id, transaction_hash, transaction_type, user_address,
                       amount_sol, amount_token, current_price_in_sol, created_at
                FROM indexed_trades
                WHERE token_mint = $1
                  AND (created_at, id) < ($2, $3)
                ORDER BY created_at DESC, id DESC
                LIMIT $4
                "#,
            )
            .bind(token_mint)
            .bind(cursor_time)
            .bind(cursor_id)
            .bind(fetch_limit)
            .fetch_all(self.db_manager.read_pool())
            .await?
        } else {
            sqlx::query(
                r#"
                SELECT id, transaction_hash, transaction_type, user_address,
                       amount_sol, amount_token, current_price_in_sol, created_at
                FROM indexed_trades
                WHERE token_mint = $1
                ORDER BY created_at DESC, id DESC
                LIMIT $2
                "#,
            )
            .bind(token_mint)
            .bind(fetch_limit)
            .fetch_all(self.db_manager.read_pool())
            .await?
        };

        let has_more = rows.len() as i64 > limit;
        let activities: Vec<TradeActivityRow> = rows
            .into_iter()
            .take(limit as usize)
            .map(|row| TradeActivityRow {
                id: row.get("id"),
                transaction_hash: row.get("transaction_hash"),
                transaction_type: row.get("transaction_type"),
                user_address: row.get("user_address"),
                amount_sol: row.get("amount_sol"),
                amount_token: row.get("amount_token"),
                current_price_in_sol: row.get("current_price_in_sol"),
                created_at: row.get("created_at"),
            })
            .collect();

        Ok((activities, has_more))
    }

    /// Get token activities with user profile enrichment
    /// Joins trades with users table to include user info where available
    /// Supports optional user_id filtering and keyset pagination
    pub async fn get_token_activities_with_users(
        &self,
        token_mint: &str,
        user_id: Option<Uuid>,
        cursor: Option<(DateTime<Utc>, Uuid)>,
        limit: i64,
    ) -> Result<(Vec<TokenActivityWithUser>, bool)> {
        let limit = limit.clamp(1, 100);
        let fetch_limit = limit + 1;

        let rows = match (user_id, cursor) {
            (None, Some((cursor_time, cursor_id))) => {
                // Common path: page recent trades first, then enrich with user/profile.
                sqlx::query(
                    r#"
                    WITH recent AS (
                        SELECT
                            t.id,
                            t.user_address,
                            t.transaction_type,
                            t.amount_token,
                            t.amount_sol,
                            t.created_at
                        FROM indexed_trades t
                        WHERE t.token_mint = $1
                            AND (t.created_at, t.id) < ($2, $3)
                        ORDER BY t.created_at DESC, t.id DESC
                        LIMIT $4
                    )
                    SELECT
                        r.id,
                        u.id as user_id,
                        u.username,
                        up.avatar_url,
                        r.transaction_type,
                        r.amount_token,
                        r.amount_sol,
                        r.created_at
                    FROM recent r
                    LEFT JOIN users u ON LOWER(u.wallet_address) = LOWER(r.user_address)
                        AND u.deleted_at IS NULL
                    LEFT JOIN user_profiles up ON up.user_id = u.id
                    ORDER BY r.created_at DESC, r.id DESC
                    "#,
                )
                .bind(token_mint)
                .bind(cursor_time)
                .bind(cursor_id)
                .bind(fetch_limit)
                .fetch_all(self.db_manager.read_pool())
                .await?
            }
            (None, None) => {
                // Common path: first page without user filter.
                sqlx::query(
                    r#"
                    WITH recent AS (
                        SELECT
                            t.id,
                            t.user_address,
                            t.transaction_type,
                            t.amount_token,
                            t.amount_sol,
                            t.created_at
                        FROM indexed_trades t
                        WHERE t.token_mint = $1
                        ORDER BY t.created_at DESC, t.id DESC
                        LIMIT $2
                    )
                    SELECT
                        r.id,
                        u.id as user_id,
                        u.username,
                        up.avatar_url,
                        r.transaction_type,
                        r.amount_token,
                        r.amount_sol,
                        r.created_at
                    FROM recent r
                    LEFT JOIN users u ON LOWER(u.wallet_address) = LOWER(r.user_address)
                        AND u.deleted_at IS NULL
                    LEFT JOIN user_profiles up ON up.user_id = u.id
                    ORDER BY r.created_at DESC, r.id DESC
                    "#,
                )
                .bind(token_mint)
                .bind(fetch_limit)
                .fetch_all(self.db_manager.read_pool())
                .await?
            }
            (Some(filtered_user_id), Some((cursor_time, cursor_id))) => {
                sqlx::query(
                    r#"
                    SELECT
                        t.id,
                        u.id as user_id,
                        u.username,
                        up.avatar_url,
                        t.transaction_type,
                        t.amount_token,
                        t.amount_sol,
                        t.created_at
                    FROM indexed_trades t
                    INNER JOIN users u ON LOWER(u.wallet_address) = LOWER(t.user_address)
                        AND u.deleted_at IS NULL
                    LEFT JOIN user_profiles up ON up.user_id = u.id
                    WHERE t.token_mint = $1
                        AND u.id = $2
                        AND (t.created_at, t.id) < ($3, $4)
                    ORDER BY t.created_at DESC, t.id DESC
                    LIMIT $5
                    "#,
                )
                .bind(token_mint)
                .bind(filtered_user_id)
                .bind(cursor_time)
                .bind(cursor_id)
                .bind(fetch_limit)
                .fetch_all(self.db_manager.read_pool())
                .await?
            }
            (Some(filtered_user_id), None) => {
                sqlx::query(
                    r#"
                    SELECT
                        t.id,
                        u.id as user_id,
                        u.username,
                        up.avatar_url,
                        t.transaction_type,
                        t.amount_token,
                        t.amount_sol,
                        t.created_at
                    FROM indexed_trades t
                    INNER JOIN users u ON LOWER(u.wallet_address) = LOWER(t.user_address)
                        AND u.deleted_at IS NULL
                    LEFT JOIN user_profiles up ON up.user_id = u.id
                    WHERE t.token_mint = $1
                        AND u.id = $2
                    ORDER BY t.created_at DESC, t.id DESC
                    LIMIT $3
                    "#,
                )
                .bind(token_mint)
                .bind(filtered_user_id)
                .bind(fetch_limit)
                .fetch_all(self.db_manager.read_pool())
                .await?
            }
        };

        let has_more = rows.len() as i64 > limit;
        let activities: Vec<TokenActivityWithUser> = rows
            .into_iter()
            .take(limit as usize)
            .map(|row| TokenActivityWithUser {
                id: row.get("id"),
                user_id: row.get("user_id"),
                username: row.get("username"),
                avatar_url: row.get("avatar_url"),
                transaction_type: row.get("transaction_type"),
                amount_sol: row.get("amount_sol"),
                amount_token: row.get("amount_token"),
                created_at: row.get("created_at"),
            })
            .collect();

        Ok((activities, has_more))
    }

    /// Get total volume for tokens created by a specific address
    pub async fn get_creator_total_volume(
        &self,
        creator_address: &str,
        sol_usd_price: f64,
    ) -> Result<f64> {
        let sol_price = Decimal::from_f64(sol_usd_price).unwrap_or(Decimal::ZERO);

        let volume: Option<Decimal> = sqlx::query_scalar(
            r#"
            SELECT SUM(t.amount_sol)
            FROM indexed_trades t
            INNER JOIN indexed_tokens tok ON t.token_mint = tok.token_mint
            WHERE tok.creator_address = $1
            "#,
        )
        .bind(creator_address)
        .fetch_one(self.db_manager.read_pool())
        .await?;

        let volume_sol = volume.unwrap_or(Decimal::ZERO);
        let volume_usd = volume_sol * sol_price;

        Ok(volume_usd.to_string().parse::<f64>().unwrap_or(0.0))
    }

    /// Get total volume for tokens created by any of the provided addresses
    pub async fn get_creators_total_volume(
        &self,
        creator_addresses: &[String],
        sol_usd_price: f64,
    ) -> Result<f64> {
        if creator_addresses.is_empty() {
            return Ok(0.0);
        }

        let creator_addresses = creator_addresses.to_vec();
        let sol_price = Decimal::from_f64(sol_usd_price).unwrap_or(Decimal::ZERO);

        let volume: Option<Decimal> = sqlx::query_scalar(
            r#"
            SELECT SUM(t.amount_sol)
            FROM indexed_trades t
            INNER JOIN indexed_tokens tok ON t.token_mint = tok.token_mint
            WHERE tok.creator_address = ANY($1)
            "#,
        )
        .bind(&creator_addresses)
        .fetch_one(self.db_manager.read_pool())
        .await?;

        let volume_sol = volume.unwrap_or(Decimal::ZERO);
        let volume_usd = volume_sol * sol_price;

        Ok(volume_usd.to_string().parse::<f64>().unwrap_or(0.0))
    }

    /// Get net-positive holder count for a token (same logic as get_token_details_metrics)
    /// Returns the number of users with net-positive token balance (buys - sells > 0)
    pub async fn get_net_positive_holder_count(&self, token_mint: &str) -> Result<i64> {
        let count: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)
            FROM (
                SELECT user_address
                FROM indexed_trades
                WHERE token_mint = $1
                GROUP BY user_address
                HAVING SUM(CASE WHEN transaction_type = 'buy' THEN amount_token ELSE 0 END) -
                       SUM(CASE WHEN transaction_type = 'sell' THEN amount_token ELSE 0 END) > 0
            ) sub
            "#,
        )
        .bind(token_mint)
        .fetch_one(self.db_manager.read_pool())
        .await?;

        Ok(count)
    }

    /// Batch lookup users by wallet addresses
    /// Returns a HashMap of wallet_address -> UserInfo for matching users
    /// Uses case-insensitive matching and checks both wallet_address and server_wallet_address
    pub async fn get_users_by_wallets(
        &self,
        addresses: &[String],
    ) -> Result<HashMap<String, HolderUserInfo>> {
        if addresses.is_empty() {
            return Ok(HashMap::new());
        }

        // Query users by wallet_address (case-insensitive) with profile data
        let rows = sqlx::query(
            r#"
            SELECT
                u.id,
                u.username,
                u.wallet_address,
                u.server_wallet_address,
                p.avatar_url,
                p.follower_count
            FROM users u
            LEFT JOIN user_profiles p ON u.id = p.user_id
            WHERE u.deleted_at IS NULL
              AND (
                  LOWER(u.wallet_address) = ANY(SELECT LOWER(unnest($1::text[])))
                  OR LOWER(u.server_wallet_address) = ANY(SELECT LOWER(unnest($1::text[])))
              )
            "#,
        )
        .bind(addresses)
        .fetch_all(self.db_manager.read_pool())
        .await?;

        let mut result = HashMap::new();
        for row in rows {
            let user_id: Uuid = row.get("id");
            let username: String = row.get("username");
            let avatar_url: Option<String> = row.get("avatar_url");
            let follower_count: Option<i32> = row.get("follower_count");
            let wallet_address: Option<String> = row.get("wallet_address");
            let server_wallet_address: Option<String> = row.get("server_wallet_address");

            let info = HolderUserInfo {
                user_id,
                username,
                avatar_url,
                follower_count: follower_count.unwrap_or(0),
            };

            // Map both wallet addresses to the same user info
            if let Some(addr) = wallet_address {
                result.insert(addr.to_lowercase(), info.clone());
            }
            if let Some(addr) = server_wallet_address {
                result.insert(addr.to_lowercase(), info.clone());
            }
        }

        Ok(result)
    }
}

/// User info for holder enrichment
#[derive(Debug, Clone)]
pub struct HolderUserInfo {
    pub user_id: Uuid,
    pub username: String,
    pub avatar_url: Option<String>,
    pub follower_count: i32,
}

/// Token activity entry with optional user profile info
#[derive(Debug, Clone)]
pub struct TokenActivityWithUser {
    pub id: Uuid,
    pub user_id: Option<Uuid>,
    pub username: Option<String>,
    pub avatar_url: Option<String>,
    pub transaction_type: String,
    pub amount_sol: Decimal,
    pub amount_token: Decimal,
    pub created_at: DateTime<Utc>,
}

fn get_token_price_from_sqrt_price(
    sqrt_price: u128,
    token_base_decimal: i32,
    token_quote_decimal: i32,
) -> Result<f64, Box<dyn std::error::Error>> {
    let sqrt_price_decimal = Decimal::from_str(&sqrt_price.to_string())?;
    let two_pow_64 = Decimal::from_str("18446744073709551616")?; // 2^64

    // lamport_price = (sqrt_price / 2^64)^2
    let normalized = sqrt_price_decimal
        .checked_div(two_pow_64)
        .ok_or("Division error while normalizing by 2^64")?;
    let lamport_price = normalized
        .checked_mul(normalized)
        .ok_or("Multiplication overflow while squaring normalized sqrt price")?;

    let decimal_diff = token_base_decimal - token_quote_decimal;
    let power_of_ten = if decimal_diff >= 0 {
        let s = format!("1{}", "0".repeat(decimal_diff as usize));
        Decimal::from_str(&s)?
    } else {
        let s = format!("0.{}{}", "0".repeat((-decimal_diff - 1) as usize), "1");
        Decimal::from_str(&s)?
    };

    let token_price = lamport_price
        .checked_mul(power_of_ten)
        .ok_or("Final multiplication overflow")?;

    token_price
        .round_dp(9)
        .to_f64()
        .ok_or_else(|| "Failed to convert token price to f64".into())
}

#[cfg(test)]
mod tests {
    use super::{get_token_price_from_sqrt_price, resolve_historical_reference_price};
    use rust_decimal::Decimal;

    #[test]
    fn get_token_price_from_sqrt_price_returns_expected_value() {
        let price = get_token_price_from_sqrt_price(18581185303217700864, 6, 9).unwrap();
        assert!(price > 0.0);
    }

    #[test]
    fn get_token_price_from_sqrt_price_returns_err_when_f64_conversion_fails() {
        let result = get_token_price_from_sqrt_price(18446744073709551616, 400, 0);
        assert!(result.is_err());
    }

    #[test]
    fn resolve_historical_reference_price_prefers_historical_snapshot() {
        let resolved = resolve_historical_reference_price(
            Some(Decimal::new(15, 1)),
            Some(Decimal::new(10, 1)),
            Decimal::new(20, 1),
        );

        assert_eq!(resolved, Decimal::new(15, 1));
    }

    #[test]
    fn resolve_historical_reference_price_falls_back_to_earliest_for_young_tokens() {
        let resolved = resolve_historical_reference_price(
            None,
            Some(Decimal::new(10, 1)),
            Decimal::new(20, 1),
        );

        assert_eq!(resolved, Decimal::new(10, 1));
    }

    #[test]
    fn resolve_historical_reference_price_uses_current_only_when_no_history_exists() {
        let resolved = resolve_historical_reference_price(None, None, Decimal::new(20, 1));

        assert_eq!(resolved, Decimal::new(20, 1));
    }
}
