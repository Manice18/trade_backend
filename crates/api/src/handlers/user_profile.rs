//! Aggregated User Profile API handler
//!
//! Supports partial responses via `include` query parameter.
//! Returns all sections by default, or specific sections when requested.

use axum::{
    extract::{Multipart, Path, Query, State},
    response::Json,
};
use chrono::{DateTime, Utc};
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashSet;
use storage::ProfileImageType;
use utoipa::{IntoParams, ToSchema};
use uuid::Uuid;

use crate::services::sol_price::get_sol_price_usd;
use crate::state::AppState;
use shared::{AppError, CorrelationId, Result};

/// 5MB limit for actual image bytes (ImageProcessor also enforces this)
const PROFILE_IMAGE_MAX_SIZE: usize = 5 * 1024 * 1024;

// =============================================================================
// Response Types
// =============================================================================

/// Query parameters for the aggregated profile endpoint
#[derive(Debug, Deserialize, IntoParams, ToSchema)]
pub struct AggregatedProfileQuery {
    /// Comma-separated list of sections to include.
    /// Available: header, token, about, holders, activities, assets
    /// If omitted, returns all sections.
    #[serde(default)]
    pub include: Option<String>,

    /// Pagination cursor for activities
    pub activities_cursor: Option<String>,
    /// Pagination limit for activities (max 50)
    pub activities_limit: Option<i64>,

    /// Pagination cursor for holders
    pub holders_cursor: Option<String>,
    /// Pagination limit for holders (max 50)
    pub holders_limit: Option<i64>,

    /// Pagination cursor for assets
    pub assets_cursor: Option<String>,
    /// Pagination limit for assets (max 50)
    pub assets_limit: Option<i64>,

}

/// Profile header section - basic user info
#[derive(Debug, Serialize, ToSchema)]
pub struct ProfileHeader {
    pub user_id: Uuid,
    pub username: String,
    pub avatar_url: Option<String>,
    pub cover_image_url: Option<String>,
    pub bio: Option<String>,
    pub follower_count: i32,
    pub notification_preference: String,
    pub is_following: Option<bool>,
    pub featured_token: Option<FeaturedTokenSummary>,
    pub wallet_address: Option<String>,
}

/// Featured token summary for header
#[derive(Debug, Serialize, ToSchema)]
pub struct FeaturedTokenSummary {
    pub token_mint: String,
    pub name: String,
    pub symbol: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_cap_usd: Option<f64>,
}

/// Token trading card with analytics
#[derive(Debug, Serialize, ToSchema)]
pub struct TokenTradingCard {
    pub token_mint: String,
    pub name: String,
    pub symbol: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_url: Option<String>,
    pub price_sol: f64,
    pub price_usd: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_cap_usd: Option<f64>,
    pub price_change_24h_pct: f64,
    pub volume_24h_usd: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bonding_curve_progress: Option<f64>,
}

/// About token section - extended token details
#[derive(Debug, Serialize, ToSchema)]
pub struct AboutToken {
    pub token_mint: String,
    pub name: String,
    pub symbol: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub twitter: Option<String>,
    pub creator_address: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub virtual_pool_address: Option<String>,
    pub created_at: DateTime<Utc>,
    /// Solana explorer link
    pub explorer_url: String,
}

/// Token holder entry
#[derive(Debug, Serialize, ToSchema)]
pub struct TokenHolder {
    pub wallet_address: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
    /// Token holdings amount (in token units)
    pub holdings: f64,
    /// First purchase timestamp
    pub first_bought_at: DateTime<Utc>,
}

/// Token holders section with pagination
#[derive(Debug, Serialize, ToSchema)]
pub struct TokenHoldersSection {
    pub holders: Vec<TokenHolder>,
    pub total_holders: i64,
    pub has_more: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Trade activity entry
#[derive(Debug, Serialize, ToSchema)]
pub struct TradeActivity {
    pub transaction_hash: String,
    pub transaction_type: String,
    pub user_address: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
    pub amount_sol: f64,
    pub amount_token: f64,
    pub price_sol: f64,
    pub created_at: DateTime<Utc>,
}

/// Activities section with pagination
#[derive(Debug, Serialize, ToSchema)]
pub struct ActivitiesSection {
    pub activities: Vec<TradeActivity>,
    pub has_more: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Asset (created token) entry
#[derive(Debug, Serialize, ToSchema)]
pub struct AssetEntry {
    pub token_mint: String,
    pub name: String,
    pub symbol: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_url: Option<String>,
    pub created_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price_usd: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_cap_usd: Option<f64>,
}

/// Assets tab section
#[derive(Debug, Serialize, ToSchema)]
pub struct AssetsSection {
    pub total_tokens_created: i64,
    pub total_earnings_usd: f64,
    pub tokens: Vec<AssetEntry>,
    pub has_more: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Complete aggregated profile response
#[derive(Debug, Serialize, ToSchema)]
pub struct AggregatedProfileResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub header: Option<ProfileHeader>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_trading: Option<TokenTradingCard>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub about_token: Option<AboutToken>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub holders: Option<TokenHoldersSection>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub activities: Option<ActivitiesSection>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub assets: Option<AssetsSection>,
}

// =============================================================================
// Update Request Types
// =============================================================================

#[derive(Debug, Deserialize, ToSchema)]
pub struct UpdateNotificationPreferenceRequest {
    /// Notification preference: "always_on", "go_live_only", or "off"
    pub preference: String,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct SetFeaturedTokenRequest {
    /// Token mint address (null to clear)
    pub token_mint: Option<String>,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct UpdateAvatarRequest {
    /// Avatar URL (S3/CloudFront URL)
    pub avatar_url: Option<String>,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct UpdateCoverImageRequest {
    /// Cover image URL (S3/CloudFront URL)
    pub cover_image_url: Option<String>,
}

// =============================================================================
// Profile Image Upload Types
// =============================================================================

#[derive(Debug, Deserialize, IntoParams, ToSchema)]
pub struct ProfileImageUploadQuery {
    /// Image type: "avatar" or "cover"
    #[serde(rename = "type")]
    pub image_type: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ProfileImageUploadResponse {
    /// URL of the uploaded image
    pub image_url: String,
    /// Type of image that was uploaded
    pub image_type: String,
}

// =============================================================================
// Helper Functions
// =============================================================================

/// All available sections for the profile API
const ALL_SECTIONS: &[&str] = &["header", "token", "about", "holders", "activities", "assets"];

/// Parse include parameter into a set of sections
fn parse_include_sections(include: Option<&str>) -> HashSet<String> {
    match include {
        Some(s) if !s.is_empty() => s
            .split(',')
            .map(|s| s.trim().to_lowercase())
            .filter(|s| ALL_SECTIONS.contains(&s.as_str()))
            .collect(),
        _ => ALL_SECTIONS.iter().map(|s| s.to_string()).collect(),
    }
}

fn build_creator_addresses(
    server_wallet_address: Option<&str>,
    wallet_address: Option<&str>,
) -> Vec<String> {
    let mut creator_addresses = Vec::new();

    if let Some(server_wallet) = server_wallet_address {
        creator_addresses.push(server_wallet.to_string());
    }

    if let Some(wallet) = wallet_address {
        if !creator_addresses.iter().any(|address| address == wallet) {
            creator_addresses.push(wallet.to_string());
        }
    }

    creator_addresses
}

fn parse_assets_cursor(cursor: Option<&str>) -> Option<(DateTime<Utc>, Uuid)> {
    use base64::{engine::general_purpose::STANDARD, Engine};

    let cursor = cursor?;
    let decoded = STANDARD.decode(cursor).ok()?;
    let cursor_str = String::from_utf8(decoded).ok()?;
    let parts: Vec<&str> = cursor_str.split('|').collect();

    if parts.len() != 2 {
        return None;
    }

    let timestamp = DateTime::parse_from_rfc3339(parts[0]).ok()?;
    let id = Uuid::parse_str(parts[1]).ok()?;

    Some((timestamp.with_timezone(&Utc), id))
}

fn encode_assets_cursor(created_at: DateTime<Utc>, id: Uuid) -> String {
    use base64::{engine::general_purpose::STANDARD, Engine};

    STANDARD.encode(format!("{}|{}", created_at.to_rfc3339(), id))
}

/// Resolve user ID from identifier (UUID or username)
async fn resolve_user_id(state: &AppState, identifier: &str) -> Result<Uuid> {
    // Try parsing as UUID first
    if let Ok(user_id) = Uuid::parse_str(identifier) {
        // Verify user exists
        if state
            .user_queries
            .get_user_by_id(user_id)
            .await
            .map_err(|e| AppError::Internal(e.to_string()))?
            .is_some()
        {
            return Ok(user_id);
        }
    }

    // Try as username
    if let Some(user) = state
        .user_queries
        .get_user_by_username(identifier)
        .await
        .map_err(|e| AppError::Internal(e.to_string()))?
    {
        return Ok(user.id);
    }

    Err(AppError::NotFound(format!("User not found: {identifier}")))
}

// =============================================================================
// Main Handler
// =============================================================================

#[utoipa::path(
    get,
    path = "/api/v1/users/{identifier}/profile",
    params(
        ("identifier" = String, Path, description = "User ID (UUID) or username"),
        AggregatedProfileQuery
    ),
    responses(
        (status = 200, description = "Aggregated user profile", body = AggregatedProfileResponse),
        (status = 404, description = "User not found"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Users"
)]
pub async fn get_aggregated_profile(
    State(state): State<AppState>,
    Path(identifier): Path<String>,
    Query(query): Query<AggregatedProfileQuery>,
    correlation_id: Option<axum::Extension<CorrelationId>>,
) -> Result<Json<Value>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(Uuid::new_v4);

    // 1. Resolve user ID from identifier
    let user_id = resolve_user_id(&state, &identifier).await?;

    // 2. Parse which sections to include
    let sections = parse_include_sections(query.include.as_deref());

    // 3. Fetch user and profile data (always needed for most sections)
    let (user_result, profile_result) = tokio::join!(
        state.user_queries.get_user_by_id(user_id),
        state.user_queries.get_user_profile(user_id)
    );

    let user = user_result
        .map_err(|e| AppError::Internal(e.to_string()))?
        .ok_or_else(|| AppError::NotFound("User not found".to_string()))?;
    let profile = profile_result
        .map_err(|e| AppError::Internal(e.to_string()))?
        .unwrap_or_else(|| shared::types::UserProfile {
            user_id,
            bio: None,
            location: None,
            twitter: None,
            instagram: None,
            follower_count: 0,
            avatar_url: None,
            cover_image_url: None,
            featured_token_mint: None,
            notification_preference: "always_on".to_string(),
            show_in_home_feed: true,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        });

    // Check if account is disabled or soft-deleted - return 404 if so
    if state
        .user_queries
        .is_account_disabled(user_id)
        .await
        .unwrap_or(false)
    {
        tracing::info!(
            correlation_id = %correlation_id,
            user_id = %user_id,
            "User account is disabled, returning 404"
        );
        return Err(AppError::NotFound("User not found".to_string()));
    }
    if state
        .user_queries
        .is_user_soft_deleted(user_id)
        .await
        .ok()
        .and_then(|o| o)
        .unwrap_or(false)
    {
        tracing::info!(
            correlation_id = %correlation_id,
            user_id = %user_id,
            "User is soft-deleted, returning 404"
        );
        return Err(AppError::NotFound("User not found".to_string()));
    }

    // 4. Get featured token mint (from profile or first created token)
    // Check both wallet_address and server_wallet_address since tokens can be created from either
    let featured_token_mint = if profile.featured_token_mint.is_some() {
        profile.featured_token_mint.clone()
    } else {
        // Try wallet_address first, then server_wallet_address
        let mut tokens = Vec::new();
        if let Some(wallet) = &user.wallet_address {
            tokens = state
                .token_indexing_queries
                .get_tokens_by_creator(wallet)
                .await
                .unwrap_or_default();
        }
        // If no tokens found with wallet_address, try server_wallet_address
        if tokens.is_empty() {
            if let Some(server_wallet) = &user.server_wallet_address {
                tokens = state
                    .token_indexing_queries
                    .get_tokens_by_creator(server_wallet)
                    .await
                    .unwrap_or_default();
            }
        }
        // get_tokens_by_creator returns Vec<(token_mint, virtual_pool_address)>
        tokens.first().map(|t| t.0.clone())
    };

    // 5. Get SOL price for USD conversions
    let sol_price = get_sol_price_usd(state.cache_client.as_deref(), "user_profile").await;

    // 6. Build response sections in parallel
    let mut response = AggregatedProfileResponse {
        header: None,
        token_trading: None,
        about_token: None,
        holders: None,
        activities: None,
        assets: None,
    };

    // Build header section
    if sections.contains("header") {
        let featured_token = if let Some(ref mint) = featured_token_mint {
            if let Ok(Some(token)) = state.token_indexing_queries.get_token_by_mint(mint).await {
                use rust_decimal::prelude::ToPrimitive;

                // Get market cap from headline metrics
                let market_cap = state
                    .trade_indexing_queries
                    .get_token_headline_metrics(std::slice::from_ref(mint))
                    .await
                    .ok()
                    .and_then(|metrics| {
                        metrics
                            .first()
                            .and_then(|m| m.market_cap.and_then(|mc| mc.to_f64()))
                    })
                    .map(|mc| mc * sol_price);

                Some(FeaturedTokenSummary {
                    token_mint: token.token_mint,
                    name: token.token_name,
                    symbol: token.token_symbol,
                    image_url: Some(token.token_uri), // Token URI is typically the image
                    market_cap_usd: market_cap,
                })
            } else {
                None
            }
        } else {
            None
        };

        response.header = Some(ProfileHeader {
            user_id: user.id,
            username: user.username.clone(),
            avatar_url: profile.avatar_url.clone(),
            cover_image_url: profile.cover_image_url.clone(),
            bio: profile.bio.clone(),
            follower_count: profile.follower_count,
            notification_preference: profile.notification_preference.clone(),
            is_following: None, // Would need auth context
            featured_token,
            wallet_address: user.wallet_address.clone(),
        });
    }

    // Build token trading section
    if sections.contains("token") {
        if let Some(ref mint) = featured_token_mint {
            if let Ok(Some(token)) = state.token_indexing_queries.get_token_by_mint(mint).await {
                // Get token metrics (requires sol_price)
                if let Ok(metrics) = state
                    .trade_indexing_queries
                    .get_token_metrics(mint, sol_price)
                    .await
                {
                    use rust_decimal::prelude::ToPrimitive;

                    let price_sol = metrics.current_price_in_sol.to_f64().unwrap_or(0.0);
                    let pnl_24h = metrics.pnl_24h.to_f64().unwrap_or(0.0);
                    let volume_24h = metrics.volume_24h.to_f64().unwrap_or(0.0) * sol_price;

                    // Get headline metrics for bonding curve and market cap
                    let (market_cap_usd, bonding_curve) = if let Ok(headline_metrics) = state
                        .trade_indexing_queries
                        .get_token_headline_metrics(std::slice::from_ref(mint))
                        .await
                    {
                        // headline_metrics is a Vec, find the one matching our token
                        let headline = headline_metrics.iter().find(|h| &h.token_mint == mint);
                        let mc = headline
                            .and_then(|h| h.market_cap)
                            .and_then(|mc| mc.to_f64())
                            .map(|mc| mc * sol_price);
                        let bc = headline
                            .and_then(|h| h.bonding_curve_progress)
                            .and_then(|bc| bc.to_f64());
                        (mc, bc)
                    } else {
                        (None, None)
                    };

                    response.token_trading = Some(TokenTradingCard {
                        token_mint: token.token_mint,
                        name: token.token_name,
                        symbol: token.token_symbol,
                        image_url: Some(token.token_uri),
                        price_sol,
                        price_usd: price_sol * sol_price,
                        market_cap_usd,
                        price_change_24h_pct: pnl_24h,
                        volume_24h_usd: volume_24h,
                        bonding_curve_progress: bonding_curve,
                    });
                }
            }
        }
    }

    // Build about token section
    if sections.contains("about") {
        if let Some(ref mint) = featured_token_mint {
            if let Ok(Some(token)) = state.token_indexing_queries.get_token_by_mint(mint).await {
                response.about_token = Some(AboutToken {
                    token_mint: token.token_mint.clone(),
                    name: token.token_name,
                    symbol: token.token_symbol,
                    description: None, // Would need to fetch from metadata
                    image_url: Some(token.token_uri),
                    twitter: None, // Would need to fetch from metadata
                    creator_address: token.creator_address,
                    virtual_pool_address: token.virtual_pool_address,
                    created_at: token.created_at,
                    explorer_url: format!("https://solscan.io/token/{}", token.token_mint),
                });
            }
        }
    }

    // Build holders section
    if sections.contains("holders") {
        if let Some(ref mint) = featured_token_mint {
            use base64::{engine::general_purpose::STANDARD, Engine};
            let limit = query.holders_limit.unwrap_or(20).clamp(1, 50);

            // Parse cursor if provided
            let cursor = query.holders_cursor.as_ref().and_then(|c| {
                let decoded = STANDARD.decode(c).ok()?;
                let cursor_str = String::from_utf8(decoded).ok()?;
                let parts: Vec<&str> = cursor_str.split('|').collect();
                if parts.len() == 2 {
                    let holdings = parts[0].parse().ok()?;
                    Some((holdings, parts[1].to_string()))
                } else {
                    None
                }
            });

            let total_holders = state
                .trade_indexing_queries
                .get_token_holder_count(mint)
                .await
                .unwrap_or(0);

            if let Ok((holder_rows, has_more)) = state
                .trade_indexing_queries
                .get_token_holders(mint, cursor, limit)
                .await
            {
                let holders: Vec<TokenHolder> = holder_rows
                    .into_iter()
                    .map(|row| TokenHolder {
                        wallet_address: row.user_address,
                        user_id: None, // Would need to look up user by wallet
                        username: None,
                        avatar_url: None,
                        holdings: row.net_holdings.to_f64().unwrap_or(0.0),
                        first_bought_at: row.first_bought_at,
                    })
                    .collect();

                let next_cursor = if has_more {
                    holders
                        .last()
                        .map(|h| STANDARD.encode(format!("{}|{}", h.holdings, h.wallet_address)))
                } else {
                    None
                };

                response.holders = Some(TokenHoldersSection {
                    holders,
                    total_holders,
                    has_more,
                    next_cursor,
                });
            }
        }
    }

    // Build activities section
    if sections.contains("activities") {
        if let Some(ref mint) = featured_token_mint {
            use base64::{engine::general_purpose::STANDARD, Engine};
            let limit = query.activities_limit.unwrap_or(20).clamp(1, 50);

            // Parse cursor if provided
            let cursor = query.activities_cursor.as_ref().and_then(|c| {
                let decoded = STANDARD.decode(c).ok()?;
                let cursor_str = String::from_utf8(decoded).ok()?;
                let parts: Vec<&str> = cursor_str.split('|').collect();
                if parts.len() == 2 {
                    let time: DateTime<Utc> = parts[0].parse().ok()?;
                    let id: Uuid = parts[1].parse().ok()?;
                    Some((time, id))
                } else {
                    None
                }
            });

            if let Ok((activity_rows, has_more)) = state
                .trade_indexing_queries
                .get_token_activities(mint, cursor, limit)
                .await
            {
                // Build cursor from last row before consuming
                let next_cursor = if has_more {
                    activity_rows.last().map(|a| {
                        use base64::{engine::general_purpose::STANDARD, Engine};
                        STANDARD.encode(format!("{}|{}", a.created_at.to_rfc3339(), a.id))
                    })
                } else {
                    None
                };

                let activities: Vec<TradeActivity> = activity_rows
                    .into_iter()
                    .map(|row| TradeActivity {
                        transaction_hash: row.transaction_hash,
                        transaction_type: row.transaction_type,
                        user_address: row.user_address,
                        username: None, // Would need to look up user by wallet
                        avatar_url: None,
                        amount_sol: row.amount_sol.to_f64().unwrap_or(0.0),
                        amount_token: row.amount_token.to_f64().unwrap_or(0.0),
                        price_sol: row.current_price_in_sol.to_f64().unwrap_or(0.0),
                        created_at: row.created_at,
                    })
                    .collect();

                response.activities = Some(ActivitiesSection {
                    activities,
                    has_more,
                    next_cursor,
                });
            }
        }
    }

    // Build assets section
    if sections.contains("assets") {
        let creator_addresses = build_creator_addresses(
            user.server_wallet_address.as_deref(),
            user.wallet_address.as_deref(),
        );

        if !creator_addresses.is_empty() {
            let limit = query.assets_limit.unwrap_or(20).clamp(1, 50);
            let cursor = parse_assets_cursor(query.assets_cursor.as_deref());

            let total_created = state
                .token_indexing_queries
                .count_tokens_by_creators(&creator_addresses)
                .await
                .unwrap_or(0);

            let total_earnings = state
                .trade_indexing_queries
                .get_creators_total_volume(&creator_addresses, sol_price)
                .await
                .unwrap_or(0.0);

            let (tokens, has_more) = state
                .token_indexing_queries
                .get_tokens_by_creators_paginated(&creator_addresses, cursor, limit)
                .await
                .unwrap_or((Vec::new(), false));

            let next_cursor = if has_more {
                tokens
                    .last()
                    .map(|token| encode_assets_cursor(token.created_at, token.id))
            } else {
                None
            };

            if !tokens.is_empty() {
                // Get prices for tokens
                let token_mints: Vec<String> =
                    tokens.iter().map(|t| t.token_mint.clone()).collect();
                let prices = state
                    .trade_indexing_queries
                    .get_latest_prices_batch(&token_mints, sol_price)
                    .await
                    .unwrap_or_default();

                let assets: Vec<AssetEntry> = tokens
                    .into_iter()
                    .map(|t| {
                        let price_data = prices.get(&t.token_mint);
                        AssetEntry {
                            token_mint: t.token_mint,
                            name: t.token_name,
                            symbol: t.token_symbol,
                            image_url: Some(t.token_uri),
                            created_at: t.created_at,
                            price_usd: price_data.and_then(|(_, usd, _)| usd.to_f64()),
                            market_cap_usd: price_data
                                .and_then(|(_, _, mc)| mc.to_f64().map(|m| m * sol_price)),
                        }
                    })
                    .collect();

                response.assets = Some(AssetsSection {
                    total_tokens_created: total_created,
                    total_earnings_usd: total_earnings,
                    tokens: assets,
                    has_more,
                    next_cursor,
                });
            } else {
                // Return empty assets section with totals
                response.assets = Some(AssetsSection {
                    total_tokens_created: total_created,
                    total_earnings_usd: total_earnings,
                    tokens: Vec::new(),
                    has_more,
                    next_cursor,
                });
            }
        }
    }

    Ok(Json(json!({
        "data": response,
        "meta": {
            "api_version": "1.0.0",
            "correlation_id": correlation_id.to_string(),
            "timestamp": Utc::now().to_rfc3339()
        }
    })))
}

// =============================================================================
// Profile Update Handlers
// =============================================================================

#[utoipa::path(
    patch,
    path = "/api/v1/users/{id}/notification-preference",
    request_body = UpdateNotificationPreferenceRequest,
    responses(
        (status = 200, description = "Preference updated"),
        (status = 400, description = "Invalid preference value"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden"),
    ),
    tag = "Users",
    security(("bearer_auth" = []))
)]
pub async fn update_notification_preference(
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
    auth_user: crate::middleware::AuthenticatedUser,
    Json(payload): Json<UpdateNotificationPreferenceRequest>,
) -> Result<Json<Value>> {
    // Validate ownership
    if auth_user.user_id != user_id {
        return Err(AppError::Forbidden(
            "Can only update own profile".to_string(),
        ));
    }

    // Validate preference value
    let valid_preferences = ["always_on", "go_live_only", "off"];
    if !valid_preferences.contains(&payload.preference.as_str()) {
        return Err(AppError::BadRequest("Invalid preference value".to_string()));
    }

    state
        .user_queries
        .update_notification_preference(user_id, &payload.preference)
        .await
        .map_err(|e| AppError::Internal(e.to_string()))?;

    Ok(Json(json!({ "updated": true })))
}

#[utoipa::path(
    patch,
    path = "/api/v1/users/{id}/featured-token",
    request_body = SetFeaturedTokenRequest,
    responses(
        (status = 200, description = "Featured token updated"),
        (status = 400, description = "Invalid token or not owned by user"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden"),
    ),
    tag = "Users",
    security(("bearer_auth" = []))
)]
pub async fn set_featured_token(
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
    auth_user: crate::middleware::AuthenticatedUser,
    Json(payload): Json<SetFeaturedTokenRequest>,
) -> Result<Json<Value>> {
    // Validate ownership
    if auth_user.user_id != user_id {
        return Err(AppError::Forbidden(
            "Can only update own profile".to_string(),
        ));
    }

    // If token_mint provided, verify user owns/created this token
    if let Some(ref mint) = payload.token_mint {
        let user = state
            .user_queries
            .get_user_by_id(user_id)
            .await
            .map_err(|e| AppError::Internal(e.to_string()))?
            .ok_or_else(|| AppError::NotFound("User not found".to_string()))?;

        // Get both wallet addresses to check against
        let wallet = user.wallet_address.as_ref();
        let server_wallet = user.server_wallet_address.as_ref();

        if wallet.is_none() && server_wallet.is_none() {
            return Err(AppError::BadRequest("User has no wallet".to_string()));
        }

        let token = state
            .token_indexing_queries
            .get_token_by_mint(mint)
            .await
            .map_err(|e| AppError::Internal(e.to_string()))?
            .ok_or_else(|| AppError::BadRequest("Token not found".to_string()))?;

        let creator = token.creator_address.to_lowercase();
        let is_creator = wallet.map(|w| w.to_lowercase() == creator).unwrap_or(false)
            || server_wallet
                .map(|sw| sw.to_lowercase() == creator)
                .unwrap_or(false);

        if !is_creator {
            return Err(AppError::BadRequest(
                "Token not created by user".to_string(),
            ));
        }
    }

    state
        .user_queries
        .set_featured_token(user_id, payload.token_mint.as_deref())
        .await
        .map_err(|e| AppError::Internal(e.to_string()))?;

    Ok(Json(json!({ "updated": true })))
}

#[utoipa::path(
    patch,
    path = "/api/v1/users/{id}/avatar",
    request_body = UpdateAvatarRequest,
    responses(
        (status = 200, description = "Avatar updated"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden"),
    ),
    tag = "Users",
    security(("bearer_auth" = []))
)]
pub async fn update_avatar(
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
    auth_user: crate::middleware::AuthenticatedUser,
    Json(payload): Json<UpdateAvatarRequest>,
) -> Result<Json<Value>> {
    // Validate ownership
    if auth_user.user_id != user_id {
        return Err(AppError::Forbidden(
            "Can only update own profile".to_string(),
        ));
    }

    state
        .user_queries
        .update_avatar_url(user_id, payload.avatar_url.as_deref())
        .await
        .map_err(|e| AppError::Internal(e.to_string()))?;

    Ok(Json(json!({ "updated": true })))
}

#[utoipa::path(
    patch,
    path = "/api/v1/users/{id}/cover-image",
    request_body = UpdateCoverImageRequest,
    responses(
        (status = 200, description = "Cover image updated"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden"),
    ),
    tag = "Users",
    security(("bearer_auth" = []))
)]
pub async fn update_cover_image(
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
    auth_user: crate::middleware::AuthenticatedUser,
    Json(payload): Json<UpdateCoverImageRequest>,
) -> Result<Json<Value>> {
    // Validate ownership
    if auth_user.user_id != user_id {
        return Err(AppError::Forbidden(
            "Can only update own profile".to_string(),
        ));
    }

    state
        .user_queries
        .update_cover_image_url(user_id, payload.cover_image_url.as_deref())
        .await
        .map_err(|e| AppError::Internal(e.to_string()))?;

    Ok(Json(json!({ "updated": true })))
}

#[utoipa::path(
    post,
    path = "/api/v1/users/{id}/profile-image",
    params(
        ("id" = Uuid, Path, description = "User ID"),
        ProfileImageUploadQuery
    ),
    request_body(content_type = "multipart/form-data"),
    responses(
        (status = 200, description = "Image uploaded successfully", body = ProfileImageUploadResponse),
        (status = 400, description = "Invalid request"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden"),
        (status = 413, description = "Payload too large (Axum built-in rejection)"),
        (status = 503, description = "S3 unavailable")
    ),
    tag = "Users",
    security(("bearer_auth" = []))
)]
pub async fn upload_profile_image(
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
    Query(query): Query<ProfileImageUploadQuery>,
    auth_user: crate::middleware::AuthenticatedUser,
    mut multipart: Multipart,
) -> Result<Json<Value>> {
    // 1. Validate ownership
    if auth_user.user_id != user_id {
        return Err(AppError::Forbidden(
            "Can only update own profile".to_string(),
        ));
    }

    // 2. Parse image type
    let image_type = match query.image_type.to_lowercase().as_str() {
        "avatar" => ProfileImageType::Avatar,
        "cover" => ProfileImageType::Cover,
        _ => {
            return Err(AppError::BadRequest(
                "Invalid type. Must be 'avatar' or 'cover'".to_string(),
            ))
        }
    };

    // 3. Check S3 availability
    let s3_service = state
        .s3_service
        .as_ref()
        .ok_or_else(|| AppError::ServiceUnavailable("Upload service not available".to_string()))?;

    // 4. Extract image from multipart
    let mut image_data: Option<Vec<u8>> = None;
    let mut content_type: Option<String> = None;

    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|e| AppError::BadRequest(format!("Failed to parse multipart: {e}")))?
    {
        if field.name() == Some("image") {
            content_type = field.content_type().map(String::from);
            image_data = Some(
                field
                    .bytes()
                    .await
                    .map_err(|e| AppError::BadRequest(format!("Failed to read image: {e}")))?
                    .to_vec(),
            );
        }
    }

    let image_data = image_data
        .ok_or_else(|| AppError::BadRequest("Missing required field: image".to_string()))?;
    let content_type = content_type
        .ok_or_else(|| AppError::BadRequest("Image content type not provided".to_string()))?;

    // 5. Validate actual image size (route limit is 6MB for multipart overhead)
    if image_data.len() > PROFILE_IMAGE_MAX_SIZE {
        return Err(AppError::BadRequest(format!(
            "Image too large: {} bytes (max: {} bytes)",
            image_data.len(),
            PROFILE_IMAGE_MAX_SIZE
        )));
    }

    // 6. Compress image (reuse pattern from token.rs)
    let processor = crate::services::ImageProcessor::from_env();
    let (compressed_data, _) = processor
        .compress_image(&image_data, &content_type)
        .await
        .map_err(|e| {
            use crate::services::image_processor::ImageProcessorError;
            match e {
                ImageProcessorError::ImageTooLarge(size, max) => AppError::BadRequest(format!(
                    "Image too large: {size} bytes (max: {max} bytes)"
                )),
                ImageProcessorError::InvalidFormat(fmt) => {
                    AppError::BadRequest(format!("Unsupported image format: {fmt}"))
                }
                _ => AppError::Internal(format!("Image processing failed: {e}")),
            }
        })?;

    // 7. Upload to S3
    let image_url = s3_service
        .upload_profile_image(user_id, &image_type, compressed_data)
        .await
        .map_err(|e| AppError::ServiceUnavailable(format!("Upload failed: {e}")))?;

    // 8. Update database
    match &image_type {
        ProfileImageType::Avatar => {
            state
                .user_queries
                .update_avatar_url(user_id, Some(&image_url))
                .await
        }
        ProfileImageType::Cover => {
            state
                .user_queries
                .update_cover_image_url(user_id, Some(&image_url))
                .await
        }
    }
    .map_err(|e| AppError::Internal(format!("Failed to save: {e}")))?;

    tracing::info!(
        user_id = %user_id,
        image_type = %query.image_type,
        image_url = %image_url,
        "Profile image uploaded successfully"
    );

    Ok(Json(json!({
        "data": {
            "image_url": image_url,
            "image_type": query.image_type.to_lowercase()
        },
        "meta": { "api_version": "1.0.0", "timestamp": Utc::now().to_rfc3339() }
    })))
}

#[cfg(test)]
mod tests {
    use super::{build_creator_addresses, encode_assets_cursor, parse_assets_cursor};
    use chrono::{DateTime, Utc};
    use uuid::Uuid;

    #[test]
    fn build_creator_addresses_prefers_server_wallet_and_dedupes() {
        let creator_addresses = build_creator_addresses(Some("server_wallet"), Some("user_wallet"));
        assert_eq!(
            creator_addresses,
            vec!["server_wallet".to_string(), "user_wallet".to_string()]
        );

        let deduped = build_creator_addresses(Some("same_wallet"), Some("same_wallet"));
        assert_eq!(deduped, vec!["same_wallet".to_string()]);
    }

    #[test]
    fn assets_cursor_roundtrip() {
        let timestamp = DateTime::parse_from_rfc3339("2026-01-02T03:04:05Z")
            .expect("valid timestamp")
            .with_timezone(&Utc);
        let id = Uuid::new_v4();

        let encoded = encode_assets_cursor(timestamp, id);
        let parsed = parse_assets_cursor(Some(&encoded)).expect("cursor should parse");

        assert_eq!(parsed.0, timestamp);
        assert_eq!(parsed.1, id);
    }

    #[test]
    fn parse_assets_cursor_returns_none_for_invalid_cursor() {
        assert!(parse_assets_cursor(Some("not-base64")).is_none());
    }
}
