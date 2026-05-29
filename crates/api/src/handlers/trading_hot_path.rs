use axum::{
    extract::{Query, State},
    response::Json,
};
use serde::Deserialize;
use shared::Result;
use utoipa::ToSchema;

use crate::middleware::TradingUser;
use crate::services::trading_hot_path::{
    DelegatedTradingSession, TradingHotPathService, TradingSessionCreateRequest,
    TradingSessionRefreshRequest,
};
use crate::state::AppState;

#[derive(Debug, Deserialize)]
pub struct TradingSessionQuery {
    #[serde(default)]
    pub session_id: Option<String>,
}

#[derive(Debug, serde::Serialize, ToSchema)]
pub struct RevokeTradingSessionResponse {
    pub revoked: bool,
}

#[utoipa::path(
    post,
    path = "/api/v2/trade/session",
    request_body = TradingSessionCreateRequest,
    responses(
        (status = 200, description = "Delegated trading session created", body = DelegatedTradingSession),
        (status = 403, description = "Trading requires a server wallet"),
        (status = 503, description = "Hot trading sessions are disabled")
    ),
    tag = "TradingV2",
    security(("bearer_auth" = []))
)]
pub async fn create_hot_trading_session(
    user: TradingUser,
    State(state): State<AppState>,
    Json(request): Json<TradingSessionCreateRequest>,
) -> Result<Json<DelegatedTradingSession>> {
    let service = TradingHotPathService::new(state);
    let session = service.create_session(&user, request).await?;
    Ok(Json(session))
}

#[utoipa::path(
    get,
    path = "/api/v2/trade/session",
    responses(
        (status = 200, description = "Active delegated trading session, if one exists", body = Option<DelegatedTradingSession>),
        (status = 403, description = "Trading requires a server wallet")
    ),
    tag = "TradingV2",
    security(("bearer_auth" = []))
)]
pub async fn get_hot_trading_session(
    user: TradingUser,
    State(state): State<AppState>,
) -> Result<Json<Option<DelegatedTradingSession>>> {
    let service = TradingHotPathService::new(state);
    let session = service.get_active_session(&user).await?;
    Ok(Json(session))
}

#[utoipa::path(
    post,
    path = "/api/v2/trade/session/refresh",
    request_body = TradingSessionRefreshRequest,
    responses(
        (status = 200, description = "Delegated trading session refreshed", body = DelegatedTradingSession),
        (status = 403, description = "Trading requires a server wallet"),
        (status = 404, description = "Hot trading session not found")
    ),
    tag = "TradingV2",
    security(("bearer_auth" = []))
)]
pub async fn refresh_hot_trading_session(
    user: TradingUser,
    State(state): State<AppState>,
    Json(request): Json<TradingSessionRefreshRequest>,
) -> Result<Json<DelegatedTradingSession>> {
    let service = TradingHotPathService::new(state);
    let session = service.refresh_session(&user, request).await?;
    Ok(Json(session))
}

#[utoipa::path(
    delete,
    path = "/api/v2/trade/session",
    params(
        ("session_id" = Option<String>, Query, description = "Optional session ID to revoke; defaults to the current active session")
    ),
    responses(
        (status = 200, description = "Delegated trading session revoked", body = RevokeTradingSessionResponse),
        (status = 403, description = "Trading requires a server wallet")
    ),
    tag = "TradingV2",
    security(("bearer_auth" = []))
)]
pub async fn revoke_hot_trading_session(
    user: TradingUser,
    State(state): State<AppState>,
    query: Query<TradingSessionQuery>,
) -> Result<Json<RevokeTradingSessionResponse>> {
    let service = TradingHotPathService::new(state);
    service
        .revoke_session(&user, query.session_id.clone())
        .await?;
    Ok(Json(RevokeTradingSessionResponse { revoked: true }))
}
