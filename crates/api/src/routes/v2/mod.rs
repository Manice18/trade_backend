//! API v2 routing module

pub mod chart;
pub mod trading;

use axum::Router;

use crate::state::AppState;

pub fn create_v2_router() -> Router<AppState> {
    Router::new()
        .nest("/trade", trading::routes())
        .nest("/chart", chart::routes())
}
