use axum::{
    extract::Query,
    extract::State,
    http::header,
    response::{IntoResponse, Json},
};
use serde::{Deserialize, Serialize};
use shared::{AppError, Result};
use utoipa::ToSchema;

use crate::state::AppState;
use db::{AssetFileQueries, AssetFileRecord};

const ASSETS_API_CACHE_CONTROL: &str =
    "public, max-age=60, s-maxage=60, stale-while-revalidate=300";
const DEFAULT_PAGE: u32 = 1;
const DEFAULT_PAGE_SIZE: u32 = 100;
const MAX_PAGE_SIZE: u32 = 500;

#[derive(Debug, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ListAssetsQuery {
    /// Optional asset type filter (for example: gifts)
    pub asset_type: Option<String>,
    /// 1-based page number
    pub page: Option<u32>,
    /// Number of records per page (max 500)
    pub page_size: Option<u32>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetFileLink {
    pub path: String,
    pub size_bytes: i64,
    pub content_type: String,
    pub url: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetTypeLinks {
    pub asset_type: String,
    pub files: Vec<AssetFileLink>,
    pub file_count: i64,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ListAssetsData {
    pub assets: Vec<AssetTypeLinks>,
    pub pagination: AssetsPagination,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ListAssetsResponse {
    pub success: bool,
    pub data: ListAssetsData,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetsPagination {
    pub page: u32,
    pub page_size: u32,
    pub total_items: i64,
    pub total_pages: u32,
    pub has_next_page: bool,
}

#[utoipa::path(
    get,
    path = "/api/v1/assets",
    params(
        ("assetType" = Option<String>, Query, description = "Optional asset type filter"),
        ("page" = Option<u32>, Query, description = "1-based page number (default: 1)"),
        ("pageSize" = Option<u32>, Query, description = "Page size between 1 and 500 (default: 100)")
    ),
    responses(
        (status = 200, description = "Assets fetched successfully", body = ListAssetsResponse),
        (status = 400, description = "Invalid pagination query"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Assets"
)]
pub async fn list_assets(
    State(state): State<AppState>,
    Query(query): Query<ListAssetsQuery>,
) -> Result<impl IntoResponse> {
    let pagination = parse_pagination(&query)?;
    let asset_type_filter = query
        .asset_type
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let offset = ((pagination.page - 1) as i64) * pagination.page_size as i64;

    let queries = AssetFileQueries::new(state.db_manager.clone());
    let total_items = queries
        .count_active(asset_type_filter)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to count assets from database: {e}")))?;
    let rows = queries
        .list_active_paginated(asset_type_filter, pagination.page_size as i64, offset)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to load assets from database: {e}")))?;
    let total_pages = if total_items == 0 {
        0
    } else {
        ((total_items + pagination.page_size as i64 - 1) / pagination.page_size as i64) as u32
    };

    let response = ListAssetsResponse {
        success: true,
        data: ListAssetsData {
            assets: group_assets(rows),
            pagination: AssetsPagination {
                page: pagination.page,
                page_size: pagination.page_size,
                total_items,
                total_pages,
                has_next_page: (offset + pagination.page_size as i64) < total_items,
            },
        },
    };

    Ok((
        [(header::CACHE_CONTROL, ASSETS_API_CACHE_CONTROL)],
        Json(response),
    ))
}

fn group_assets(rows: Vec<AssetFileRecord>) -> Vec<AssetTypeLinks> {
    let mut groups = Vec::new();
    let mut current_asset_type: Option<String> = None;
    let mut current_files: Vec<AssetFileLink> = Vec::new();

    for row in rows {
        let row_asset_type = row.asset_type;
        if current_asset_type.as_ref() != Some(&row_asset_type) {
            if let Some(asset_type) = current_asset_type.take() {
                groups.push(AssetTypeLinks {
                    asset_type,
                    file_count: current_files.len() as i64,
                    files: std::mem::take(&mut current_files),
                });
            }
            current_asset_type = Some(row_asset_type.clone());
        }

        current_files.push(AssetFileLink {
            path: row.relative_path,
            size_bytes: row.size_bytes,
            content_type: row.content_type,
            url: row.cdn_url,
        });
    }

    if let Some(asset_type) = current_asset_type.take() {
        groups.push(AssetTypeLinks {
            asset_type,
            file_count: current_files.len() as i64,
            files: current_files,
        });
    }

    groups
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PaginationRequest {
    page: u32,
    page_size: u32,
}

fn parse_pagination(query: &ListAssetsQuery) -> Result<PaginationRequest> {
    let page = query.page.unwrap_or(DEFAULT_PAGE);
    let page_size = query.page_size.unwrap_or(DEFAULT_PAGE_SIZE);

    if page == 0 {
        return Err(AppError::Validation(
            "`page` must be greater than or equal to 1".to_string(),
        ));
    }

    if page_size == 0 || page_size > MAX_PAGE_SIZE {
        return Err(AppError::Validation(format!(
            "`pageSize` must be between 1 and {MAX_PAGE_SIZE}"
        )));
    }

    Ok(PaginationRequest { page, page_size })
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use uuid::Uuid;

    fn record(asset_type: &str, path: &str, url: &str) -> AssetFileRecord {
        let now = Utc::now();
        AssetFileRecord {
            id: Uuid::new_v4(),
            asset_type: asset_type.to_string(),
            relative_path: path.to_string(),
            s3_key: format!("assets/{asset_type}/{path}"),
            cdn_url: url.to_string(),
            content_type: "application/json".to_string(),
            size_bytes: 123,
            is_active: true,
            imported_at: now,
            created_at: now,
            updated_at: now,
        }
    }

    #[test]
    fn group_assets_returns_empty_for_empty_rows() {
        let grouped = group_assets(vec![]);
        assert!(grouped.is_empty());
    }

    #[test]
    fn group_assets_groups_rows_by_asset_type() {
        let rows = vec![
            record("gifts", "a.json", "https://cdn/a"),
            record("gifts", "b.json", "https://cdn/b"),
            record("stickers", "x.png", "https://cdn/x"),
        ];

        let grouped = group_assets(rows);
        assert_eq!(grouped.len(), 2);

        assert_eq!(grouped[0].asset_type, "gifts");
        assert_eq!(grouped[0].file_count, 2);
        assert_eq!(grouped[0].files[0].path, "a.json");
        assert_eq!(grouped[0].files[1].path, "b.json");

        assert_eq!(grouped[1].asset_type, "stickers");
        assert_eq!(grouped[1].file_count, 1);
        assert_eq!(grouped[1].files[0].path, "x.png");
    }

    #[test]
    fn cache_control_constant_is_24_hours() {
        assert_eq!(
            ASSETS_API_CACHE_CONTROL,
            "public, max-age=60, s-maxage=60, stale-while-revalidate=300"
        );
    }

    #[test]
    fn parse_pagination_uses_defaults() {
        let query = ListAssetsQuery {
            asset_type: None,
            page: None,
            page_size: None,
        };
        let pagination = parse_pagination(&query).unwrap();
        assert_eq!(
            pagination,
            PaginationRequest {
                page: DEFAULT_PAGE,
                page_size: DEFAULT_PAGE_SIZE
            }
        );
    }

    #[test]
    fn parse_pagination_rejects_invalid_values() {
        let zero_page = ListAssetsQuery {
            asset_type: None,
            page: Some(0),
            page_size: Some(10),
        };
        assert!(parse_pagination(&zero_page).is_err());

        let too_large_page_size = ListAssetsQuery {
            asset_type: None,
            page: Some(1),
            page_size: Some(MAX_PAGE_SIZE + 1),
        };
        assert!(parse_pagination(&too_large_page_size).is_err());
    }
}
