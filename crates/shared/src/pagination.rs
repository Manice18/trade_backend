use base64::{engine::general_purpose, Engine as _};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

// Cursor-based pagination for better performance at scale
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CursorPagination {
    pub cursor: Option<String>,
    pub limit: Option<usize>,
    pub direction: PaginationDirection,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub enum PaginationDirection {
    #[default]
    Forward,
    Backward,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaginatedResponse<T> {
    pub data: Vec<T>,
    pub pagination: PaginationInfo,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaginationInfo {
    pub has_next_page: bool,
    pub has_previous_page: bool,
    pub next_cursor: Option<String>,
    pub previous_cursor: Option<String>,
    pub total_count: Option<u64>, // Optional for performance
}

// Cursor types for different data models
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CursorType {
    Timestamp(DateTime<Utc>),
    Uuid(Uuid),
    Composite {
        timestamp: DateTime<Utc>,
        id: Uuid,
    },
}

impl CursorType {
    // Encode cursor to base64 string
    pub fn encode(&self) -> Result<String, String> {
        let json =
            serde_json::to_string(self).map_err(|e| format!("Failed to serialize cursor: {e}"))?;

        Ok(general_purpose::STANDARD.encode(json))
    }

    // Decode cursor from base64 string
    pub fn decode(cursor: &str) -> Result<Self, String> {
        let decoded = general_purpose::STANDARD
            .decode(cursor)
            .map_err(|e| format!("Failed to decode cursor: {e}"))?;

        let json = String::from_utf8(decoded)
            .map_err(|e| format!("Failed to parse cursor as UTF-8: {e}"))?;

        serde_json::from_str(&json).map_err(|e| format!("Failed to deserialize cursor: {e}"))
    }
}

// Pagination helpers
pub struct PaginationHelper;

impl PaginationHelper {
    // Create cursor for timestamp-based pagination (most common)
    pub fn create_timestamp_cursor(timestamp: DateTime<Utc>) -> String {
        CursorType::Timestamp(timestamp)
            .encode()
            .unwrap_or_default()
    }

    // Create cursor for composite pagination (timestamp + id for stable sorting)
    pub fn create_composite_cursor(timestamp: DateTime<Utc>, id: Uuid) -> String {
        CursorType::Composite { timestamp, id }
            .encode()
            .unwrap_or_default()
    }

    // Parse cursor and extract timestamp for SQL queries
    pub fn parse_timestamp_cursor(cursor: Option<String>) -> DateTime<Utc> {
        cursor
            .and_then(|c| CursorType::decode(&c).ok())
            .and_then(|cursor_type| match cursor_type {
                CursorType::Timestamp(ts) => Some(ts),
                CursorType::Composite { timestamp, .. } => Some(timestamp),
                _ => None,
            })
            .unwrap_or_else(Utc::now)
    }

    // Parse composite cursor
    pub fn parse_composite_cursor(cursor: Option<String>) -> Option<(DateTime<Utc>, Uuid)> {
        cursor
            .and_then(|c| CursorType::decode(&c).ok())
            .and_then(|cursor_type| match cursor_type {
                CursorType::Composite { timestamp, id } => Some((timestamp, id)),
                _ => None,
            })
    }

    // Validate and normalize limit
    pub fn normalize_limit(limit: Option<usize>, default: usize, max: usize) -> usize {
        limit.unwrap_or(default).min(max).max(1)
    }

    // Create pagination response
    pub fn create_response<T>(
        data: Vec<T>,
        requested_limit: usize,
        next_cursor: Option<String>,
        previous_cursor: Option<String>,
        total_count: Option<u64>,
    ) -> PaginatedResponse<T> {
        let has_next_page = data.len() >= requested_limit;
        let has_previous_page = previous_cursor.is_some();

        PaginatedResponse {
            data,
            pagination: PaginationInfo {
                has_next_page,
                has_previous_page,
                next_cursor,
                previous_cursor,
                total_count,
            },
        }
    }
}

// Specific pagination query builders

// User pagination query (for followers, following, etc.)
pub struct UserPaginationQuery {
    pub cursor: Option<String>,
    pub limit: usize,
    pub search_term: Option<String>,
}

impl UserPaginationQuery {
    pub fn new(cursor: Option<String>, limit: Option<usize>, search_term: Option<String>) -> Self {
        let limit = PaginationHelper::normalize_limit(limit, 20, 100);

        Self {
            cursor,
            limit,
            search_term,
        }
    }
}
