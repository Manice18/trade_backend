use axum::http::{header::AUTHORIZATION, HeaderMap};
use std::sync::OnceLock;
use uuid::Uuid;

static WS_ALLOW_QUERY_TOKEN: OnceLock<bool> = OnceLock::new();

fn parse_bool_env(value: &str) -> bool {
    let normalized = value.trim().to_ascii_lowercase();
    !(normalized == "false" || normalized == "0" || normalized == "off")
}

pub fn ws_allow_query_token() -> bool {
    *WS_ALLOW_QUERY_TOKEN.get_or_init(|| {
        std::env::var("WS_ALLOW_QUERY_TOKEN")
            .ok()
            .map(|value| parse_bool_env(&value))
            .unwrap_or(true)
    })
}

pub fn extract_bearer_token(headers: &HeaderMap) -> Option<&str> {
    let auth_header = headers.get(AUTHORIZATION)?.to_str().ok()?;
    auth_header
        .strip_prefix("Bearer ")
        .or_else(|| auth_header.strip_prefix("bearer "))
}

pub fn validate_jwt_token(token: &str, context: &str) -> Option<Uuid> {
    match user::auth::validate_jwt_token(token) {
        Ok(user_id_str) => match Uuid::parse_str(&user_id_str) {
            Ok(user_id) => Some(user_id),
            Err(e) => {
                tracing::warn!(error = %e, context = context, "Failed to parse user_id from JWT claims");
                None
            }
        },
        Err(e) => {
            tracing::warn!(error = %e, context = context, "Failed to validate JWT token");
            None
        }
    }
}

fn resolve_ws_user_id_with_policy(
    headers: &HeaderMap,
    query_token: Option<&str>,
    allow_query_token: bool,
) -> Option<Uuid> {
    if let Some(header_token) = extract_bearer_token(headers) {
        if let Some(user_id) = validate_jwt_token(header_token, "ws_header") {
            return Some(user_id);
        }
    }

    let query_token = query_token?;
    if !allow_query_token {
        tracing::warn!(
            auth_source = "query_param",
            ws_allow_query_token = allow_query_token,
            "Rejecting WebSocket query token because WS_ALLOW_QUERY_TOKEN=false"
        );
        return None;
    }

    tracing::warn!(
        auth_source = "query_param",
        ws_allow_query_token = allow_query_token,
        "WebSocket query token auth is deprecated; use Authorization header or auth message"
    );
    validate_jwt_token(query_token, "ws_query")
}

pub fn resolve_ws_user_id(headers: &HeaderMap, query_token: Option<&str>) -> Option<Uuid> {
    resolve_ws_user_id_with_policy(headers, query_token, ws_allow_query_token())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::{header::AUTHORIZATION, HeaderValue};
    use std::sync::Once;
    use uuid::Uuid;

    static JWT_ENV_INIT: Once = Once::new();

    fn setup_jwt_env() {
        JWT_ENV_INIT.call_once(|| {
            std::env::set_var(
                "JWT_SECRET",
                "test-jwt-secret-key-that-is-at-least-thirty-two-bytes",
            );
        });
    }

    #[test]
    fn valid_header_token_wins_over_query_token() {
        setup_jwt_env();
        let header_user_id = Uuid::new_v4();
        let query_user_id = Uuid::new_v4();
        let header_token = user::auth::create_jwt_token(&header_user_id.to_string()).unwrap();
        let query_token = user::auth::create_jwt_token(&query_user_id.to_string()).unwrap();

        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {header_token}")).unwrap(),
        );

        let resolved = resolve_ws_user_id_with_policy(&headers, Some(&query_token), true);
        assert_eq!(resolved, Some(header_user_id));
    }

    #[test]
    fn query_token_accepted_when_enabled() {
        setup_jwt_env();
        let user_id = Uuid::new_v4();
        let query_token = user::auth::create_jwt_token(&user_id.to_string()).unwrap();
        let headers = HeaderMap::new();

        let resolved = resolve_ws_user_id_with_policy(&headers, Some(&query_token), true);
        assert_eq!(resolved, Some(user_id));
    }

    #[test]
    fn query_token_rejected_when_disabled() {
        setup_jwt_env();
        let user_id = Uuid::new_v4();
        let query_token = user::auth::create_jwt_token(&user_id.to_string()).unwrap();
        let headers = HeaderMap::new();

        let resolved = resolve_ws_user_id_with_policy(&headers, Some(&query_token), false);
        assert_eq!(resolved, None);
    }
}
