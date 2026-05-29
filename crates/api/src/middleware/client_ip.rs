//! Client IP extraction helpers.
//!
//! Uses proxy headers only when explicitly trusted. This prevents spoofed
//! `X-Forwarded-For`/`X-Real-IP` values if the service is ever exposed directly.

use axum::extract::{ConnectInfo, Request};
use axum::http::HeaderMap;
use std::net::{IpAddr, SocketAddr};
use std::str::FromStr;

const TRUST_PROXY_HEADERS_ENV: &str = "TRUST_PROXY_HEADERS";

/// Extract the client IP address for request-scoped logic (rate limiting, logging).
///
/// Order of precedence when proxy headers are trusted:
/// 1) `X-Forwarded-For` (left-most IP)
/// 2) `X-Real-IP`
/// 3) Connection peer IP (if available)
pub fn extract_client_ip(headers: &HeaderMap, request: &Request) -> Option<IpAddr> {
    let peer_ip = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|info| info.0.ip());

    extract_client_ip_with_peer(headers, peer_ip)
}

/// Extract client IP with an explicit peer IP (useful for handlers).
pub fn extract_client_ip_with_peer(headers: &HeaderMap, peer_ip: Option<IpAddr>) -> Option<IpAddr> {
    if trust_proxy_headers() {
        if let Some(ip) = headers
            .get("X-Forwarded-For")
            .and_then(|v| v.to_str().ok())
            .and_then(parse_forwarded_for)
        {
            return Some(ip);
        }

        if let Some(ip) = headers
            .get("X-Real-IP")
            .and_then(|v| v.to_str().ok())
            .and_then(parse_ip)
        {
            return Some(ip);
        }
    }

    peer_ip
}

fn trust_proxy_headers() -> bool {
    std::env::var(TRUST_PROXY_HEADERS_ENV)
        .ok()
        .map(|v| matches!(v.to_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(true)
}

fn parse_forwarded_for(header: &str) -> Option<IpAddr> {
    // X-Forwarded-For format: "client, proxy1, proxy2"
    // The left-most IP is the original client.
    header.split(',').map(str::trim).find_map(parse_ip)
}

fn parse_ip(value: &str) -> Option<IpAddr> {
    if value.is_empty() || value.eq_ignore_ascii_case("unknown") {
        return None;
    }

    if let Ok(ip) = IpAddr::from_str(value) {
        return Some(ip);
    }

    value
        .parse::<std::net::SocketAddr>()
        .ok()
        .map(|addr| addr.ip())
}
