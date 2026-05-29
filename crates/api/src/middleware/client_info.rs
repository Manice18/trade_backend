//! Client information extraction middleware.
//!
//! Extracts client platform and version information from HTTP headers
//! for analytics, feature flags, and client-specific behavior.

use axum::{extract::Request, http::HeaderMap, middleware::Next, response::Response};

/// Header name for client platform (ios, android, web, desktop)
pub const CLIENT_PLATFORM_HEADER: &str = "X-Client-Platform";
/// Header name for client app version (e.g., "1.2.3")
pub const CLIENT_APP_VERSION_HEADER: &str = "X-App-Version";

/// Supported client platforms
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientPlatform {
    Ios,
    Android,
    Web,
    Desktop,
    Unknown(String),
}

impl ClientPlatform {
    /// Parse platform from header value
    pub fn from_header(value: &str) -> Self {
        match value.to_lowercase().as_str() {
            "ios" => Self::Ios,
            "android" => Self::Android,
            "web" => Self::Web,
            "desktop" => Self::Desktop,
            other => Self::Unknown(other.to_string()),
        }
    }

    /// Check if this is a mobile platform
    #[allow(dead_code)]
    pub fn is_mobile(&self) -> bool {
        matches!(self, Self::Ios | Self::Android)
    }

    /// Check if this is a desktop platform
    #[allow(dead_code)]
    pub fn is_desktop(&self) -> bool {
        matches!(self, Self::Desktop)
    }

    /// Get the platform as a string for logging/metrics
    pub fn as_str(&self) -> &str {
        match self {
            Self::Ios => "ios",
            Self::Android => "android",
            Self::Web => "web",
            Self::Desktop => "desktop",
            Self::Unknown(s) => s.as_str(),
        }
    }
}

/// Client information extracted from request headers.
///
/// Available as an extension in handlers via `Extension<ClientInfo>`.
#[derive(Debug, Clone, Default)]
pub struct ClientInfo {
    /// Client platform (ios, android, web, desktop)
    pub platform: Option<ClientPlatform>,
    /// Client app version string (e.g., "1.2.3")
    pub app_version: Option<String>,
}

impl ClientInfo {
    /// Extract client info from request headers
    pub fn from_headers(headers: &HeaderMap) -> Self {
        let platform = headers
            .get(CLIENT_PLATFORM_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(ClientPlatform::from_header);

        let app_version = headers
            .get(CLIENT_APP_VERSION_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(String::from);

        Self {
            platform,
            app_version,
        }
    }

    /// Check if the client is a mobile platform
    #[allow(dead_code)]
    pub fn is_mobile(&self) -> bool {
        self.platform
            .as_ref()
            .map(|p| p.is_mobile())
            .unwrap_or(false)
    }

    /// Check if the client is a desktop platform
    #[allow(dead_code)]
    pub fn is_desktop(&self) -> bool {
        self.platform
            .as_ref()
            .map(|p| p.is_desktop())
            .unwrap_or(false)
    }

    /// Get platform string for logging/metrics, returns "unknown" if not set
    #[allow(dead_code)]
    pub fn platform_str(&self) -> &str {
        self.platform
            .as_ref()
            .map(|p| p.as_str())
            .unwrap_or("unknown")
    }
}

/// Middleware that extracts client information from headers and adds it as an extension.
///
/// # Usage
///
/// Add to your router:
/// ```rust
/// use axum::{Router, middleware};
/// use crate::middleware::client_info::client_info_middleware;
///
/// let app = Router::new()
///     .layer(middleware::from_fn(client_info_middleware));
/// ```
///
/// Access in handlers:
/// ```rust
/// use axum::Extension;
/// use crate::middleware::client_info::ClientInfo;
///
/// async fn handler(Extension(client_info): Extension<ClientInfo>) {
///     if client_info.is_mobile() {
///         // Mobile-specific logic
///     }
/// }
/// ```
pub async fn client_info_middleware(mut request: Request, next: Next) -> Response {
    let client_info = ClientInfo::from_headers(request.headers());

    // Log client info for observability
    if let Some(ref platform) = client_info.platform {
        tracing::debug!(
            platform = platform.as_str(),
            app_version = client_info.app_version.as_deref().unwrap_or("unknown"),
            "Client info extracted"
        );
    }

    request.extensions_mut().insert(client_info);
    next.run(request).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn test_client_platform_from_header() {
        assert_eq!(ClientPlatform::from_header("ios"), ClientPlatform::Ios);
        assert_eq!(ClientPlatform::from_header("IOS"), ClientPlatform::Ios);
        assert_eq!(
            ClientPlatform::from_header("android"),
            ClientPlatform::Android
        );
        assert_eq!(ClientPlatform::from_header("web"), ClientPlatform::Web);
        assert_eq!(
            ClientPlatform::from_header("desktop"),
            ClientPlatform::Desktop
        );
        assert_eq!(
            ClientPlatform::from_header("other"),
            ClientPlatform::Unknown("other".to_string())
        );
    }

    #[test]
    fn test_client_platform_is_mobile() {
        assert!(ClientPlatform::Ios.is_mobile());
        assert!(ClientPlatform::Android.is_mobile());
        assert!(!ClientPlatform::Web.is_mobile());
        assert!(!ClientPlatform::Desktop.is_mobile());
    }

    #[test]
    fn test_client_info_from_headers() {
        let mut headers = HeaderMap::new();
        headers.insert(CLIENT_PLATFORM_HEADER, HeaderValue::from_static("ios"));
        headers.insert(CLIENT_APP_VERSION_HEADER, HeaderValue::from_static("1.2.3"));

        let info = ClientInfo::from_headers(&headers);
        assert_eq!(info.platform, Some(ClientPlatform::Ios));
        assert_eq!(info.app_version, Some("1.2.3".to_string()));
        assert!(info.is_mobile());
    }

    #[test]
    fn test_client_info_empty_headers() {
        let headers = HeaderMap::new();
        let info = ClientInfo::from_headers(&headers);
        assert!(info.platform.is_none());
        assert!(info.app_version.is_none());
        assert!(!info.is_mobile());
    }
}
