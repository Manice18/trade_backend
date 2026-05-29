use reqwest::Client;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::env;
use thiserror::Error;
use yup_oauth2::{read_service_account_key, ServiceAccountAuthenticator};

/// Lightweight Firebase Cloud Messaging v1 client.
///
/// Uses service account JSON from FIREBASE_SERVICE_ACCOUNT_JSON when available,
/// otherwise falls back to GOOGLE_APPLICATION_CREDENTIALS path for local/dev.
#[derive(Clone)]
pub struct FirebasePushService {
    http_client: Client,
    credentials_json: Option<String>,
    credentials_path: Option<String>,
    project_id: String,
}

#[derive(Debug, Error)]
pub enum FirebasePushError {
    #[error("{0}")]
    Configuration(String),
    #[error("Failed to acquire Firebase access token: {0}")]
    Auth(String),
    #[error("Failed to send request to Firebase: {0}")]
    Transport(String),
    #[error(
        "FCM responded with status {status_code}{status_suffix}{error_code_suffix}: {message}"
    )]
    FcmResponse {
        status_code: u16,
        status_suffix: String,
        error_code_suffix: String,
        status: Option<String>,
        error_code: Option<String>,
        message: String,
        body: String,
    },
}

impl FirebasePushError {
    pub fn is_retryable(&self) -> bool {
        !self.is_permanent_device_error()
    }

    pub fn is_permanent_device_error(&self) -> bool {
        match self {
            Self::FcmResponse {
                status_code,
                status,
                error_code,
                message,
                ..
            } => {
                if matches!(error_code.as_deref(), Some("UNREGISTERED")) {
                    return true;
                }

                if matches!(status.as_deref(), Some("NOT_FOUND")) {
                    return true;
                }

                if !matches!(status.as_deref(), Some("INVALID_ARGUMENT")) {
                    return false;
                }

                *status_code == 400 && {
                    let message = message.to_ascii_lowercase();
                    message.contains("registration token")
                        || message.contains("not a valid fcm registration token")
                        || message.contains("invalid registration token")
                }
            }
            _ => false,
        }
    }
}

#[derive(Debug, Deserialize)]
struct GoogleErrorEnvelope {
    error: GoogleErrorBody,
}

#[derive(Debug, Deserialize)]
struct GoogleErrorBody {
    code: Option<u16>,
    message: Option<String>,
    status: Option<String>,
    #[serde(default)]
    details: Vec<Value>,
}

impl FirebasePushService {
    pub fn from_env() -> Result<Self, FirebasePushError> {
        let credentials_json = env::var("FIREBASE_SERVICE_ACCOUNT_JSON")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        let credentials_path = env::var("GOOGLE_APPLICATION_CREDENTIALS")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        if credentials_json.is_none() && credentials_path.is_none() {
            return Err(FirebasePushError::Configuration(
                "Either FIREBASE_SERVICE_ACCOUNT_JSON or GOOGLE_APPLICATION_CREDENTIALS must be set"
                    .to_string(),
            ));
        }

        let project_id = env::var("FIREBASE_PROJECT_ID").map_err(|_| {
            FirebasePushError::Configuration("FIREBASE_PROJECT_ID must be set".into())
        })?;

        Ok(Self {
            http_client: Client::new(),
            credentials_json,
            credentials_path,
            project_id,
        })
    }

    async fn get_access_token(&self) -> Result<String, FirebasePushError> {
        let scopes = &["https://www.googleapis.com/auth/firebase.messaging"];
        let service_account_key = if let Some(credentials_json) = &self.credentials_json {
            serde_json::from_str(credentials_json).map_err(|e| {
                FirebasePushError::Configuration(format!(
                    "Failed to parse FIREBASE_SERVICE_ACCOUNT_JSON: {e}"
                ))
            })?
        } else {
            let credentials_path =
                self.credentials_path.as_ref().ok_or_else(|| {
                    FirebasePushError::Configuration(
                    "GOOGLE_APPLICATION_CREDENTIALS must be set when FIREBASE_SERVICE_ACCOUNT_JSON is not provided"
                        .to_string(),
                )
                })?;
            read_service_account_key(credentials_path)
                .await
                .map_err(|e| FirebasePushError::Auth(e.to_string()))?
        };
        let auth = ServiceAccountAuthenticator::builder(service_account_key)
            .build()
            .await
            .map_err(|e| FirebasePushError::Auth(e.to_string()))?;
        let token = auth
            .token(scopes)
            .await
            .map_err(|e| FirebasePushError::Auth(e.to_string()))?;
        let token_str = token.token().ok_or_else(|| {
            FirebasePushError::Auth("Missing access token string in OAuth2 response".into())
        })?;
        Ok(token_str.to_owned())
    }

    /// Send a notification to a single device token.
    ///
    /// `data` is optional custom key/value payload for the client app.
    pub async fn send_to_token(
        &self,
        device_token: &str,
        title: &str,
        body: &str,
        image_url: Option<&str>,
        data: Option<&serde_json::Value>,
        high_priority: bool,
    ) -> Result<(), FirebasePushError> {
        let url = format!(
            "https://fcm.googleapis.com/v1/projects/{}/messages:send",
            self.project_id
        );

        let message =
            build_message_payload(device_token, title, body, image_url, data, high_priority);
        let fcm_body = json!({ "message": message });

        let access_token = self.get_access_token().await?;
        let bearer = format!("Bearer {}", access_token);

        let res = self
            .http_client
            .post(url)
            .header("Authorization", bearer)
            .header("Content-Type", "application/json")
            .json(&fcm_body)
            .send()
            .await
            .map_err(|e| FirebasePushError::Transport(e.to_string()))?;

        if !res.status().is_success() {
            let status = res.status();
            let body_text = res.text().await.unwrap_or_default();
            return Err(parse_fcm_response_error(status.as_u16(), &body_text));
        }

        Ok(())
    }
}

fn firebase_data_value(value: &Value) -> String {
    match value {
        Value::String(string) => string.clone(),
        _ => value.to_string(),
    }
}

fn build_message_payload(
    device_token: &str,
    title: &str,
    body: &str,
    image_url: Option<&str>,
    data: Option<&serde_json::Value>,
    high_priority: bool,
) -> Value {
    let mut notification = Map::new();
    notification.insert("title".to_string(), Value::String(title.to_string()));
    notification.insert("body".to_string(), Value::String(body.to_string()));
    if let Some(image_url) = image_url {
        notification.insert("image".to_string(), Value::String(image_url.to_string()));
    }

    let mut message = Map::new();
    message.insert("token".to_string(), Value::String(device_token.to_string()));
    message.insert("notification".to_string(), Value::Object(notification));

    if let Some(data_payload) = data {
        if !data_payload.is_null() {
            if let Some(map) = data_payload.as_object() {
                let mut data_map = Map::new();
                for (k, v) in map {
                    data_map.insert(k.clone(), Value::String(firebase_data_value(v)));
                }
                message.insert("data".to_string(), Value::Object(data_map));
            }
        }
    }

    if high_priority || image_url.is_some() {
        let mut android = Map::new();
        if high_priority {
            android.insert("priority".to_string(), Value::String("HIGH".to_string()));
        }
        if let Some(image_url) = image_url {
            android.insert(
                "notification".to_string(),
                json!({
                    "image": image_url,
                }),
            );
        }
        message.insert("android".to_string(), Value::Object(android));
    }

    if let Some(image_url) = image_url {
        message.insert(
            "apns".to_string(),
            json!({
                "payload": {
                    "aps": {
                        "mutable-content": 1
                    }
                },
                "fcm_options": {
                    "image": image_url
                }
            }),
        );
    }

    Value::Object(message)
}

fn parse_fcm_response_error(status_code: u16, body_text: &str) -> FirebasePushError {
    let parsed = serde_json::from_str::<GoogleErrorEnvelope>(body_text).ok();
    let status = parsed
        .as_ref()
        .and_then(|payload| payload.error.status.clone());
    let error_code = parsed.as_ref().and_then(|payload| {
        payload.error.details.iter().find_map(|detail| {
            detail
                .get("errorCode")
                .and_then(Value::as_str)
                .map(|value| value.to_string())
        })
    });
    let message = parsed
        .as_ref()
        .and_then(|payload| payload.error.message.clone())
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| body_text.to_string());
    let effective_status_code = parsed
        .as_ref()
        .and_then(|payload| payload.error.code)
        .unwrap_or(status_code);
    let status_suffix = status
        .as_ref()
        .map(|value| format!(" ({value})"))
        .unwrap_or_default();
    let error_code_suffix = error_code
        .as_ref()
        .map(|value| format!(" [{value}]"))
        .unwrap_or_default();

    FirebasePushError::FcmResponse {
        status_code: effective_status_code,
        status_suffix,
        error_code_suffix,
        status,
        error_code,
        message,
        body: body_text.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        build_message_payload, firebase_data_value, parse_fcm_response_error, FirebasePushError,
    };
    use serde_json::json;

    #[test]
    fn firebase_data_value_keeps_plain_strings_unquoted() {
        assert_eq!(firebase_data_value(&json!("hello")), "hello");
        assert_eq!(firebase_data_value(&json!(42)), "42");
    }

    #[test]
    fn unregistered_tokens_are_classified_as_permanent_device_failures() {
        let error = parse_fcm_response_error(
            404,
            r#"{
                "error": {
                    "code": 404,
                    "message": "Requested entity was not found.",
                    "status": "NOT_FOUND",
                    "details": [
                        {
                            "@type": "type.googleapis.com/google.firebase.fcm.v1.FcmError",
                            "errorCode": "UNREGISTERED"
                        }
                    ]
                }
            }"#,
        );

        assert!(error.is_permanent_device_error());
        assert!(!error.is_retryable());
    }

    #[test]
    fn server_errors_remain_retryable() {
        let error = parse_fcm_response_error(
            500,
            r#"{
                "error": {
                    "code": 500,
                    "message": "Internal error encountered.",
                    "status": "INTERNAL"
                }
            }"#,
        );

        assert!(!error.is_permanent_device_error());
        assert!(error.is_retryable());
    }

    #[test]
    fn invalid_argument_is_only_terminal_for_token_issues() {
        let invalid_token = parse_fcm_response_error(
            400,
            r#"{
                "error": {
                    "code": 400,
                    "message": "The registration token is not a valid FCM registration token",
                    "status": "INVALID_ARGUMENT"
                }
            }"#,
        );
        let malformed_payload = parse_fcm_response_error(
            400,
            r#"{
                "error": {
                    "code": 400,
                    "message": "Request contains an invalid argument.",
                    "status": "INVALID_ARGUMENT"
                }
            }"#,
        );

        assert!(invalid_token.is_permanent_device_error());
        assert!(!malformed_payload.is_permanent_device_error());
        assert!(malformed_payload.is_retryable());
    }

    #[test]
    fn configuration_errors_are_not_misclassified_as_device_failures() {
        let error = FirebasePushError::Configuration("missing credentials".into());

        assert!(!error.is_permanent_device_error());
        assert!(error.is_retryable());
    }

    #[test]
    fn build_message_payload_omits_image_fields_when_not_provided() {
        let payload = build_message_payload(
            "device-token",
            "Launch",
            "Body",
            None,
            Some(&json!({ "stream_id": "abc" })),
            true,
        );

        assert_eq!(payload["token"], "device-token");
        assert_eq!(payload["notification"]["title"], "Launch");
        assert_eq!(payload["notification"]["body"], "Body");
        assert_eq!(payload["notification"].get("image"), None);
        assert_eq!(payload["android"]["priority"], "HIGH");
        assert!(payload.get("apns").is_none());
        assert_eq!(payload["data"]["stream_id"], "abc");
    }

    #[test]
    fn build_message_payload_includes_image_fields_when_present() {
        let payload = build_message_payload(
            "device-token",
            "Launch",
            "Body",
            Some("https://cdn.example.com/push.png"),
            None,
            false,
        );

        assert_eq!(
            payload["notification"]["image"],
            "https://cdn.example.com/push.png"
        );
        assert_eq!(
            payload["android"]["notification"]["image"],
            "https://cdn.example.com/push.png"
        );
        assert_eq!(payload["apns"]["payload"]["aps"]["mutable-content"], 1);
        assert_eq!(
            payload["apns"]["fcm_options"]["image"],
            "https://cdn.example.com/push.png"
        );
        assert!(payload["android"].get("priority").is_none());
    }
}
