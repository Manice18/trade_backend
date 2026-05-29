use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// Supported platforms for PIN functionality
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum Platform {
    Ios,
    Android,
    Web,
}

impl Platform {
    pub fn is_mobile(&self) -> bool {
        matches!(self, Platform::Ios | Platform::Android)
    }

    pub fn from_header(value: &str) -> Option<Self> {
        match value.to_lowercase().as_str() {
            "ios" => Some(Platform::Ios),
            "android" => Some(Platform::Android),
            "web" => Some(Platform::Web),
            _ => None,
        }
    }
}

// ============================================================================
// Request Types
// ============================================================================

/// Request to set up a new PIN
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct PinSetupRequest {
    /// The PIN to set (4-6 digits)
    pub pin: String,
    /// Confirmation of the PIN (must match)
    pub confirm_pin: String,
}

/// Request to verify PIN on app launch
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct PinVerifyRequest {
    /// The PIN to verify
    pub pin: String,
}

// ============================================================================
// Response Types
// ============================================================================

/// Response for PIN status check
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct PinStatusResponse {
    /// Whether user has a PIN set for this device
    pub has_pin: bool,
    /// Whether device is locked due to too many failed attempts
    pub is_locked: bool,
    /// Number of failed attempts (resets on success)
    pub failed_attempts: i32,
    /// Last successful PIN verification timestamp
    pub last_verified_at: Option<DateTime<Utc>>,
}

/// Response for successful PIN operations
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct PinSuccessResponse {
    pub success: bool,
    pub message: String,
    /// Timestamp of verification (only for verify endpoint)
    pub verified_at: Option<DateTime<Utc>>,
}

/// Response for failed PIN verification
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct PinFailureResponse {
    pub success: bool,
    pub error: String,
    /// Remaining attempts before lockout
    pub remaining_attempts: i32,
    pub message: String,
}

/// Response for locked device
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct PinLockedResponse {
    pub success: bool,
    pub error: String,
    pub message: String,
    /// Indicates forgot PIN flow is required
    pub reset_required: bool,
}

// ============================================================================
// Validation
// ============================================================================

/// PIN validation result
#[derive(Debug)]
pub enum PinValidationError {
    TooShort,
    TooLong,
    NotNumeric,
    Mismatch,
}

impl std::fmt::Display for PinValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PinValidationError::TooShort => write!(f, "PIN must be at least 4 digits"),
            PinValidationError::TooLong => write!(f, "PIN must be at most 6 digits"),
            PinValidationError::NotNumeric => write!(f, "PIN must contain only digits"),
            PinValidationError::Mismatch => write!(f, "PINs do not match"),
        }
    }
}

/// Validate PIN format (4-6 digits)
pub fn validate_pin(pin: &str) -> Result<(), PinValidationError> {
    if pin.len() < 4 {
        return Err(PinValidationError::TooShort);
    }
    if pin.len() > 6 {
        return Err(PinValidationError::TooLong);
    }
    if !pin.chars().all(|c| c.is_ascii_digit()) {
        return Err(PinValidationError::NotNumeric);
    }
    Ok(())
}

/// Validate PIN and confirmation match
pub fn validate_pin_with_confirmation(pin: &str, confirm: &str) -> Result<(), PinValidationError> {
    validate_pin(pin)?;
    if pin != confirm {
        return Err(PinValidationError::Mismatch);
    }
    Ok(())
}

// ============================================================================
// Error Codes
// ============================================================================

/// PIN-specific error codes for mobile clients
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub enum PinErrorCode {
    /// No PIN set for this device
    PinNotSet,
    /// PIN already exists for this device
    PinAlreadyExists,
    /// Invalid PIN (wrong PIN entered)
    InvalidPin,
    /// Device is locked due to too many failures
    DeviceLocked,
    /// PIN format invalid (not 4-6 digits)
    InvalidPinFormat,
    /// PIN confirmation doesn't match
    PinMismatch,
    /// Platform is not mobile (desktop can't use PIN)
    PlatformNotMobile,
    /// X-Device-Id header is missing
    MissingDeviceId,
}

impl PinErrorCode {
    pub fn as_str(&self) -> &'static str {
        match self {
            PinErrorCode::PinNotSet => "PIN_NOT_SET",
            PinErrorCode::PinAlreadyExists => "PIN_ALREADY_EXISTS",
            PinErrorCode::InvalidPin => "INVALID_PIN",
            PinErrorCode::DeviceLocked => "DEVICE_LOCKED",
            PinErrorCode::InvalidPinFormat => "INVALID_PIN_FORMAT",
            PinErrorCode::PinMismatch => "PIN_MISMATCH",
            PinErrorCode::PlatformNotMobile => "PLATFORM_NOT_MOBILE",
            PinErrorCode::MissingDeviceId => "MISSING_DEVICE_ID",
        }
    }

    pub fn http_status(&self) -> u16 {
        match self {
            PinErrorCode::PinNotSet => 404,
            PinErrorCode::PinAlreadyExists => 409,
            PinErrorCode::InvalidPin => 401,
            PinErrorCode::DeviceLocked => 423,
            PinErrorCode::InvalidPinFormat => 400,
            PinErrorCode::PinMismatch => 400,
            PinErrorCode::PlatformNotMobile => 400,
            PinErrorCode::MissingDeviceId => 400,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validate_pin_valid() {
        assert!(validate_pin("1234").is_ok());
        assert!(validate_pin("12345").is_ok());
        assert!(validate_pin("123456").is_ok());
    }

    #[test]
    fn test_validate_pin_too_short() {
        assert!(matches!(
            validate_pin("123"),
            Err(PinValidationError::TooShort)
        ));
    }

    #[test]
    fn test_validate_pin_too_long() {
        assert!(matches!(
            validate_pin("1234567"),
            Err(PinValidationError::TooLong)
        ));
    }

    #[test]
    fn test_validate_pin_not_numeric() {
        assert!(matches!(
            validate_pin("12a4"),
            Err(PinValidationError::NotNumeric)
        ));
        assert!(matches!(
            validate_pin("abcd"),
            Err(PinValidationError::NotNumeric)
        ));
    }

    #[test]
    fn test_validate_pin_with_confirmation() {
        assert!(validate_pin_with_confirmation("1234", "1234").is_ok());
        assert!(matches!(
            validate_pin_with_confirmation("1234", "5678"),
            Err(PinValidationError::Mismatch)
        ));
    }

    #[test]
    fn test_platform_is_mobile() {
        assert!(Platform::Ios.is_mobile());
        assert!(Platform::Android.is_mobile());
        assert!(!Platform::Web.is_mobile());
    }

    #[test]
    fn test_platform_from_header() {
        assert_eq!(Platform::from_header("ios"), Some(Platform::Ios));
        assert_eq!(Platform::from_header("IOS"), Some(Platform::Ios));
        assert_eq!(Platform::from_header("android"), Some(Platform::Android));
        assert_eq!(Platform::from_header("web"), Some(Platform::Web));
        assert_eq!(Platform::from_header("unknown"), None);
    }
}
