use std::collections::HashMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlertSeverity {
    #[allow(dead_code)]
    Critical, // 10-min cooldown
    High,   // 30-min cooldown
    Medium, // 60-min cooldown
    Low,    // 180-min cooldown
}

#[derive(Debug, Clone)]
pub struct Alert {
    pub fingerprint: String,
    pub severity: AlertSeverity,
    pub title: String,
    pub message: String,
    pub context: HashMap<String, String>,
}

impl Alert {
    #[allow(dead_code)]
    pub fn new(
        fingerprint: impl Into<String>,
        severity: AlertSeverity,
        title: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            fingerprint: fingerprint.into(),
            severity,
            title: title.into(),
            message: message.into(),
            context: HashMap::new(),
        }
    }

    #[allow(dead_code)]
    pub fn with_context(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.context.insert(key.into(), value.into());
        self
    }

    #[allow(dead_code)]
    pub fn with_context_map(mut self, context: HashMap<String, String>) -> Self {
        self.context = context;
        self
    }
}
