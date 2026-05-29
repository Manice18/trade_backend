use anyhow::Result;
use serde_json::json;

use super::types::{Alert, AlertSeverity};

#[derive(Clone)]
pub struct SlackClient {
    webhook_url: String,
    client: reqwest::Client,
}

impl SlackClient {
    pub fn from_env() -> Option<Self> {
        let webhook_url = std::env::var("SLACK_WEBHOOK_URL").ok()?;
        Some(Self {
            webhook_url,
            client: reqwest::Client::new(),
        })
    }

    pub async fn send_alert(&self, alert: &Alert) -> Result<()> {
        let severity_label = match alert.severity {
            AlertSeverity::Critical => "CRITICAL",
            AlertSeverity::High => "ERROR",
            AlertSeverity::Medium => "WARNING",
            AlertSeverity::Low => "INFO",
        };

        // Build context elements for Slack message
        let context_elements: Vec<serde_json::Value> = alert
            .context
            .iter()
            .map(|(k, v)| {
                json!({
                    "type": "mrkdwn",
                    "text": format!("*{}:* {}", k, v)
                })
            })
            .collect();

        let payload = json!({
            "text": format!("[{}] {}", severity_label, alert.title),
            "blocks": [
                {
                    "type": "header",
                    "text": {
                        "type": "plain_text",
                        "text": format!("[{}] {}", severity_label, alert.title)
                    }
                },
                {
                    "type": "section",
                    "text": {
                        "type": "mrkdwn",
                        "text": &alert.message
                    }
                },
                {
                    "type": "context",
                    "elements": context_elements
                }
            ]
        });

        tracing::debug!(
            webhook_url = %self.webhook_url.chars().take(40).collect::<String>(),
            alert_title = %alert.title,
            "Sending alert to Slack"
        );

        let response = self
            .client
            .post(&self.webhook_url)
            .json(&payload)
            .send()
            .await?;

        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await?;
            tracing::error!(
                status = %status,
                body = %body,
                "Failed to send Slack alert"
            );
            anyhow::bail!("Slack webhook returned error: {status} - {body}");
        }

        tracing::info!(alert_title = %alert.title, "Slack alert sent successfully");
        Ok(())
    }
}
