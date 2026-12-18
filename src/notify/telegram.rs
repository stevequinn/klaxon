use crate::config::TelegramConfig;
use crate::models::{AlertMessage, AlertTier};
use crate::notify::Notifier;
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use reqwest::Client;
use serde::Serialize;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct TelegramNotifier {
    client: Client,
    endpoint: String,
    chat_id: String,
}

#[derive(Serialize)]
struct SendMessagePayload<'a> {
    chat_id: &'a str,
    text: String,
    parse_mode: &'static str,
    disable_notification: bool,
}

impl TelegramNotifier {
    pub fn new(cfg: &TelegramConfig, user_agent: &str) -> Result<Self> {
        let token = cfg.resolved_bot_token().context(
            "telegram bot token not configured (set bot_token or env var from bot_token_env)",
        )?;
        let client = Client::builder()
            .user_agent(user_agent)
            .timeout(Duration::from_secs(15))
            .build()
            .context("failed to build reqwest client for telegram")?;
        let base = cfg.api_base_url.trim_end_matches('/');
        let endpoint = format!("{base}/bot{token}/sendMessage");
        Ok(Self {
            client,
            endpoint,
            chat_id: cfg.chat_id.clone(),
        })
    }
}

fn escape_html(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            _ => out.push(ch),
        }
    }
    out
}

#[async_trait]
impl Notifier for TelegramNotifier {
    fn name(&self) -> &'static str {
        "telegram"
    }

    async fn send(&self, alert: &AlertMessage) -> Result<()> {
        let mut text = format!(
            "<b>[{}] {}</b>\n{}",
            escape_html(&alert.tier.to_string().to_uppercase()),
            escape_html(&alert.title),
            escape_html(&alert.summary)
        );
        if !alert.url.is_empty() {
            text.push_str(&format!(
                "\n<a href=\"{}\">Link</a>",
                escape_html(&alert.url)
            ));
        }
        if !alert.related_urls.is_empty() {
            text.push_str("\n\n<b>Corroborating sources:</b>");
            for url in &alert.related_urls {
                text.push_str(&format!("\n- {}", escape_html(url)));
            }
        }

        let payload = SendMessagePayload {
            chat_id: &self.chat_id,
            text,
            parse_mode: "HTML",
            disable_notification: alert.tier == AlertTier::Low,
        };

        let resp = self
            .client
            .post(&self.endpoint)
            .json(&payload)
            .send()
            .await
            .context("failed to send Telegram alert")?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            bail!("telegram returned HTTP {status}: {body}");
        }
        Ok(())
    }
}
