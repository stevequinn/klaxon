use crate::config::NtfyConfig;
use crate::models::{AlertMessage, SyncClassification};
use crate::notify::Notifier;
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use reqwest::Client;
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderName, HeaderValue};
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct NtfyNotifier {
    client: Client,
    endpoint: String,
    token: Option<String>,
}

impl NtfyNotifier {
    pub fn new(cfg: &NtfyConfig, user_agent: &str) -> Result<Self> {
        let client = Client::builder()
            .user_agent(user_agent)
            .timeout(Duration::from_secs(15))
            .build()
            .context("failed to build reqwest client for ntfy")?;
        let base = cfg.base_url.trim_end_matches('/');
        let topic = cfg.topic.trim_start_matches('/');
        let endpoint = format!("{base}/{topic}");
        Ok(Self {
            client,
            endpoint,
            token: cfg.resolved_token(),
        })
    }
}

fn sanitize_header_value(raw: &str, max_len: usize) -> HeaderValue {
    let cleaned: String = raw
        .chars()
        .map(|c| match c {
            '\r' | '\n' | '\t' => ' ',
            c if c.is_control() => ' ',
            other => other,
        })
        .take(max_len)
        .collect();
    let trimmed = cleaned.trim();
    if let Ok(hv) = HeaderValue::from_bytes(trimmed.as_bytes()) {
        return hv;
    }
    let ascii_fallback: String = trimmed
        .chars()
        .filter(|c| c.is_ascii() && !c.is_ascii_control())
        .collect();
    HeaderValue::from_str(&ascii_fallback)
        .unwrap_or_else(|_| HeaderValue::from_static("Klaxon Alert"))
}

#[async_trait]
impl Notifier for NtfyNotifier {
    fn name(&self) -> &'static str {
        "ntfy"
    }

    async fn send(&self, alert: &AlertMessage) -> Result<()> {
        let mut headers = HeaderMap::new();
        headers.insert(
            HeaderName::from_static("x-priority"),
            HeaderValue::from_static(alert.tier.ntfy_priority()),
        );
        headers.insert(
            HeaderName::from_static("x-title"),
            sanitize_header_value(&alert.title, 200),
        );
        let tags = match alert.sync_context.as_ref().map(|c| c.classification) {
            Some(SyncClassification::NetworkPush) => "megaphone,warning",
            Some(SyncClassification::EmbargoOrPrDrop) => "alarm_clock,newspaper",
            Some(SyncClassification::CoordinatedFraming) => "eyes,rotating_light",
            Some(SyncClassification::WireSyndication) => "repeat,newspaper",
            Some(SyncClassification::OrganicBreaking) => "earth_americas,warning",
            None => alert.tier.ntfy_tags(),
        };
        headers.insert(
            HeaderName::from_static("x-tags"),
            HeaderValue::from_static(tags),
        );
        headers.insert(
            HeaderName::from_static("x-markdown"),
            HeaderValue::from_static("yes"),
        );
        if !alert.url.is_empty() {
            if let Ok(hv) = HeaderValue::from_str(&alert.url) {
                headers.insert(HeaderName::from_static("x-click"), hv);
            }
        }
        // Attach up to 3 tappable ntfy view buttons for narrative-sync outlets/markets
        // (keeps body compact). Polymarket gets its own button when matched.
        if let Some(ctx) = &alert.sync_context {
            let mut actions: Vec<String> = Vec::new();
            if let Some(market) = ctx.markets.first().filter(|m| !m.url.is_empty()) {
                actions.push(format!("view, Polymarket, {}", market.url));
            }
            let outlet_budget = 3_usize.saturating_sub(actions.len());
            for item in ctx
                .items
                .iter()
                .filter(|i| !i.url.is_empty())
                .take(outlet_budget)
            {
                let label: String = item
                    .source_name
                    .chars()
                    .map(|c| match c {
                        ',' | ';' | '\r' | '\n' => ' ',
                        other => other,
                    })
                    .take(24)
                    .collect();
                actions.push(format!("view, {}, {}", label.trim(), item.url));
            }
            if !actions.is_empty() {
                let joined = actions.join("; ");
                if let Ok(hv) = HeaderValue::from_str(&joined) {
                    headers.insert(HeaderName::from_static("x-actions"), hv);
                }
            }
        }
        if let Some(tok) = &self.token {
            let bearer = format!("Bearer {tok}");
            if let Ok(hv) = HeaderValue::from_str(&bearer) {
                headers.insert(AUTHORIZATION, hv);
            }
        }

        let mut body = alert.summary.clone();
        // Narrative-sync alerts already embed clickable [Source](url) links in the Markdown body
        if alert.sync_context.is_none() && !alert.related_urls.is_empty() {
            body.push_str("\n\n**Sources:**\n");
            for url in &alert.related_urls {
                body.push_str("- ");
                body.push_str(url);
                body.push('\n');
            }
        }

        let resp = self
            .client
            .post(&self.endpoint)
            .headers(headers)
            .body(body)
            .send()
            .await
            .with_context(|| format!("failed to POST alert to ntfy endpoint {}", self.endpoint))?;

        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            bail!("ntfy returned HTTP {status}: {text}");
        }
        Ok(())
    }
}
