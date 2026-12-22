pub mod ntfy;
pub mod stdout;
pub mod telegram;

use crate::config::Config;
use crate::models::{AlertMessage, AlertTier};
use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, NaiveTime, Utc};
use chrono_tz::Tz;
use std::collections::VecDeque;
use std::sync::Arc;
use tracing::warn;

#[async_trait]
pub trait Notifier: Send + Sync {
    fn name(&self) -> &'static str;
    async fn send(&self, alert: &AlertMessage) -> Result<()>;
}

pub fn build_notifiers(cfg: &Config, dry_run: bool) -> Result<Vec<Arc<dyn Notifier>>> {
    if dry_run {
        return Ok(vec![Arc::new(stdout::StdoutNotifier)]);
    }

    let mut list: Vec<Arc<dyn Notifier>> = Vec::new();
    if cfg.notifiers.ntfy.enabled {
        list.push(Arc::new(ntfy::NtfyNotifier::new(
            &cfg.notifiers.ntfy,
            &cfg.general.user_agent,
        )?));
    }
    if cfg.notifiers.telegram.enabled {
        list.push(Arc::new(telegram::TelegramNotifier::new(
            &cfg.notifiers.telegram,
            &cfg.general.user_agent,
        )?));
    }
    if list.is_empty() {
        warn!("no external notifiers enabled; falling back to stdout notifier");
        list.push(Arc::new(stdout::StdoutNotifier));
    }
    Ok(list)
}

#[derive(Debug, Clone)]
pub struct QuietHoursPolicy {
    tz: Tz,
    window: Option<(NaiveTime, NaiveTime)>,
}

impl QuietHoursPolicy {
    pub fn from_config(cfg: &Config) -> Result<Self> {
        let tz = cfg.parse_timezone()?;
        let window = cfg.parse_quiet_hours()?;
        Ok(Self { tz, window })
    }

    pub fn new(tz: Tz, window: Option<(NaiveTime, NaiveTime)>) -> Self {
        Self { tz, window }
    }

    pub fn is_quiet(&self, now: DateTime<Utc>) -> bool {
        let Some((start, end)) = self.window else {
            return false;
        };
        let local_time = now.with_timezone(&self.tz).time();
        if start <= end {
            local_time >= start && local_time < end
        } else {
            // Spans midnight (e.g. 23:00 -> 07:00)
            local_time >= start || local_time < end
        }
    }

    pub fn apply(&self, alert: &AlertMessage, now: DateTime<Utc>) -> AlertMessage {
        let mut adjusted = alert.clone();
        if !self.is_quiet(now) {
            return adjusted;
        }
        if adjusted.tier == AlertTier::Urgent || adjusted.bypass_quiet_hours {
            return adjusted;
        }
        if matches!(adjusted.tier, AlertTier::Normal | AlertTier::Low) {
            adjusted.tier = AlertTier::Low;
        }
        adjusted
    }
}

/// Dual-bucket sliding-window rate limiter protecting against feed floods.
#[derive(Debug)]
pub struct AlertRateLimiter {
    window_secs: i64,
    normal_limit: usize,
    urgent_limit: usize,
    normal_timestamps: VecDeque<i64>,
    urgent_timestamps: VecDeque<i64>,
}

impl AlertRateLimiter {
    pub fn new(normal_limit: usize, urgent_limit: usize, window_secs: u64) -> Self {
        Self {
            window_secs: window_secs as i64,
            normal_limit,
            urgent_limit,
            normal_timestamps: VecDeque::new(),
            urgent_timestamps: VecDeque::new(),
        }
    }

    pub fn from_config(cfg: &Config) -> Self {
        Self::new(
            cfg.general.normal_alerts_per_window,
            cfg.general.urgent_alerts_per_window,
            cfg.general.rate_limit_window_secs,
        )
    }

    /// Returns `true` if the alert is allowed under the rate limit and records its timestamp.
    pub fn allow(&mut self, tier: AlertTier, now_epoch: i64) -> bool {
        let cutoff = now_epoch - self.window_secs;
        let (bucket, limit) = if tier == AlertTier::Urgent {
            (&mut self.urgent_timestamps, self.urgent_limit)
        } else {
            (&mut self.normal_timestamps, self.normal_limit)
        };

        while let Some(&ts) = bucket.front() {
            if ts <= cutoff {
                bucket.pop_front();
            } else {
                break;
            }
        }

        if bucket.len() >= limit {
            return false;
        }
        bucket.push_back(now_epoch);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::NtfyConfig;
    use crate::models::SourceKind;
    use axum::Router;
    use axum::body::Bytes;
    use axum::http::HeaderMap;
    use axum::routing::post;
    use chrono::TimeZone;
    use std::sync::Mutex;
    use tokio::net::TcpListener;

    #[derive(Debug, Default)]
    struct CapturedRequest {
        title: Option<String>,
        priority: Option<String>,
        tags: Option<String>,
        click: Option<String>,
        actions: Option<String>,
        auth: Option<String>,
        body: String,
    }

    #[tokio::test]
    async fn ntfy_notifier_sends_expected_headers_and_body() {
        let captured = Arc::new(Mutex::new(CapturedRequest::default()));
        let state = captured.clone();

        let app = Router::new().route(
            "/secret-topic",
            post(move |headers: HeaderMap, body: Bytes| {
                let state = state.clone();
                async move {
                    let mut guard = state.lock().unwrap();
                    guard.title = headers
                        .get("x-title")
                        .and_then(|v| v.to_str().ok())
                        .map(String::from);
                    guard.priority = headers
                        .get("x-priority")
                        .and_then(|v| v.to_str().ok())
                        .map(String::from);
                    guard.tags = headers
                        .get("x-tags")
                        .and_then(|v| v.to_str().ok())
                        .map(String::from);
                    guard.click = headers
                        .get("x-click")
                        .and_then(|v| v.to_str().ok())
                        .map(String::from);
                    guard.actions = headers
                        .get("x-actions")
                        .and_then(|v| v.to_str().ok())
                        .map(String::from);
                    guard.auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .map(String::from);
                    guard.body = String::from_utf8_lossy(&body).to_string();
                    "ok"
                }
            }),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cfg = NtfyConfig {
            enabled: true,
            base_url: format!("http://{addr}"),
            topic: "secret-topic".into(),
            token: Some("tk_test123".into()),
            token_env: None,
        };
        let notifier = ntfy::NtfyNotifier::new(&cfg, "KlaxonTest/0.1").unwrap();

        let alert = AlertMessage {
            dedup_key: "abc".into(),
            rule_id: "test-rule".into(),
            tier: AlertTier::Urgent,
            title: "Major Event\nDetected".into(),
            summary: "Three independent sources corroborated.".into(),
            url: "https://example.com/story".into(),
            source_name: "World Engine".into(),
            source_kind: SourceKind::Rss,
            created_at: Utc::now(),
            bypass_quiet_hours: true,
            related_urls: vec!["https://bbc.co.uk/1".into()],
            is_health_alert: false,
            sync_context: None,
        };

        notifier.send(&alert).await.unwrap();
        server.abort();

        let req = captured.lock().unwrap();
        assert_eq!(req.title.as_deref(), Some("Major Event Detected"));
        assert_eq!(req.priority.as_deref(), Some("5"));
        assert_eq!(req.tags.as_deref(), Some("rotating_light,earth_americas"));
        assert_eq!(req.click.as_deref(), Some("https://example.com/story"));
        assert_eq!(req.actions, None);
        assert_eq!(req.auth.as_deref(), Some("Bearer tk_test123"));
        assert!(req.body.contains("Three independent sources corroborated."));
        assert!(req.body.contains("https://bbc.co.uk/1"));
    }

    #[tokio::test]
    async fn ntfy_notifier_prioritizes_polymarket_action_button() {
        let captured = Arc::new(Mutex::new(CapturedRequest::default()));
        let state = captured.clone();
        let app = Router::new().route(
            "/secret-topic",
            post(move |headers: HeaderMap, body: Bytes| {
                let state = state.clone();
                async move {
                    let mut guard = state.lock().unwrap();
                    guard.actions = headers
                        .get("x-actions")
                        .and_then(|v| v.to_str().ok())
                        .map(String::from);
                    guard.body = String::from_utf8_lossy(&body).to_string();
                    "ok"
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cfg = NtfyConfig {
            enabled: true,
            base_url: format!("http://{addr}"),
            topic: "secret-topic".into(),
            token: None,
            token_env: None,
        };
        let notifier = ntfy::NtfyNotifier::new(&cfg, "KlaxonTest/0.1").unwrap();

        let item = |name: &str, url: &str| crate::models::SyncClusterItem {
            source_name: name.into(),
            domain: "example.com".into(),
            owner_group: "owner".into(),
            country: None,
            title: "Title".into(),
            excerpt: String::new(),
            url: url.into(),
            published_at: Utc::now(),
        };
        let ctx = crate::models::SyncClusterContext {
            trigger_phrase: "fed cuts rates".into(),
            classification: crate::models::SyncClassification::CoordinatedFraming,
            spread_secs: 60,
            boundary_aligned: false,
            has_wire_attribution: false,
            has_organic_trigger: false,
            owner_groups: vec!["owner".into()],
            countries: vec![],
            items: vec![
                item("Outlet 1", "https://example.com/1"),
                item("Outlet 2", "https://example.com/2"),
                item("Outlet 3", "https://example.com/3"),
            ],
            covered_domains: vec![],
            silent_wire_domains: vec![],
            markets: vec![crate::models::MarketQuote {
                market_id: "1".into(),
                question: "Will the Fed cut rates?".into(),
                slug: "will-the-fed-cut-rates".into(),
                event_slug: None,
                url: "https://polymarket.com/event/fed-cut".into(),
                outcome: "Yes".into(),
                probability: 0.7,
                one_hour_change: None,
                one_day_change: None,
                one_week_change: None,
                volume_24h_usd: 100_000.0,
                liquidity_usd: 10_000.0,
                spread: None,
                end_date: None,
                updated_at: None,
                match_text: String::new(),
            }],
        };
        let alert = AlertMessage {
            dedup_key: "abc".into(),
            rule_id: "sync".into(),
            tier: AlertTier::Normal,
            title: "Sync alert".into(),
            summary: "**Market:** line".into(),
            url: String::new(),
            source_name: "World Engine".into(),
            source_kind: SourceKind::Rss,
            created_at: Utc::now(),
            bypass_quiet_hours: true,
            related_urls: vec![],
            is_health_alert: false,
            sync_context: Some(ctx),
        };

        notifier.send(&alert).await.unwrap();
        server.abort();

        let actions = captured.lock().unwrap().actions.clone().unwrap();
        let parts: Vec<&str> = actions.split("; ").collect();
        assert_eq!(parts.len(), 3);
        assert_eq!(
            parts[0],
            "view, Polymarket, https://polymarket.com/event/fed-cut"
        );
        assert!(parts[1].contains("Outlet 1"));
        assert!(parts[2].contains("Outlet 2"));
    }

    #[test]
    fn quiet_hours_downgrades_normal_but_bypasses_urgent() {
        let policy = QuietHoursPolicy::new(
            chrono_tz::UTC,
            Some((
                NaiveTime::from_hms_opt(23, 0, 0).unwrap(),
                NaiveTime::from_hms_opt(7, 0, 0).unwrap(),
            )),
        );
        // 02:30 UTC is inside 23:00-07:00
        let night = Utc.with_ymd_and_hms(2026, 6, 1, 2, 30, 0).unwrap();
        // 12:00 UTC is outside
        let noon = Utc.with_ymd_and_hms(2026, 6, 1, 12, 0, 0).unwrap();

        let base = AlertMessage {
            dedup_key: "k".into(),
            rule_id: "r".into(),
            tier: AlertTier::Normal,
            title: "t".into(),
            summary: "s".into(),
            url: "https://example.com".into(),
            source_name: "src".into(),
            source_kind: SourceKind::Rss,
            created_at: night,
            bypass_quiet_hours: false,
            related_urls: vec![],
            is_health_alert: false,
            sync_context: None,
        };

        assert_eq!(policy.apply(&base, night).tier, AlertTier::Low);
        assert_eq!(policy.apply(&base, noon).tier, AlertTier::Normal);

        let mut bypass = base.clone();
        bypass.bypass_quiet_hours = true;
        assert_eq!(policy.apply(&bypass, night).tier, AlertTier::Normal);

        let mut urgent = base.clone();
        urgent.tier = AlertTier::Urgent;
        assert_eq!(policy.apply(&urgent, night).tier, AlertTier::Urgent);
    }

    #[test]
    fn rate_limiter_enforces_separate_buckets() {
        let mut rl = AlertRateLimiter::new(2, 1, 600);
        assert!(rl.allow(AlertTier::Normal, 1000));
        assert!(rl.allow(AlertTier::Normal, 1001));
        assert!(!rl.allow(AlertTier::Normal, 1002));
        // Urgent has its own bucket
        assert!(rl.allow(AlertTier::Urgent, 1002));
        assert!(!rl.allow(AlertTier::Urgent, 1003));
        // After window expires, allowed again
        assert!(rl.allow(AlertTier::Normal, 1601));
        assert!(rl.allow(AlertTier::Urgent, 1603));
    }
}
