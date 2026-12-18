use crate::models::{AlertMessage, AlertTier, SourceKind};
use chrono::Utc;
use serde::Serialize;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{RwLock, mpsc};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum IngesterCategory {
    Streaming,
    Polling,
}

#[derive(Debug, Clone, Serialize)]
pub struct SourceStatus {
    pub name: String,
    pub category: IngesterCategory,
    pub enabled: bool,
    pub started_at: i64,
    pub last_seen_at: Option<i64>,
    pub last_ok_at: Option<i64>,
    pub error_count: u64,
    pub consecutive_errors: u64,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ChannelDepthSnapshot {
    pub name: String,
    pub depth: usize,
    pub capacity: usize,
}

type DepthProbe = Arc<dyn Fn() -> (usize, usize) + Send + Sync>;

#[derive(Default)]
pub struct HealthRegistry {
    sources: RwLock<HashMap<String, SourceStatus>>,
    channel_probes: RwLock<Vec<(String, DepthProbe)>>,
    pub events_ingested: AtomicU64,
    pub events_deduped: AtomicU64,
    pub alerts_sent: AtomicU64,
    pub alerts_suppressed: AtomicU64,
    pub alerts_failed: AtomicU64,
}

#[derive(Debug, Clone, Serialize)]
pub struct MetricsSnapshot {
    pub events_ingested: u64,
    pub events_deduped: u64,
    pub alerts_sent: u64,
    pub alerts_suppressed: u64,
    pub alerts_failed: u64,
    pub channels: Vec<ChannelDepthSnapshot>,
}

impl HealthRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub async fn register_source(&self, name: impl Into<String>, category: IngesterCategory) {
        let name = name.into();
        let now = Utc::now().timestamp();
        let mut guard = self.sources.write().await;
        guard.insert(
            name.clone(),
            SourceStatus {
                name,
                category,
                enabled: true,
                started_at: now,
                last_seen_at: None,
                last_ok_at: None,
                error_count: 0,
                consecutive_errors: 0,
                last_error: None,
            },
        );
    }

    pub async fn register_channel_probe<T: Send + 'static>(
        &self,
        name: impl Into<String>,
        tx: mpsc::Sender<T>,
    ) {
        let probe: DepthProbe = Arc::new(move || {
            let max_cap = tx.max_capacity();
            let avail = tx.capacity();
            (max_cap.saturating_sub(avail), max_cap)
        });
        let mut guard = self.channel_probes.write().await;
        guard.push((name.into(), probe));
    }

    pub async fn record_seen(&self, name: &str) {
        let now = Utc::now().timestamp();
        let mut guard = self.sources.write().await;
        if let Some(src) = guard.get_mut(name) {
            src.last_seen_at = Some(now);
            src.last_ok_at = Some(now);
            src.consecutive_errors = 0;
            src.last_error = None;
        }
    }

    pub async fn record_poll_ok(&self, name: &str) {
        let now = Utc::now().timestamp();
        let mut guard = self.sources.write().await;
        if let Some(src) = guard.get_mut(name) {
            src.last_ok_at = Some(now);
            if src.last_seen_at.is_none() {
                src.last_seen_at = Some(now);
            }
            src.consecutive_errors = 0;
            src.last_error = None;
        }
    }

    pub async fn record_error(&self, name: &str, err: impl Into<String>) {
        let mut guard = self.sources.write().await;
        if let Some(src) = guard.get_mut(name) {
            src.error_count += 1;
            src.consecutive_errors += 1;
            src.last_error = Some(err.into());
        }
    }

    pub async fn snapshot_sources(&self) -> Vec<SourceStatus> {
        let guard = self.sources.read().await;
        let mut list: Vec<SourceStatus> = guard.values().cloned().collect();
        list.sort_by(|a, b| a.name.cmp(&b.name));
        list
    }

    pub async fn snapshot_metrics(&self) -> MetricsSnapshot {
        let probes = self.channel_probes.read().await;
        let channels = probes
            .iter()
            .map(|(name, probe)| {
                let (depth, capacity) = probe();
                ChannelDepthSnapshot {
                    name: name.clone(),
                    depth,
                    capacity,
                }
            })
            .collect();

        MetricsSnapshot {
            events_ingested: self.events_ingested.load(Ordering::Relaxed),
            events_deduped: self.events_deduped.load(Ordering::Relaxed),
            alerts_sent: self.alerts_sent.load(Ordering::Relaxed),
            alerts_suppressed: self.alerts_suppressed.load(Ordering::Relaxed),
            alerts_failed: self.alerts_failed.load(Ordering::Relaxed),
            channels,
        }
    }

    pub fn inc_ingested(&self) {
        self.events_ingested.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_deduped(&self) {
        self.events_deduped.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_alerts_sent(&self) {
        self.alerts_sent.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_alerts_suppressed(&self) {
        self.alerts_suppressed.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_alerts_failed(&self) {
        self.alerts_failed.fetch_add(1, Ordering::Relaxed);
    }
}

/// Evaluates watchdog silence thresholds and returns health alerts for stalled sources.
pub struct WatchdogEvaluator {
    stream_silence_secs: i64,
    rss_failure_secs: i64,
    cooldown_secs: i64,
    last_alerted: HashMap<String, i64>,
}

impl Default for WatchdogEvaluator {
    fn default() -> Self {
        Self::new(15 * 60, 30 * 60, 6 * 3600)
    }
}

impl WatchdogEvaluator {
    pub fn new(stream_silence_secs: i64, rss_failure_secs: i64, cooldown_secs: i64) -> Self {
        Self {
            stream_silence_secs,
            rss_failure_secs,
            cooldown_secs,
            last_alerted: HashMap::new(),
        }
    }

    pub fn evaluate(&mut self, sources: &[SourceStatus], now_epoch: i64) -> Vec<AlertMessage> {
        let mut alerts = Vec::new();

        // 1. Check streaming sources individually (silent for > 15 min)
        for src in sources
            .iter()
            .filter(|s| s.enabled && s.category == IngesterCategory::Streaming)
        {
            let reference = src.last_seen_at.unwrap_or(src.started_at);
            if now_epoch - reference > self.stream_silence_secs {
                let key = format!("watchdog:stream:{}", src.name);
                if self.can_alert(&key, now_epoch) {
                    alerts.push(make_health_alert(
                        key,
                        format!("Watchdog: stream '{}' silent", src.name),
                        format!(
                            "Streaming source '{}' has emitted zero events for {} seconds (errors: {}).",
                            src.name,
                            now_epoch - reference,
                            src.error_count
                        ),
                        &src.name,
                        now_epoch,
                    ));
                }
            }
        }

        // 2. Check if ALL RSS polling sources have been failing / had no OK poll for > 30 min
        let rss_sources: Vec<&SourceStatus> = sources
            .iter()
            .filter(|s| {
                s.enabled && s.category == IngesterCategory::Polling && s.name.starts_with("rss:")
            })
            .collect();

        if !rss_sources.is_empty() {
            let all_failing = rss_sources.iter().all(|s| {
                let reference = s.last_ok_at.unwrap_or(s.started_at);
                now_epoch - reference > self.rss_failure_secs && s.consecutive_errors > 0
            });
            if all_failing {
                let key = "watchdog:rss:all".to_string();
                if self.can_alert(&key, now_epoch) {
                    alerts.push(make_health_alert(
                        key,
                        "Watchdog: all RSS feeds failing".to_string(),
                        format!(
                            "All {} configured RSS feeds have failed to poll successfully for over {} seconds.",
                            rss_sources.len(),
                            self.rss_failure_secs
                        ),
                        "rss",
                        now_epoch,
                    ));
                }
            }
        }

        alerts
    }

    fn can_alert(&mut self, key: &str, now_epoch: i64) -> bool {
        if let Some(&last) = self.last_alerted.get(key) {
            if now_epoch - last < self.cooldown_secs {
                return false;
            }
        }
        self.last_alerted.insert(key.to_string(), now_epoch);
        true
    }
}

fn make_health_alert(
    rule_id: String,
    title: String,
    summary: String,
    source_name: &str,
    now_epoch: i64,
) -> AlertMessage {
    AlertMessage {
        dedup_key: format!("{rule_id}:{now_epoch}"),
        rule_id,
        tier: AlertTier::Low,
        title,
        summary,
        url: String::new(),
        source_name: source_name.to_string(),
        source_kind: SourceKind::Rss,
        created_at: Utc::now(),
        bypass_quiet_hours: false,
        related_urls: Vec::new(),
        is_health_alert: true,
        sync_context: None,
    }
}

pub async fn run_watchdog_loop(
    health: Arc<HealthRegistry>,
    dispatch_tx: mpsc::Sender<AlertMessage>,
    cancel: CancellationToken,
) {
    let mut evaluator = WatchdogEvaluator::default();
    let mut ticker = tokio::time::interval(Duration::from_secs(60));
    ticker.tick().await; // skip immediate first tick

    loop {
        tokio::select! {
            _ = cancel.cancelled() => {
                info!("watchdog task shutting down");
                break;
            }
            _ = ticker.tick() => {
                let sources = health.snapshot_sources().await;
                let now = Utc::now().timestamp();
                let alerts = evaluator.evaluate(&sources, now);
                for alert in alerts {
                    warn!(rule_id = %alert.rule_id, title = %alert.title, "watchdog firing health alert");
                    tokio::select! {
                        _ = cancel.cancelled() => return,
                        res = dispatch_tx.send(alert) => {
                            if res.is_err() {
                                return;
                            }
                        }
                    }
                }
            }
        }
    }
}
