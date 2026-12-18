pub mod dedup;
pub mod llm;
pub mod topics;
pub mod world;

use crate::health::HealthRegistry;
use crate::models::{AlertMessage, NormalizedEvent, WikiEditEvent};
use crate::notify::{AlertRateLimiter, Notifier, QuietHoursPolicy};
use crate::pipeline::topics::TopicMatcher;
use crate::pipeline::world::WorldEventEngine;
use crate::store::Store;
use chrono::Utc;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

/// Stage 2: Runs Personal Topic Matcher (2A), World-Event & Wiki Seismograph (2B),
/// and Hard-Event Rules (2C) concurrently over bounded channels.
pub async fn run_stage2_detection(
    mut norm_rx: mpsc::Receiver<NormalizedEvent>,
    mut wiki_rx: mpsc::Receiver<WikiEditEvent>,
    out_tx: mpsc::Sender<AlertMessage>,
    mut topic_matcher: TopicMatcher,
    mut world_engine: WorldEventEngine,
    cancel: CancellationToken,
) {
    let mut prune_tick = tokio::time::interval(Duration::from_secs(300));
    prune_tick.tick().await;

    let mut norm_open = true;
    let mut wiki_open = true;

    loop {
        if !norm_open && !wiki_open {
            break;
        }

        tokio::select! {
            _ = cancel.cancelled() => {
                info!("Stage 2 detection engine shutting down");
                break;
            }
            _ = prune_tick.tick() => {
                world_engine.prune_all(Utc::now().timestamp());
            }
            maybe_norm = norm_rx.recv(), if norm_open => {
                let Some(event) = maybe_norm else {
                    norm_open = false;
                    continue;
                };
                let now = Utc::now().timestamp();
                let mut candidates: Vec<AlertMessage> = Vec::new();

                // Branch C: Hard-Event Rules (e.g. USGS M6.5+ / Significant Quakes)
                if let Some(hard) = &event.hard_event {
                    candidates.push(AlertMessage {
                        dedup_key: event.dedup_key.clone(),
                        rule_id: hard.rule_id.clone(),
                        tier: hard.tier,
                        title: event.title.clone(),
                        summary: event.body.clone(),
                        url: event.url.clone(),
                        source_name: event.source_name.clone(),
                        source_kind: event.source_kind,
                        created_at: Utc::now(),
                        bypass_quiet_hours: hard.bypass_quiet_hours,
                        related_urls: Vec::new(),
                        is_health_alert: false,
                        sync_context: None,
                    });
                }

                // Branch A: Personal Topic Matcher (auto-skips near-duplicates)
                candidates.extend(topic_matcher.evaluate(&event, now));

                // Branch B: Cross-Source World Event Corroboration (includes near-duplicates)
                if let Some(world_alert) = world_engine.process_wire_event(&event, now) {
                    candidates.push(world_alert);
                }

                // Branch B2: Narrative Synchronization & Framing Surge Detector
                if let Some(sync_alert) = world_engine.process_narrative_sync(&event, now) {
                    candidates.push(sync_alert);
                }

                for alert in candidates {
                    tokio::select! {
                        _ = cancel.cancelled() => return,
                        res = out_tx.send(alert) => {
                            if res.is_err() {
                                return;
                            }
                        }
                    }
                }
            }
            maybe_wiki = wiki_rx.recv(), if wiki_open => {
                let Some(edit) = maybe_wiki else {
                    wiki_open = false;
                    continue;
                };
                let now = Utc::now().timestamp();
                if let Some(wiki_alert) = world_engine.process_wiki_edit(&edit, now) {
                    tokio::select! {
                        _ = cancel.cancelled() => return,
                        res = out_tx.send(wiki_alert) => {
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

/// Dispatch Layer: applies quiet hours & dual-bucket rate limits, sends to all enabled
/// notifiers, persists audit rows in SQLite `alerts_sent`, and publishes to SSE `/events`.
#[allow(clippy::too_many_arguments)]
pub async fn run_dispatch_loop(
    mut rx: mpsc::Receiver<AlertMessage>,
    notifiers: Vec<Arc<dyn Notifier>>,
    quiet_hours: QuietHoursPolicy,
    mut rate_limiter: AlertRateLimiter,
    store: Store,
    health: Arc<HealthRegistry>,
    sse_tx: broadcast::Sender<AlertMessage>,
    cancel: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = cancel.cancelled() => {
                info!("dispatch layer shutting down");
                break;
            }
            maybe_alert = rx.recv() => {
                let Some(raw_alert) = maybe_alert else {
                    break;
                };
                let now = Utc::now();
                let alert = quiet_hours.apply(&raw_alert, now);

                if !alert.is_health_alert && !rate_limiter.allow(alert.tier, now.timestamp()) {
                    health.inc_alerts_suppressed();
                    warn!(
                        rule_id = %alert.rule_id,
                        tier = %alert.tier,
                        "rate limiter circuit breaker suppressed alert"
                    );
                    continue;
                }

                let mut all_ok = true;
                for notifier in &notifiers {
                    if let Err(err) = notifier.send(&alert).await {
                        all_ok = false;
                        health.inc_alerts_failed();
                        warn!(
                            notifier = notifier.name(),
                            rule_id = %alert.rule_id,
                            error = %err,
                            "notifier delivery failed"
                        );
                    } else {
                        debug!(notifier = notifier.name(), rule_id = %alert.rule_id, "alert delivered");
                    }
                }

                if all_ok {
                    health.inc_alerts_sent();
                }

                if let Err(err) = store.record_alert(&alert, all_ok).await {
                    warn!(error = %err, "failed to record alert in SQLite alerts_sent");
                }

                // Publish to live SSE subscribers (ignore error if 0 subscribers connected)
                let _ = sse_tx.send(alert);
            }
        }
    }
}
