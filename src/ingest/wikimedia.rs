use crate::config::WikimediaConfig;
use crate::health::{HealthRegistry, IngesterCategory};
use crate::models::WikiEditEvent;
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use rand::Rng;
use regex::Regex;
use reqwest::Client;
use reqwest::header::USER_AGENT;
use reqwest_eventsource::{Event, EventSource};
use serde::Deserialize;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

const MAX_RECONNECT_BACKOFF_SECS: u64 = 120;

#[derive(Debug, Deserialize)]
struct RecentChangePayload {
    wiki: Option<String>,
    #[serde(rename = "type")]
    change_type: Option<String>,
    bot: Option<bool>,
    namespace: Option<i64>,
    title: Option<String>,
    user: Option<String>,
    timestamp: Option<i64>,
    comment: Option<String>,
    notify_url: Option<String>,
    meta: Option<RecentChangeMeta>,
}

#[derive(Debug, Deserialize)]
struct RecentChangeMeta {
    uri: Option<String>,
}

pub struct WikiFilter {
    wikis: HashSet<String>,
    ignored_patterns: Vec<Regex>,
}

impl WikiFilter {
    pub fn from_config(cfg: &WikimediaConfig) -> Result<Self> {
        let wikis = cfg.wikis.iter().cloned().collect();
        let mut ignored_patterns = Vec::with_capacity(cfg.ignored_title_patterns.len());
        for pat in &cfg.ignored_title_patterns {
            ignored_patterns.push(
                Regex::new(pat)
                    .with_context(|| format!("invalid wikimedia ignored_title_pattern '{pat}'"))?,
            );
        }
        Ok(Self {
            wikis,
            ignored_patterns,
        })
    }

    /// Parses a Wikimedia recentchange SSE JSON payload and applies all mandatory pre-filters.
    pub fn parse_and_filter(&self, data: &str) -> Option<WikiEditEvent> {
        let payload: RecentChangePayload = serde_json::from_str(data).ok()?;
        let wiki = payload.wiki.as_deref()?;
        if !self.wikis.contains(wiki) {
            return None;
        }
        if payload.change_type.as_deref() != Some("edit") {
            return None;
        }
        if payload.bot.unwrap_or(false) {
            return None;
        }
        if payload.namespace != Some(0) {
            return None;
        }

        let title = payload.title?.trim().to_string();
        if title.is_empty() {
            return None;
        }
        if self.ignored_patterns.iter().any(|re| re.is_match(&title)) {
            return None;
        }

        let user = payload.user?.trim().to_string();
        if user.is_empty() {
            return None;
        }

        let timestamp = payload
            .timestamp
            .and_then(|ts| DateTime::<Utc>::from_timestamp(ts, 0))
            .unwrap_or_else(Utc::now);

        let revision_url = payload
            .notify_url
            .or_else(|| payload.meta.and_then(|m| m.uri))
            .unwrap_or_else(|| wikipedia_article_url(&title));

        Some(WikiEditEvent {
            title,
            user,
            timestamp,
            comment: payload.comment.unwrap_or_default(),
            revision_url,
        })
    }
}

pub fn wikipedia_article_url(title: &str) -> String {
    let underscored = title.replace(' ', "_");
    let encoded: String = url::form_urlencoded::byte_serialize(underscored.as_bytes()).collect();
    format!("https://en.wikipedia.org/wiki/{encoded}")
}

pub async fn run_wikimedia_ingester(
    cfg: WikimediaConfig,
    user_agent: String,
    health: Arc<HealthRegistry>,
    tx: mpsc::Sender<WikiEditEvent>,
    cancel: CancellationToken,
) {
    health
        .register_source("wikimedia", IngesterCategory::Streaming)
        .await;

    let filter = match WikiFilter::from_config(&cfg) {
        Ok(f) => f,
        Err(err) => {
            health.record_error("wikimedia", err.to_string()).await;
            return;
        }
    };

    let client = match Client::builder().user_agent(&user_agent).build() {
        Ok(c) => c,
        Err(err) => {
            health.record_error("wikimedia", err.to_string()).await;
            return;
        }
    };

    info!(endpoint = %cfg.endpoint, wikis = ?cfg.wikis, "starting Wikimedia EventStreams SSE ingester");

    let mut consecutive_failures: u32 = 0;

    loop {
        if cancel.is_cancelled() {
            break;
        }

        let req = client.get(&cfg.endpoint).header(USER_AGENT, &user_agent);

        let mut es = match EventSource::new(req) {
            Ok(s) => s,
            Err(err) => {
                health.record_error("wikimedia", err.to_string()).await;
                warn!(error = %err, "failed to initialize Wikimedia EventSource");
                consecutive_failures = consecutive_failures.saturating_add(1);
                sleep_with_backoff(consecutive_failures, &cancel).await;
                continue;
            }
        };

        let mut received_any = false;
        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    es.close();
                    info!("Wikimedia ingester shutting down");
                    return;
                }
                maybe_evt = es.next() => {
                    match maybe_evt {
                        Some(Ok(Event::Open)) => {
                            debug!("connected to Wikimedia EventStreams SSE");
                            consecutive_failures = 0;
                            health.record_poll_ok("wikimedia").await;
                        }
                        Some(Ok(Event::Message(msg))) => {
                            received_any = true;
                            health.record_seen("wikimedia").await;
                            if let Some(wiki_evt) = filter.parse_and_filter(&msg.data) {
                                tokio::select! {
                                    _ = cancel.cancelled() => {
                                        es.close();
                                        return;
                                    }
                                    res = tx.send(wiki_evt) => {
                                        if res.is_err() {
                                            es.close();
                                            return;
                                        }
                                    }
                                }
                            }
                        }
                        Some(Err(err)) => {
                            health.record_error("wikimedia", err.to_string()).await;
                            warn!(error = %err, "Wikimedia SSE stream error; reconnecting");
                            es.close();
                            break;
                        }
                        None => {
                            warn!("Wikimedia SSE stream ended; reconnecting");
                            break;
                        }
                    }
                }
            }
        }

        if received_any {
            consecutive_failures = 0;
        } else {
            consecutive_failures = consecutive_failures.saturating_add(1);
        }
        sleep_with_backoff(consecutive_failures, &cancel).await;
    }
}

async fn sleep_with_backoff(failures: u32, cancel: &CancellationToken) {
    let exp = failures.clamp(1, 7);
    let base = (1_u64 << (exp - 1)).min(MAX_RECONNECT_BACKOFF_SECS);
    let jitter = rand::thread_rng().gen_range(0..=3_u64);
    tokio::select! {
        _ = cancel.cancelled() => {}
        _ = tokio::time::sleep(Duration::from_secs(base + jitter)) => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::http::HeaderMap;
    use axum::response::sse::{Event as SseEvent, Sse};
    use axum::routing::get;
    use std::convert::Infallible;
    use std::sync::Mutex;
    use tokio::net::TcpListener;

    #[test]
    fn wiki_filter_drops_bots_non_main_ns_other_wikis_and_ignored_titles() {
        let cfg = WikimediaConfig::default();
        let filter = WikiFilter::from_config(&cfg).unwrap();

        // Bot edit -> dropped
        let bot = r#"{"wiki":"enwiki","type":"edit","bot":true,"namespace":0,"title":"Earthquake","user":"Bot1","timestamp":1734500000}"#;
        assert!(filter.parse_and_filter(bot).is_none());

        // Non-main namespace -> dropped
        let talk = r#"{"wiki":"enwiki","type":"edit","bot":false,"namespace":1,"title":"Talk:Earthquake","user":"Alice","timestamp":1734500000}"#;
        assert!(filter.parse_and_filter(talk).is_none());

        // Different wiki -> dropped
        let fr = r#"{"wiki":"frwiki","type":"edit","bot":false,"namespace":0,"title":"Paris","user":"Alice","timestamp":1734500000}"#;
        assert!(filter.parse_and_filter(fr).is_none());

        // Ignored title pattern -> dropped
        let deaths = r#"{"wiki":"enwiki","type":"edit","bot":false,"namespace":0,"title":"Deaths in 2026","user":"Alice","timestamp":1734500000}"#;
        assert!(filter.parse_and_filter(deaths).is_none());

        // Valid human main-namespace edit -> kept
        let valid = r#"{"wiki":"enwiki","type":"edit","bot":false,"namespace":0,"title":"Mount Fuji","user":"Alice","timestamp":1734500000,"comment":"Updated eruption status"}"#;
        let evt = filter.parse_and_filter(valid).unwrap();
        assert_eq!(evt.title, "Mount Fuji");
        assert_eq!(evt.user, "Alice");
        assert_eq!(evt.comment, "Updated eruption status");
    }

    #[tokio::test]
    async fn wikimedia_sse_ingester_sends_user_agent_and_streams_events() {
        let captured_ua = Arc::new(Mutex::new(None::<String>));
        let ua_state = captured_ua.clone();

        let app = Router::new().route(
            "/recentchange",
            get(move |headers: HeaderMap| {
                let ua_state = ua_state.clone();
                async move {
                    if let Some(ua) = headers.get(USER_AGENT).and_then(|v| v.to_str().ok()) {
                        *ua_state.lock().unwrap() = Some(ua.to_string());
                    }
                    let items = vec![
                        Ok::<SseEvent, Infallible>(SseEvent::default().data(
                            r#"{"wiki":"enwiki","type":"edit","bot":true,"namespace":0,"title":"Mount Fuji","user":"WikiBot","timestamp":1734500000}"#,
                        )),
                        Ok::<SseEvent, Infallible>(SseEvent::default().data(
                            r#"{"wiki":"enwiki","type":"edit","bot":false,"namespace":0,"title":"Mount Fuji","user":"HumanEditor","timestamp":1734500001,"comment":"Breaking update"}"#,
                        )),
                    ];
                    Sse::new(futures_util::stream::iter(items))
                }
            }),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cfg = WikimediaConfig {
            enabled: true,
            endpoint: format!("http://{addr}/recentchange"),
            ..WikimediaConfig::default()
        };
        let health = HealthRegistry::new();
        let (tx, mut rx) = mpsc::channel(16);
        let cancel = CancellationToken::new();

        let task_cancel = cancel.clone();
        let handle = tokio::spawn(run_wikimedia_ingester(
            cfg,
            "Klaxon/0.1 (https://example.local; test@example.com)".into(),
            health,
            tx,
            task_cancel,
        ));

        let received = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(received.title, "Mount Fuji");
        assert_eq!(received.user, "HumanEditor");

        cancel.cancel();
        let _ = handle.await;
        server.abort();

        assert_eq!(
            captured_ua.lock().unwrap().as_deref(),
            Some("Klaxon/0.1 (https://example.local; test@example.com)")
        );
    }
}
