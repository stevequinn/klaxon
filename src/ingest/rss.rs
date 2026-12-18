use crate::config::{FeedConfig, FeedRole};
use crate::health::{HealthRegistry, IngesterCategory};
use crate::models::{FeedState, RawEvent, SourceKind};
use crate::pipeline::dedup::extract_domain;
use crate::store::Store;
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use rand::Rng;
use reqwest::header::{ETAG, IF_MODIFIED_SINCE, IF_NONE_MATCH, LAST_MODIFIED, RETRY_AFTER};
use reqwest::{Client, StatusCode};
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

const MAX_BACKOFF_SECS: u64 = 15 * 60;
const STARTUP_JITTER_MAX_SECS: u64 = 15;

#[derive(Debug, PartialEq, Eq)]
pub enum PollOutcome {
    NotModified,
    Fetched { items: usize },
    RateLimited { retry_after_secs: u64 },
    Error { backoff_secs: u64 },
}

pub fn parse_retry_after(value: &str) -> Option<u64> {
    let trimmed = value.trim();
    if let Ok(secs) = trimmed.parse::<u64>() {
        return Some(secs);
    }
    if let Ok(target) = httpdate::parse_http_date(trimmed) {
        if let Ok(diff) = target.duration_since(SystemTime::now()) {
            return Some(diff.as_secs().max(1));
        }
    }
    None
}

pub fn compute_backoff_secs(base_interval: u64, error_count: i64) -> u64 {
    let exp = error_count.clamp(1, 10) as u32;
    let factor = 1_u64.checked_shl(exp - 1).unwrap_or(u64::MAX);
    base_interval.saturating_mul(factor).min(MAX_BACKOFF_SECS)
}

pub async fn poll_feed_once(
    client: &Client,
    feed: &FeedConfig,
    store: &Store,
    health: &HealthRegistry,
    tx: &mpsc::Sender<RawEvent>,
    cancel: &CancellationToken,
) -> Result<PollOutcome> {
    let health_key = format!("rss:{}", feed.name);
    let now = Utc::now().timestamp();
    let existing = store.get_feed_state(&feed.url).await?;

    let mut req = client.get(&feed.url);
    if let Some(state) = &existing {
        if let Some(etag) = &state.etag {
            req = req.header(IF_NONE_MATCH, etag);
        }
        if let Some(lm) = &state.last_modified {
            req = req.header(IF_MODIFIED_SINCE, lm);
        }
    }

    let resp = match req.send().await {
        Ok(r) => r,
        Err(err) => {
            let err_count = existing.as_ref().map_or(1, |s| s.error_count + 1);
            let backoff = compute_backoff_secs(feed.interval_secs, err_count);
            let new_state = FeedState {
                feed_url: feed.url.clone(),
                etag: existing.as_ref().and_then(|s| s.etag.clone()),
                last_modified: existing.as_ref().and_then(|s| s.last_modified.clone()),
                last_ok_at: existing.as_ref().and_then(|s| s.last_ok_at),
                error_count: err_count,
                next_poll_at: now + backoff as i64,
            };
            let _ = store.upsert_feed_state(&new_state).await;
            health.record_error(&health_key, err.to_string()).await;
            warn!(feed = %feed.name, error = %err, backoff_secs = backoff, "RSS poll transport error");
            return Ok(PollOutcome::Error {
                backoff_secs: backoff,
            });
        }
    };

    let status = resp.status();
    if status == StatusCode::NOT_MODIFIED {
        let new_state = FeedState {
            feed_url: feed.url.clone(),
            etag: resp
                .headers()
                .get(ETAG)
                .and_then(|v| v.to_str().ok())
                .map(String::from)
                .or_else(|| existing.as_ref().and_then(|s| s.etag.clone())),
            last_modified: resp
                .headers()
                .get(LAST_MODIFIED)
                .and_then(|v| v.to_str().ok())
                .map(String::from)
                .or_else(|| existing.as_ref().and_then(|s| s.last_modified.clone())),
            last_ok_at: Some(now),
            error_count: 0,
            next_poll_at: now + feed.interval_secs as i64,
        };
        store.upsert_feed_state(&new_state).await?;
        health.record_poll_ok(&health_key).await;
        debug!(feed = %feed.name, "RSS feed returned 304 Not Modified");
        return Ok(PollOutcome::NotModified);
    }

    if status == StatusCode::TOO_MANY_REQUESTS || status == StatusCode::SERVICE_UNAVAILABLE {
        let err_count = existing.as_ref().map_or(1, |s| s.error_count + 1);
        let retry_after = resp
            .headers()
            .get(RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_retry_after)
            .unwrap_or_else(|| compute_backoff_secs(feed.interval_secs, err_count))
            .min(MAX_BACKOFF_SECS);

        let new_state = FeedState {
            feed_url: feed.url.clone(),
            etag: existing.as_ref().and_then(|s| s.etag.clone()),
            last_modified: existing.as_ref().and_then(|s| s.last_modified.clone()),
            last_ok_at: existing.as_ref().and_then(|s| s.last_ok_at),
            error_count: err_count,
            next_poll_at: now + retry_after as i64,
        };
        store.upsert_feed_state(&new_state).await?;
        health
            .record_error(&health_key, format!("HTTP {status}"))
            .await;
        warn!(feed = %feed.name, status = %status, retry_after_secs = retry_after, "RSS feed rate-limited/unavailable");
        return Ok(PollOutcome::RateLimited {
            retry_after_secs: retry_after,
        });
    }

    if !status.is_success() {
        let err_count = existing.as_ref().map_or(1, |s| s.error_count + 1);
        let backoff = compute_backoff_secs(feed.interval_secs, err_count);
        let new_state = FeedState {
            feed_url: feed.url.clone(),
            etag: existing.as_ref().and_then(|s| s.etag.clone()),
            last_modified: existing.as_ref().and_then(|s| s.last_modified.clone()),
            last_ok_at: existing.as_ref().and_then(|s| s.last_ok_at),
            error_count: err_count,
            next_poll_at: now + backoff as i64,
        };
        store.upsert_feed_state(&new_state).await?;
        health
            .record_error(&health_key, format!("HTTP {status}"))
            .await;
        warn!(feed = %feed.name, status = %status, backoff_secs = backoff, "RSS feed returned HTTP error");
        return Ok(PollOutcome::Error {
            backoff_secs: backoff,
        });
    }

    let etag = resp
        .headers()
        .get(ETAG)
        .and_then(|v| v.to_str().ok())
        .map(String::from);
    let last_modified = resp
        .headers()
        .get(LAST_MODIFIED)
        .and_then(|v| v.to_str().ok())
        .map(String::from);

    let bytes = match resp.bytes().await {
        Ok(b) => b,
        Err(err) => {
            let err_count = existing.as_ref().map_or(1, |s| s.error_count + 1);
            let backoff = compute_backoff_secs(feed.interval_secs, err_count);
            health.record_error(&health_key, err.to_string()).await;
            return Ok(PollOutcome::Error {
                backoff_secs: backoff,
            });
        }
    };

    let parsed = match feed_rs::parser::parse(&bytes[..]) {
        Ok(f) => f,
        Err(err) => {
            let err_count = existing.as_ref().map_or(1, |s| s.error_count + 1);
            let backoff = compute_backoff_secs(feed.interval_secs, err_count);
            let new_state = FeedState {
                feed_url: feed.url.clone(),
                etag: existing.as_ref().and_then(|s| s.etag.clone()),
                last_modified: existing.as_ref().and_then(|s| s.last_modified.clone()),
                last_ok_at: existing.as_ref().and_then(|s| s.last_ok_at),
                error_count: err_count,
                next_poll_at: now + backoff as i64,
            };
            let _ = store.upsert_feed_state(&new_state).await;
            health
                .record_error(&health_key, format!("parse error: {err}"))
                .await;
            warn!(feed = %feed.name, error = %err, "failed to parse RSS/Atom feed");
            return Ok(PollOutcome::Error {
                backoff_secs: backoff,
            });
        }
    };

    let feed_domain = extract_domain(&feed.url);
    let is_world_wire = feed.role == FeedRole::WorldWire;
    let ingested_at = Utc::now();
    let mut emitted = 0_usize;

    for entry in parsed.entries {
        let title = entry
            .title
            .map(|t| t.content)
            .unwrap_or_default()
            .trim()
            .to_string();
        if title.is_empty() {
            continue;
        }

        let entry_url = entry
            .links
            .first()
            .map(|l| l.href.clone())
            .filter(|u| !u.is_empty())
            .unwrap_or_else(|| feed.url.clone());

        let canonical_id = if entry_url == feed.url && !entry.id.is_empty() {
            Some(format!("rss:{}:{}", feed.url, entry.id))
        } else {
            None
        };

        let body = entry
            .summary
            .map(|s| s.content)
            .or_else(|| entry.content.and_then(|c| c.body))
            .unwrap_or_default();

        let published_at: DateTime<Utc> = entry.published.or(entry.updated).unwrap_or(ingested_at);

        let domain = {
            let d = extract_domain(&entry_url);
            if d == "unknown" {
                feed_domain.clone()
            } else {
                d
            }
        };

        let raw = RawEvent {
            canonical_id,
            source_kind: SourceKind::Rss,
            source_name: feed.name.clone(),
            source_domain: domain,
            owner_group: feed.owner_group.clone(),
            country: feed.country.clone(),
            is_world_wire,
            title,
            body,
            url: entry_url,
            published_at,
            ingested_at,
            hard_event: None,
        };

        tokio::select! {
            _ = cancel.cancelled() => break,
            res = tx.send(raw) => {
                if res.is_err() {
                    break;
                }
                emitted += 1;
            }
        }
    }

    let new_state = FeedState {
        feed_url: feed.url.clone(),
        etag: etag.or_else(|| existing.as_ref().and_then(|s| s.etag.clone())),
        last_modified: last_modified
            .or_else(|| existing.as_ref().and_then(|s| s.last_modified.clone())),
        last_ok_at: Some(now),
        error_count: 0,
        next_poll_at: now + feed.interval_secs as i64,
    };
    store.upsert_feed_state(&new_state).await?;
    if emitted > 0 {
        health.record_seen(&health_key).await;
    } else {
        health.record_poll_ok(&health_key).await;
    }

    debug!(feed = %feed.name, items = emitted, "RSS feed polled");
    Ok(PollOutcome::Fetched { items: emitted })
}

pub async fn run_feed_poller(
    feed: FeedConfig,
    user_agent: String,
    store: Store,
    health: Arc<HealthRegistry>,
    tx: mpsc::Sender<RawEvent>,
    cancel: CancellationToken,
) {
    let health_key = format!("rss:{}", feed.name);
    health
        .register_source(health_key.clone(), IngesterCategory::Polling)
        .await;

    let client = match Client::builder()
        .user_agent(&user_agent)
        .timeout(Duration::from_secs(20))
        .build()
        .context("failed to build RSS HTTP client")
    {
        Ok(c) => c,
        Err(err) => {
            health.record_error(&health_key, err.to_string()).await;
            return;
        }
    };

    let jitter_secs = rand::thread_rng().gen_range(0..=STARTUP_JITTER_MAX_SECS);
    if jitter_secs > 0 {
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = tokio::time::sleep(Duration::from_secs(jitter_secs)) => {}
        }
    }

    info!(feed = %feed.name, url = %feed.url, interval_secs = feed.interval_secs, "starting RSS poller");

    loop {
        if cancel.is_cancelled() {
            break;
        }

        let wait_secs = match poll_feed_once(&client, &feed, &store, &health, &tx, &cancel).await {
            Ok(PollOutcome::NotModified) | Ok(PollOutcome::Fetched { .. }) => feed.interval_secs,
            Ok(PollOutcome::RateLimited { retry_after_secs }) => retry_after_secs,
            Ok(PollOutcome::Error { backoff_secs }) => backoff_secs,
            Err(err) => {
                health.record_error(&health_key, err.to_string()).await;
                warn!(feed = %feed.name, error = %err, "RSS poller persistence error");
                feed.interval_secs
            }
        };

        let jitter = rand::thread_rng().gen_range(0..=3_u64);
        tokio::select! {
            _ = cancel.cancelled() => {
                info!(feed = %feed.name, "RSS poller shutting down");
                break;
            }
            _ = tokio::time::sleep(Duration::from_secs(wait_secs.saturating_add(jitter))) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::http::{HeaderMap, HeaderValue, StatusCode};
    use axum::response::IntoResponse;
    use axum::routing::get;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;

    const SAMPLE_RSS: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>Test Wire</title>
    <link>https://wire.example.com</link>
    <description>Sample</description>
    <item>
      <title>Major summit opens in Geneva</title>
      <link>https://wire.example.com/news/summit-geneva?utm_source=rss</link>
      <description>Delegates gather in Geneva.</description>
    </item>
  </channel>
</rss>"#;

    #[tokio::test]
    async fn rss_poller_persists_etag_and_handles_304_without_reparsing() {
        let req_count = Arc::new(AtomicUsize::new(0));
        let counter = req_count.clone();

        let app = Router::new().route(
            "/rss.xml",
            get(move |headers: HeaderMap| {
                let counter = counter.clone();
                async move {
                    let n = counter.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        let mut resp_headers = HeaderMap::new();
                        resp_headers.insert(ETAG, HeaderValue::from_static("\"v1\""));
                        resp_headers.insert(
                            LAST_MODIFIED,
                            HeaderValue::from_static("Wed, 21 Oct 2025 07:28:00 GMT"),
                        );
                        (StatusCode::OK, resp_headers, SAMPLE_RSS).into_response()
                    } else {
                        assert_eq!(
                            headers.get(IF_NONE_MATCH).and_then(|v| v.to_str().ok()),
                            Some("\"v1\"")
                        );
                        assert_eq!(
                            headers.get(IF_MODIFIED_SINCE).and_then(|v| v.to_str().ok()),
                            Some("Wed, 21 Oct 2025 07:28:00 GMT")
                        );
                        // Return invalid XML body with 304 to prove body is NOT parsed
                        (StatusCode::NOT_MODIFIED, "NOT_XML_SHOULD_NOT_PARSE").into_response()
                    }
                }
            }),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let store = Store::connect(":memory:").await.unwrap();
        let health = HealthRegistry::new();
        health
            .register_source("rss:Test Wire", IngesterCategory::Polling)
            .await;

        let feed = FeedConfig {
            name: "Test Wire".into(),
            url: format!("http://{addr}/rss.xml"),
            interval_secs: 60,
            role: FeedRole::WorldWire,
            owner_group: Some("test_owner".into()),
            country: Some("US".into()),
        };

        let client = Client::new();
        let (tx, mut rx) = mpsc::channel(16);
        let cancel = CancellationToken::new();

        // First poll -> 200 OK, 1 item emitted
        let out1 = poll_feed_once(&client, &feed, &store, &health, &tx, &cancel)
            .await
            .unwrap();
        assert_eq!(out1, PollOutcome::Fetched { items: 1 });
        let ev = rx.recv().await.unwrap();
        assert_eq!(ev.title, "Major summit opens in Geneva");
        assert!(ev.is_world_wire);

        let st1 = store.get_feed_state(&feed.url).await.unwrap().unwrap();
        assert_eq!(st1.etag.as_deref(), Some("\"v1\""));
        assert!(st1.last_ok_at.is_some());

        // Second poll -> sends If-None-Match & If-Modified-Since, receives 304
        let out2 = poll_feed_once(&client, &feed, &store, &health, &tx, &cancel)
            .await
            .unwrap();
        assert_eq!(out2, PollOutcome::NotModified);
        assert!(rx.try_recv().is_err());

        let st2 = store.get_feed_state(&feed.url).await.unwrap().unwrap();
        assert_eq!(st2.error_count, 0);
        assert!(st2.last_ok_at.is_some());

        server.abort();
    }
}
