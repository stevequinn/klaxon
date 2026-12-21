use crate::config::{
    JetstreamConfig, JetstreamMode, MAX_JETSTREAM_COLLECTIONS, MAX_JETSTREAM_DIDS, TopicConfig,
};
use crate::health::{HealthRegistry, IngesterCategory};
use crate::models::{RawEvent, SourceKind};
use crate::pipeline::topics::StreamKeywordFilter;
use crate::store::Store;
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use futures_util::{SinkExt, StreamExt};
use rand::Rng;
use serde::Deserialize;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use url::Url;

const JETSTREAM_CURSOR_KEY: &str = "jetstream";
const JETSTREAM_SUBPROTOCOL: &str = "xrpc.v1.json";
const CURSOR_FLUSH_EVENTS: usize = 500;
const CURSOR_FLUSH_INTERVAL: Duration = Duration::from_secs(5);
const WS_PING_INTERVAL: Duration = Duration::from_secs(60);
const MAX_RECONNECT_BACKOFF_SECS: u64 = 60;

#[derive(Debug, Deserialize)]
struct JetstreamFrame {
    #[serde(rename = "$type")]
    frame_type: Option<String>,
    seq: Option<i64>,
    did: Option<String>,
    time_us: Option<i64>,
    time: Option<String>,
    kind: Option<String>,
    commit: Option<JetstreamCommit>,
    /// `xrpc.v1.json` wraps event bodies inside a `payload` object.
    payload: Option<Box<JetstreamFrame>>,
}

#[derive(Debug, Deserialize)]
struct JetstreamCommit {
    operation: Option<String>,
    collection: Option<String>,
    rkey: Option<String>,
    record: Option<PostRecord>,
}

#[derive(Debug, Deserialize)]
struct PostRecord {
    text: Option<String>,
    #[serde(rename = "createdAt")]
    created_at: Option<String>,
}

/// Builds the Jetstream v2 subscription URL with `collections`, `kinds=commit`,
/// optional `dids` (in `curated_dids` mode), and optional `cursor`.
pub fn build_subscribe_url(
    base_endpoint: &str,
    cfg: &JetstreamConfig,
    cursor: Option<&str>,
) -> Result<Url> {
    let mut url = Url::parse(base_endpoint)
        .with_context(|| format!("invalid jetstream endpoint '{base_endpoint}'"))?;

    {
        let mut pairs = url.query_pairs_mut();
        for col in cfg.collections.iter().take(MAX_JETSTREAM_COLLECTIONS) {
            pairs.append_pair("collections", col);
        }
        pairs.append_pair("kinds", "commit");

        if cfg.mode == JetstreamMode::CuratedDids {
            for did in cfg.dids.iter().take(MAX_JETSTREAM_DIDS) {
                pairs.append_pair("dids", did);
            }
        }
        if let Some(c) = cursor {
            if !c.is_empty() {
                pairs.append_pair("cursor", c);
            }
        }
    }

    Ok(url)
}

#[derive(Debug)]
pub struct ParsedJetstreamFrame {
    pub cursor_seq: Option<i64>,
    pub event: Option<RawEvent>,
}

/// Parses a single Jetstream v2 JSON frame (supports both `xrpc.v1.json` `{ "$type": "message", "payload": ... }`
/// envelopes and flat `{ "seq": ..., "kind": "commit", ... }` payloads).
/// Only emits a `RawEvent` for `create` operations on `app.bsky.feed.post` with non-empty text.
pub fn parse_jetstream_message(
    payload: &str,
    mode: JetstreamMode,
    keyword_filter: Option<&StreamKeywordFilter>,
) -> Option<ParsedJetstreamFrame> {
    let outer: JetstreamFrame = serde_json::from_str(payload).ok()?;
    let outer_seq = outer.seq;
    let outer_time_us = outer.time_us;
    let env = match outer.payload {
        Some(inner) => *inner,
        None => outer,
    };

    let cursor_seq = env.seq.or(outer_seq).or(env.time_us).or(outer_time_us);

    let is_commit = env.kind.as_deref() == Some("commit")
        || env
            .frame_type
            .as_deref()
            .is_some_and(|t| t.ends_with("#commit"))
        || env.commit.is_some();

    if !is_commit {
        return Some(ParsedJetstreamFrame {
            cursor_seq,
            event: None,
        });
    }

    let Some(commit) = env.commit else {
        return Some(ParsedJetstreamFrame {
            cursor_seq,
            event: None,
        });
    };

    if commit.operation.as_deref() != Some("create") {
        return Some(ParsedJetstreamFrame {
            cursor_seq,
            event: None,
        });
    }

    let collection = commit.collection.as_deref()?;
    if collection != "app.bsky.feed.post" {
        return Some(ParsedJetstreamFrame {
            cursor_seq,
            event: None,
        });
    }

    let did = env.did?;
    let rkey = commit.rkey?;
    let record = commit.record?;
    let text = record.text.unwrap_or_default().trim().to_string();
    if text.is_empty() {
        return Some(ParsedJetstreamFrame {
            cursor_seq,
            event: None,
        });
    }

    if mode == JetstreamMode::FullStream {
        if let Some(filter) = keyword_filter {
            if !filter.is_match(&text) {
                return Some(ParsedJetstreamFrame {
                    cursor_seq,
                    event: None,
                });
            }
        }
    }

    let ingested_at = Utc::now();
    let published_at = record
        .created_at
        .as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc))
        .or_else(|| {
            env.time
                .as_deref()
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|dt| dt.with_timezone(&Utc))
        })
        .or_else(|| env.time_us.and_then(DateTime::<Utc>::from_timestamp_micros))
        .unwrap_or(ingested_at);

    let at_uri = format!("at://{did}/{collection}/{rkey}");
    let web_url = format!("https://bsky.app/profile/{did}/post/{rkey}");

    // First line (up to 160 chars) as headline, full text as body.
    let title: String = text
        .lines()
        .next()
        .unwrap_or(&text)
        .chars()
        .take(160)
        .collect();

    let raw = RawEvent {
        canonical_id: Some(at_uri),
        source_kind: SourceKind::Jetstream,
        source_name: format!("bsky:{did}"),
        source_domain: "bsky.app".to_string(),
        owner_group: Some(format!("bsky:{did}")),
        country: None,
        is_world_wire: mode == JetstreamMode::CuratedDids,
        title,
        body: text,
        url: web_url,
        published_at,
        ingested_at,
        hard_event: None,
    };

    Some(ParsedJetstreamFrame {
        cursor_seq,
        event: Some(raw),
    })
}

pub async fn run_jetstream_ingester(
    cfg: JetstreamConfig,
    topics: Vec<TopicConfig>,
    user_agent: String,
    store: Store,
    health: Arc<HealthRegistry>,
    tx: mpsc::Sender<RawEvent>,
    cancel: CancellationToken,
) {
    health
        .register_source("jetstream", IngesterCategory::Streaming)
        .await;

    if cfg.mode == JetstreamMode::CuratedDids && cfg.dids.is_empty() {
        warn!(
            "Jetstream is enabled in curated_dids mode with 0 DIDs configured; idling until shutdown"
        );
        cancel.cancelled().await;
        return;
    }

    let keyword_filter = if cfg.mode == JetstreamMode::FullStream {
        match StreamKeywordFilter::from_topics(&topics) {
            Ok(f) => Some(f),
            Err(err) => {
                health.record_error("jetstream", err.to_string()).await;
                return;
            }
        }
    } else {
        None
    };

    let mut endpoints = vec![cfg.endpoint.clone()];
    if let Some(fb) = &cfg.fallback_endpoint {
        if fb != &cfg.endpoint {
            endpoints.push(fb.clone());
        }
    }

    let mut endpoint_idx: usize = 0;
    let mut consecutive_failures: u32 = 0;

    info!(
        mode = ?cfg.mode,
        dids = cfg.dids.len(),
        endpoint = %cfg.endpoint,
        "starting Bluesky Jetstream v2 ingester"
    );

    loop {
        if cancel.is_cancelled() {
            break;
        }

        let current_cursor = match store.get_cursor(JETSTREAM_CURSOR_KEY).await {
            Ok(c) => c,
            Err(err) => {
                warn!(error = %err, "failed to load jetstream cursor from SQLite");
                None
            }
        };

        let base_ep = &endpoints[endpoint_idx % endpoints.len()];
        let subscribe_url = match build_subscribe_url(base_ep, &cfg, current_cursor.as_deref()) {
            Ok(u) => u,
            Err(err) => {
                health.record_error("jetstream", err.to_string()).await;
                warn!(error = %err, "invalid jetstream subscribe URL");
                return;
            }
        };

        let mut req = match subscribe_url.as_str().into_client_request() {
            Ok(r) => r,
            Err(err) => {
                health.record_error("jetstream", err.to_string()).await;
                warn!(error = %err, "failed to build jetstream WS request");
                return;
            }
        };

        req.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            HeaderValue::from_static(JETSTREAM_SUBPROTOCOL),
        );
        if let Ok(ua) = HeaderValue::from_str(&user_agent) {
            req.headers_mut().insert("User-Agent", ua);
        }

        debug!(url = %subscribe_url, "connecting to Bluesky Jetstream v2");

        let ws_result = tokio::select! {
            _ = cancel.cancelled() => {
                info!("Jetstream ingester shutting down");
                return;
            }
            res = connect_async(req) => res,
        };

        let (mut ws_stream, _resp) = match ws_result {
            Ok(pair) => {
                consecutive_failures = 0;
                health.record_poll_ok("jetstream").await;
                info!(endpoint = %base_ep, cursor = ?current_cursor, "connected to Jetstream v2");
                pair
            }
            Err(err) => {
                health.record_error("jetstream", err.to_string()).await;
                warn!(endpoint = %base_ep, error = %err, "Jetstream v2 connection failed");
                endpoint_idx = endpoint_idx.wrapping_add(1);
                consecutive_failures = consecutive_failures.saturating_add(1);
                sleep_backoff(consecutive_failures, &cancel).await;
                continue;
            }
        };

        let mut latest_seq: Option<i64> = None;
        let mut last_flushed_seq: Option<i64> = None;
        let mut events_since_flush: usize = 0;
        let mut last_flush_at = Instant::now();
        let mut flush_tick = tokio::time::interval(CURSOR_FLUSH_INTERVAL);
        flush_tick.tick().await;
        let mut ping_tick = tokio::time::interval(WS_PING_INTERVAL);
        ping_tick.tick().await;

        let mut stream_had_events = false;

        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    flush_cursor(&store, latest_seq, &mut last_flushed_seq).await;
                    let _ = ws_stream.close(None).await;
                    info!("Jetstream ingester shutting down cleanly");
                    return;
                }
                _ = flush_tick.tick() => {
                    if latest_seq != last_flushed_seq {
                        flush_cursor(&store, latest_seq, &mut last_flushed_seq).await;
                        events_since_flush = 0;
                        last_flush_at = Instant::now();
                    }
                }
                _ = ping_tick.tick() => {
                    if let Err(err) = ws_stream.send(Message::Ping(Vec::new().into())).await {
                        health.record_error("jetstream", err.to_string()).await;
                        warn!(error = %err, "Jetstream keepalive ping failed; reconnecting");
                        break;
                    }
                }
                maybe_msg = ws_stream.next() => {
                    match maybe_msg {
                        Some(Ok(Message::Text(text))) => {
                            stream_had_events = true;
                            health.record_seen("jetstream").await;

                            if let Some(parsed) = parse_jetstream_message(
                                text.as_ref(),
                                cfg.mode,
                                keyword_filter.as_ref(),
                            ) {
                                if let Some(seq) = parsed.cursor_seq {
                                    latest_seq = Some(seq);
                                    events_since_flush += 1;
                                }

                                if let Some(raw_event) = parsed.event {
                                    tokio::select! {
                                        _ = cancel.cancelled() => {
                                            flush_cursor(&store, latest_seq, &mut last_flushed_seq).await;
                                            let _ = ws_stream.close(None).await;
                                            return;
                                        }
                                        res = tx.send(raw_event) => {
                                            if res.is_err() {
                                                flush_cursor(&store, latest_seq, &mut last_flushed_seq).await;
                                                return;
                                            }
                                        }
                                    }
                                }

                                if events_since_flush >= CURSOR_FLUSH_EVENTS
                                    || last_flush_at.elapsed() >= CURSOR_FLUSH_INTERVAL
                                {
                                    flush_cursor(&store, latest_seq, &mut last_flushed_seq).await;
                                    events_since_flush = 0;
                                    last_flush_at = Instant::now();
                                }
                            } else {
                                debug!(sample = %text.as_str().chars().take(180).collect::<String>(), "unrecognized Jetstream text frame");
                            }
                        }
                        Some(Ok(Message::Binary(bytes))) => {
                            if let Ok(text) = std::str::from_utf8(bytes.as_ref()) {
                                stream_had_events = true;
                                health.record_seen("jetstream").await;
                                if let Some(parsed) = parse_jetstream_message(
                                    text,
                                    cfg.mode,
                                    keyword_filter.as_ref(),
                                ) {
                                    if let Some(seq) = parsed.cursor_seq {
                                        latest_seq = Some(seq);
                                        events_since_flush += 1;
                                    }
                                    if let Some(raw_event) = parsed.event {
                                        tokio::select! {
                                            _ = cancel.cancelled() => {
                                                flush_cursor(&store, latest_seq, &mut last_flushed_seq).await;
                                                let _ = ws_stream.close(None).await;
                                                return;
                                            }
                                            res = tx.send(raw_event) => {
                                                if res.is_err() {
                                                    flush_cursor(&store, latest_seq, &mut last_flushed_seq).await;
                                                    return;
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => {
                            // Live WebSocket keepalive proves the connection is healthy even when
                            // curated DIDs are quiet during off-peak hours.
                            health.record_seen("jetstream").await;
                        }
                        Some(Ok(Message::Frame(_))) => {}
                        Some(Ok(Message::Close(_))) => {
                            warn!("Jetstream WebSocket closed by server; reconnecting");
                            break;
                        }
                        Some(Err(err)) => {
                            health.record_error("jetstream", err.to_string()).await;
                            warn!(error = %err, "Jetstream WebSocket error; reconnecting");
                            break;
                        }
                        None => {
                            warn!("Jetstream WebSocket stream ended; reconnecting");
                            break;
                        }
                    }
                }
            }
        }

        // Persist latest seq before reconnecting so reconnect resumes at ?cursor=<latest_seq>
        flush_cursor(&store, latest_seq, &mut last_flushed_seq).await;

        if stream_had_events {
            consecutive_failures = 0;
        } else {
            consecutive_failures = consecutive_failures.saturating_add(1);
            endpoint_idx = endpoint_idx.wrapping_add(1);
        }
        sleep_backoff(consecutive_failures, &cancel).await;
    }
}

async fn flush_cursor(store: &Store, latest_seq: Option<i64>, last_flushed_seq: &mut Option<i64>) {
    if let Some(seq) = latest_seq {
        if *last_flushed_seq != Some(seq) {
            let now = Utc::now().timestamp();
            if let Err(err) = store
                .set_cursor(JETSTREAM_CURSOR_KEY, &seq.to_string(), now)
                .await
            {
                warn!(error = %err, seq, "failed to persist jetstream cursor");
            } else {
                *last_flushed_seq = Some(seq);
            }
        }
    }
}

async fn sleep_backoff(failures: u32, cancel: &CancellationToken) {
    let delay_ms = if failures == 0 {
        250
    } else {
        let exp = failures.clamp(1, 6);
        let secs = (1_u64 << (exp - 1)).min(MAX_RECONNECT_BACKOFF_SECS);
        let jitter_ms = rand::thread_rng().gen_range(0..=500_u64);
        secs * 1000 + jitter_ms
    };
    tokio::select! {
        _ = cancel.cancelled() => {}
        _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::dedup::DedupStage;
    use std::sync::Mutex;
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_hdr_async;
    use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

    #[test]
    fn jetstream_parses_xrpc_v1_json_wrapped_payload_envelope() {
        let wrapped = r#"{
          "$type": "message",
          "payload": {
            "$type": "network.bsky.jetstream.subscribeEvents#commit",
            "seq": 987654321,
            "did": "did:plc:a67zdrt4nl2tv2qojpngogbq",
            "time": "2026-12-21T01:00:00Z",
            "commit": {
              "rev": "3lxi2example",
              "operation": "create",
              "collection": "app.bsky.feed.post",
              "rkey": "3abc123xyz",
              "record": {
                "$type": "app.bsky.feed.post",
                "text": "Breaking update from AP News",
                "createdAt": "2026-12-21T01:00:00Z"
              }
            }
          }
        }"#;

        let parsed =
            parse_jetstream_message(wrapped, JetstreamMode::CuratedDids, None).expect("parsed");
        assert_eq!(parsed.cursor_seq, Some(987654321));
        let ev = parsed.event.expect("should emit RawEvent");
        assert_eq!(ev.title, "Breaking update from AP News");
        assert_eq!(
            ev.canonical_id.as_deref(),
            Some("at://did:plc:a67zdrt4nl2tv2qojpngogbq/app.bsky.feed.post/3abc123xyz")
        );
    }

    #[tokio::test]
    async fn jetstream_parses_v2_commits_persists_cursor_reconnects_and_dedups() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let observed_requests = Arc::new(Mutex::new(Vec::<(String, Option<String>)>::new()));
        let req_log = observed_requests.clone();

        let server = tokio::spawn(async move {
            for conn_num in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let req_log_inner = req_log.clone();

                let callback = move |req: &Request, mut resp: Response| {
                    let uri = req.uri().to_string();
                    let proto = req
                        .headers()
                        .get("Sec-WebSocket-Protocol")
                        .and_then(|v| v.to_str().ok())
                        .map(String::from);
                    req_log_inner.lock().unwrap().push((uri, proto));
                    resp.headers_mut().insert(
                        "Sec-WebSocket-Protocol",
                        HeaderValue::from_static(JETSTREAM_SUBPROTOCOL),
                    );
                    Ok(resp)
                };

                let mut ws = accept_hdr_async(stream, callback).await.unwrap();
                if conn_num == 0 {
                    // Send two create commits + one delete commit, then drop connection
                    let msg1 = r#"{"seq":100,"did":"did:plc:journalist1","time_us":1734500000000000,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","rkey":"post1","record":{"text":"Breaking: volcano alert in Iceland","createdAt":"2026-12-18T03:00:00Z"}}}"#;
                    let msg2 = r#"{"seq":101,"did":"did:plc:journalist1","time_us":1734500001000000,"kind":"commit","commit":{"operation":"delete","collection":"app.bsky.feed.post","rkey":"post_old"}}"#;
                    let msg3 = r#"{"seq":102,"did":"did:plc:journalist1","time_us":1734500002000000,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","rkey":"post2","record":{"text":"Second update from Reykjavik","createdAt":"2026-12-18T03:01:00Z"}}}"#;
                    ws.send(Message::Text(msg1.into())).await.unwrap();
                    ws.send(Message::Text(msg2.into())).await.unwrap();
                    ws.send(Message::Text(msg3.into())).await.unwrap();
                    ws.send(Message::Close(None)).await.unwrap();
                } else {
                    // Reconnect: inclusive replay of seq 102 (duplicate at:// URI) + new seq 103
                    let replay = r#"{"seq":102,"did":"did:plc:journalist1","time_us":1734500002000000,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","rkey":"post2","record":{"text":"Second update from Reykjavik","createdAt":"2026-12-18T03:01:00Z"}}}"#;
                    let msg4 = r#"{"seq":103,"did":"did:plc:journalist1","time_us":1734500003000000,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","rkey":"post3","record":{"text":"Third update: flights resuming","createdAt":"2026-12-18T03:02:00Z"}}}"#;
                    ws.send(Message::Text(replay.into())).await.unwrap();
                    ws.send(Message::Text(msg4.into())).await.unwrap();
                    // Keep open until client shuts down
                    let _ = ws.next().await;
                }
            }
        });

        let store = Store::connect(":memory:").await.unwrap();
        let health = HealthRegistry::new();
        let cfg = JetstreamConfig {
            enabled: true,
            endpoint: format!("ws://{addr}/xrpc/network.bsky.jetstream.subscribeEvents"),
            fallback_endpoint: None,
            mode: JetstreamMode::CuratedDids,
            dids: vec!["did:plc:journalist1".into()],
            collections: vec!["app.bsky.feed.post".into()],
        };

        let (tx, mut rx) = mpsc::channel(32);
        let cancel = CancellationToken::new();

        let task = tokio::spawn(run_jetstream_ingester(
            cfg,
            vec![],
            "KlaxonTest/0.1".into(),
            store.clone(),
            health.clone(),
            tx,
            cancel.clone(),
        ));

        // Receive 4 RawEvents (post1, post2, replayed post2, post3) — delete was ignored
        let mut received = Vec::new();
        for _ in 0..4 {
            let ev = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("timed out waiting for jetstream event")
                .expect("channel closed unexpectedly");
            received.push(ev);
        }

        // Graceful shutdown
        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("jetstream task did not shut down cleanly")
            .unwrap();
        server.abort();

        // Verify requests: subprotocol + reconnect with ?cursor=102
        {
            let reqs = observed_requests.lock().unwrap();
            assert_eq!(reqs.len(), 2);
            assert_eq!(reqs[0].1.as_deref(), Some(JETSTREAM_SUBPROTOCOL));
            assert!(reqs[0].0.contains("collections=app.bsky.feed.post"));
            assert!(reqs[0].0.contains("kinds=commit"));
            assert!(reqs[0].0.contains("dids=did%3Aplc%3Ajournalist1"));
            assert!(!reqs[0].0.contains("cursor="));

            assert_eq!(reqs[1].1.as_deref(), Some(JETSTREAM_SUBPROTOCOL));
            assert!(
                reqs[1].0.contains("cursor=102"),
                "reconnect URI was: {}",
                reqs[1].0
            );
        }

        // Verify persisted cursor in SQLite is 103
        assert_eq!(
            store
                .get_cursor(JETSTREAM_CURSOR_KEY)
                .await
                .unwrap()
                .as_deref(),
            Some("103")
        );

        // Verify Stage 1 idempotency drops the inclusive replay of post2 by at:// URI
        let mut dedup = DedupStage::new(store, health).await.unwrap();
        let mut unique_posts = Vec::new();
        for raw in received {
            if let Some(norm) = dedup.process(raw).await.unwrap() {
                unique_posts.push(norm);
            }
        }
        assert_eq!(unique_posts.len(), 3);
    }
}
