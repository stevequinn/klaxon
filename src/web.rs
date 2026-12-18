use crate::health::{HealthRegistry, MetricsSnapshot, SourceStatus};
use crate::models::AlertMessage;
use crate::store::Store;
use anyhow::{Context, Result};
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::routing::get;
use axum::{Json, Router};
use futures_util::Stream;
use serde::Serialize;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

#[derive(Clone)]
pub struct WebState {
    pub store: Store,
    pub health: Arc<HealthRegistry>,
    pub sse_tx: broadcast::Sender<AlertMessage>,
}

#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
    pub db_ok: bool,
    pub sources: Vec<SourceStatus>,
}

pub fn build_router(state: WebState) -> Router {
    Router::new()
        .route("/healthz", get(healthz_handler))
        .route("/metrics", get(metrics_handler))
        .route("/events", get(events_sse_handler))
        .with_state(state)
}

async fn healthz_handler(State(state): State<WebState>) -> (StatusCode, Json<HealthResponse>) {
    let db_ok = state.store.health_check().await.is_ok();
    let sources = state.health.snapshot_sources().await;
    let status = if db_ok { "ok" } else { "degraded" };
    let code = if db_ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        code,
        Json(HealthResponse {
            status,
            db_ok,
            sources,
        }),
    )
}

async fn metrics_handler(State(state): State<WebState>) -> Json<MetricsSnapshot> {
    Json(state.health.snapshot_metrics().await)
}

async fn events_sse_handler(
    State(state): State<WebState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = state.sse_tx.subscribe();
    let stream = BroadcastStream::new(rx).filter_map(|item| match item {
        Ok(alert) => match serde_json::to_string(&alert) {
            Ok(json) => Some(Ok(Event::default().event("alert").data(json))),
            Err(_) => None,
        },
        Err(_) => None,
    });

    Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keep-alive"),
    )
}

pub async fn run_http_server(
    bind_addr: String,
    state: WebState,
    cancel: CancellationToken,
) -> Result<()> {
    let listener = TcpListener::bind(&bind_addr)
        .await
        .with_context(|| format!("failed to bind ops HTTP server on {bind_addr}"))?;
    let router = build_router(state);
    info!(bind = %bind_addr, "ops HTTP server listening (/healthz, /metrics, /events)");

    if let Err(err) = axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            cancel.cancelled().await;
            info!("ops HTTP server shutting down");
        })
        .await
    {
        warn!(error = %err, "ops HTTP server exited with error");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::health::IngesterCategory;
    use crate::models::{AlertTier, SourceKind};
    use axum::body::Body;
    use axum::http::Request;
    use chrono::Utc;
    use tokio::sync::mpsc;
    use tower::ServiceExt;

    #[tokio::test]
    async fn healthz_and_metrics_endpoints_return_valid_json() {
        let store = Store::connect(":memory:").await.unwrap();
        let health = HealthRegistry::new();
        health
            .register_source("rss:BBC World", IngesterCategory::Polling)
            .await;
        health.record_seen("rss:BBC World").await;
        health.inc_ingested();
        health.inc_alerts_sent();

        let (tx, _rx) = mpsc::channel::<u8>(16);
        tx.send(1).await.unwrap();
        health.register_channel_probe("stage1", tx).await;

        let (sse_tx, _) = broadcast::channel(16);
        let app = build_router(WebState {
            store,
            health,
            sse_tx,
        });

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/healthz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1024 * 64)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["status"], "ok");
        assert_eq!(json["db_ok"], true);
        assert_eq!(json["sources"][0]["name"], "rss:BBC World");

        let resp_m = app
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_m.status(), StatusCode::OK);
        let body_m = axum::body::to_bytes(resp_m.into_body(), 1024 * 64)
            .await
            .unwrap();
        let json_m: serde_json::Value = serde_json::from_slice(&body_m).unwrap();
        assert_eq!(json_m["events_ingested"], 1);
        assert_eq!(json_m["alerts_sent"], 1);
        assert_eq!(json_m["channels"][0]["depth"], 1);
        assert_eq!(json_m["channels"][0]["capacity"], 16);
    }

    #[tokio::test]
    async fn events_sse_streams_live_alerts() {
        let store = Store::connect(":memory:").await.unwrap();
        let health = HealthRegistry::new();
        let (sse_tx, _) = broadcast::channel(16);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let router = build_router(WebState {
            store,
            health,
            sse_tx: sse_tx.clone(),
        });
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let client = reqwest::Client::new();
        let mut resp = client
            .get(format!("http://{addr}/events"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK);

        // Give subscriber a brief moment to register
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = sse_tx.send(AlertMessage {
            dedup_key: "sse1".into(),
            rule_id: "topic:test".into(),
            tier: AlertTier::Normal,
            title: "Live SSE Test".into(),
            summary: "Hello SSE".into(),
            url: "https://example.com".into(),
            source_name: "Test".into(),
            source_kind: SourceKind::Rss,
            created_at: Utc::now(),
            bypass_quiet_hours: false,
            related_urls: vec![],
            is_health_alert: false,
            sync_context: None,
        });

        let chunk = tokio::time::timeout(Duration::from_secs(3), resp.chunk())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let text = String::from_utf8_lossy(&chunk);
        assert!(text.contains("Live SSE Test"), "got SSE chunk: {text}");

        server.abort();
    }
}
