use axum::Router;
use axum::body::Bytes;
use axum::http::HeaderMap;
use axum::routing::post;
use chrono::Utc;
use klaxon::config::{
    Config, LlmConfig, NarrativeSyncConfig, TopicConfig, WikimediaConfig, WorldEventsConfig,
};
use klaxon::health::{HealthRegistry, IngesterCategory, WatchdogEvaluator};
use klaxon::models::{AlertMessage, AlertTier, RawEvent, SourceKind};
use klaxon::notify::{AlertRateLimiter, Notifier, QuietHoursPolicy};
use klaxon::pipeline::dedup::DedupStage;
use klaxon::pipeline::llm::LlmTriageGate;
use klaxon::pipeline::topics::TopicMatcher;
use klaxon::pipeline::world::WorldEventEngine;
use klaxon::pipeline::{run_dispatch_loop, run_stage2_detection};
use klaxon::store::Store;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct RecordingNotifier {
    received: Mutex<Vec<AlertMessage>>,
}

#[async_trait::async_trait]
impl Notifier for RecordingNotifier {
    fn name(&self) -> &'static str {
        "recording"
    }

    async fn send(&self, alert: &AlertMessage) -> anyhow::Result<()> {
        self.received.lock().unwrap().push(alert.clone());
        Ok(())
    }
}

#[test]
fn cli_validate_accepts_example_and_rejects_invalid_config() {
    let bin = env!("CARGO_BIN_EXE_klaxon");

    // Valid example config
    let ok = Command::new(bin)
        .args(["validate", "--config", "config.example.toml"])
        .output()
        .expect("failed to execute klaxon validate");
    assert!(
        ok.status.success(),
        "validate failed: {}",
        String::from_utf8_lossy(&ok.stderr)
    );

    // Invalid config file (bad regex)
    let tmp = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        tmp.path(),
        r#"
[ingesters.wikimedia]
enabled = true
ignored_title_patterns = ["(unclosed"]
"#,
    )
    .unwrap();

    let bad = Command::new(bin)
        .args(["validate", "--config", tmp.path().to_str().unwrap()])
        .output()
        .expect("failed to execute klaxon validate");
    assert!(!bad.status.success(), "invalid config should fail validate");
}

#[tokio::test]
async fn cli_test_notify_posts_to_mock_ntfy_server() {
    let hit = Arc::new(Mutex::new(None::<(String, String)>));
    let state = hit.clone();

    let app = Router::new().route(
        "/klaxon-ci-topic",
        post(move |headers: HeaderMap, body: Bytes| {
            let state = state.clone();
            async move {
                let prio = headers
                    .get("x-priority")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_string();
                let txt = String::from_utf8_lossy(&body).to_string();
                *state.lock().unwrap() = Some((prio, txt));
                "ok"
            }
        }),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let tmp = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        tmp.path(),
        format!(
            r#"
[notifiers.ntfy]
enabled = true
base_url = "http://{addr}"
topic = "klaxon-ci-topic"
"#
        ),
    )
    .unwrap();

    let bin = env!("CARGO_BIN_EXE_klaxon").to_string();
    let cfg_path = tmp.path().to_str().unwrap().to_string();
    let output = tokio::task::spawn_blocking(move || {
        Command::new(bin)
            .args(["test-notify", "--config", &cfg_path, "--tier", "high"])
            .output()
    })
    .await
    .unwrap()
    .unwrap();

    server.abort();

    assert!(
        output.status.success(),
        "test-notify failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let captured = hit
        .lock()
        .unwrap()
        .clone()
        .expect("ntfy did not receive POST");
    assert_eq!(captured.0, "4");
    assert!(captured.1.contains("test notification from Klaxon"));
}

#[tokio::test]
async fn end_to_end_pipeline_dedups_corroborates_and_dispatches() {
    let store = Store::connect(":memory:").await.unwrap();
    let health = HealthRegistry::new();
    let recorder = Arc::new(RecordingNotifier::default());

    let topics = vec![TopicConfig {
        id: "volcano".into(),
        any_keywords: vec!["volcano".into(), "eruption".into()],
        must_keywords: vec![],
        exclude_keywords: vec![],
        title_only: false,
        sources: vec![],
        tier: AlertTier::Normal,
        cooldown_secs: 0,
        bypass_quiet_hours: false,
    }];

    let dedup = DedupStage::new(store.clone(), health.clone())
        .await
        .unwrap();
    let matcher = TopicMatcher::compile(&topics).unwrap();
    let world = WorldEventEngine::new(
        &WorldEventsConfig::default(),
        &WikimediaConfig::default(),
        &NarrativeSyncConfig {
            enabled: false,
            ..NarrativeSyncConfig::default()
        },
        vec![],
    );
    let llm = LlmTriageGate::new(LlmConfig::default(), "KlaxonTest/0.1").unwrap();
    let cfg = Config::parse_toml("").unwrap();
    let quiet = QuietHoursPolicy::from_config(&cfg).unwrap();
    let limiter = AlertRateLimiter::from_config(&cfg);

    let (raw_tx, raw_rx) = mpsc::channel(32);
    let (_wiki_tx, wiki_rx) = mpsc::channel(32);
    let (norm_tx, norm_rx) = mpsc::channel(32);
    let (stage2_tx, stage2_rx) = mpsc::channel(32);
    let (dispatch_tx, dispatch_rx) = mpsc::channel(32);
    let (sse_tx, mut sse_rx) = broadcast::channel(32);
    let cancel = CancellationToken::new();

    let t1 = tokio::spawn(dedup.run(raw_rx, norm_tx, cancel.clone()));
    let t2 = tokio::spawn(run_stage2_detection(
        norm_rx,
        wiki_rx,
        stage2_tx,
        matcher,
        world,
        cancel.clone(),
    ));
    let t3 = tokio::spawn(llm.run(stage2_rx, dispatch_tx, health.clone(), cancel.clone()));
    let t4 = tokio::spawn(run_dispatch_loop(
        dispatch_rx,
        vec![recorder.clone()],
        quiet,
        limiter,
        store.clone(),
        health.clone(),
        sse_tx,
        cancel.clone(),
    ));

    // Send 3 syndicated/independent wire headlines from 3 distinct domains about Mount Vesuvius
    // First triggers topic:volcano; 2nd is near-duplicate (no second topic alert, still counts for corroboration);
    // 3rd completes 3-domain corroboration and fires Urgent World Event!
    let events = vec![
        (
            "BBC World",
            "bbc.co.uk",
            "https://bbc.co.uk/news/vesuvius?utm_source=feed",
            "BREAKING: Major volcano eruption begins at Mount Vesuvius",
        ),
        (
            "Al Jazeera",
            "aljazeera.com",
            "https://aljazeera.com/news/vesuvius-live",
            "LIVE: Major volcano eruption begins at Mount Vesuvius",
        ),
        (
            "ABC News",
            "abc.net.au",
            "https://abc.net.au/news/vesuvius-ash",
            "UPDATE: Major volcano eruption begins at Mount Vesuvius",
        ),
    ];

    for (name, domain, url, title) in events {
        raw_tx
            .send(RawEvent {
                canonical_id: None,
                source_kind: SourceKind::Rss,
                source_name: name.into(),
                source_domain: domain.into(),
                owner_group: Some(domain.into()),
                country: None,
                is_world_wire: true,
                title: title.into(),
                body: "Evacuations ordered.".into(),
                url: url.into(),
                published_at: Utc::now(),
                ingested_at: Utc::now(),
                hard_event: None,
            })
            .await
            .unwrap();
    }

    // Expect 2 alerts total: 1 Normal topic alert + 1 Urgent 3-source World Event alert
    let a1 = tokio::time::timeout(Duration::from_secs(5), sse_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let a2 = tokio::time::timeout(Duration::from_secs(5), sse_rx.recv())
        .await
        .unwrap()
        .unwrap();

    cancel.cancel();
    let _ = tokio::join!(t1, t2, t3, t4);

    assert_eq!(a1.rule_id, "topic:volcano");
    assert_eq!(a1.tier, AlertTier::Normal);
    assert!(a2.rule_id.starts_with("world:corroborated:"));
    assert_eq!(a2.tier, AlertTier::Urgent);
    assert_eq!(a2.related_urls.len(), 3);
    assert_eq!(recorder.received.lock().unwrap().len(), 2);
    assert_eq!(store.count_alerts_sent().await.unwrap(), 2);
}

#[tokio::test]
async fn watchdog_detects_silent_stream_and_all_failing_rss_with_cooldown() {
    let health = HealthRegistry::new();
    health
        .register_source("jetstream", IngesterCategory::Streaming)
        .await;
    health
        .register_source("rss:BBC World", IngesterCategory::Polling)
        .await;
    health.record_error("rss:BBC World", "timeout").await;

    let sources = health.snapshot_sources().await;
    let start = sources[0].started_at;

    let mut wd = WatchdogEvaluator::default();
    // After 10 min: nothing fires yet
    assert!(wd.evaluate(&sources, start + 600).is_empty());

    // After 16 min: streaming source fires
    let alerts_16m = wd.evaluate(&sources, start + 960);
    assert_eq!(alerts_16m.len(), 1);
    assert_eq!(alerts_16m[0].tier, AlertTier::Low);
    assert!(alerts_16m[0].rule_id.contains("jetstream"));

    // After 31 min: jetstream is on 6h cooldown, RSS all-failing fires
    let alerts_31m = wd.evaluate(&sources, start + 1860);
    assert_eq!(alerts_31m.len(), 1);
    assert_eq!(alerts_31m[0].rule_id, "watchdog:rss:all");

    // Immediately after: both on 6h cooldown -> no spam
    assert!(wd.evaluate(&sources, start + 1920).is_empty());
}
