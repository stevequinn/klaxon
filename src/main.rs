use anyhow::Result;
use chrono::Utc;
use clap::{Parser, Subcommand};
use klaxon::config::{Config, FeedRole};
use klaxon::health::{HealthRegistry, run_watchdog_loop};
use klaxon::ingest::{jetstream, polymarket, rss, usgs, wikimedia};
use klaxon::market::MarketIndex;
use klaxon::models::{
    AlertMessage, AlertTier, NormalizedEvent, RawEvent, SourceKind, SyncClassification,
    SyncClusterContext, SyncClusterItem, WikiEditEvent,
};
use klaxon::notify::{AlertRateLimiter, QuietHoursPolicy, build_notifiers};
use klaxon::pipeline::dedup::{DedupStage, extract_domain};
use klaxon::pipeline::llm::LlmTriageGate;
use klaxon::pipeline::topics::TopicMatcher;
use klaxon::pipeline::world::WorldEventEngine;
use klaxon::pipeline::{run_dispatch_loop, run_stage2_detection};
use klaxon::store::Store;
use klaxon::web::{WebState, run_http_server};
use std::path::PathBuf;
use tokio::sync::{broadcast, mpsc};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

const CAP_INGEST_TO_STAGE1: usize = 1024;
const CAP_WIKI_TO_STAGE2: usize = 1024;
const CAP_STAGE1_TO_STAGE2: usize = 512;
const CAP_STAGE2_TO_STAGE3: usize = 128;
const CAP_STAGE3_TO_DISPATCH: usize = 128;
const CAP_SSE_BROADCAST: usize = 128;

#[derive(Debug, Parser)]
#[command(
    name = "klaxon",
    version,
    about = "Zero-cost real-time event and world news alerting engine"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Run the Klaxon daemon
    Run {
        #[arg(short, long, default_value = "config.toml")]
        config: PathBuf,
        /// Route all alerts to stdout instead of external notifiers
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },
    /// Validate configuration file, regexes, automatons, and limits
    Validate {
        #[arg(short, long, default_value = "config.toml")]
        config: PathBuf,
    },
    /// Dispatch a test notification through all enabled notifiers
    TestNotify {
        #[arg(short, long, default_value = "config.toml")]
        config: PathBuf,
        #[arg(long, value_enum, default_value_t = AlertTier::Normal)]
        tier: AlertTier,
    },
    /// Test the configured Stage 3 LLM endpoint with a sample narrative-sync alert
    TestLlm {
        #[arg(short, long, default_value = "config.toml")]
        config: PathBuf,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).init();

    let cli = Cli::parse();
    match cli.command {
        Commands::Validate { config } => {
            let cfg = Config::load_from_path(&config)?;
            info!(
                feeds = cfg.feeds.len(),
                topics = cfg.topics.len(),
                jetstream_dids = cfg.ingesters.jetstream.dids.len(),
                "configuration is valid"
            );
            println!("Configuration valid: {}", config.display());
            Ok(())
        }
        Commands::TestNotify { config, tier } => {
            let cfg = Config::load_from_path(&config)?;
            let notifiers = build_notifiers(&cfg, false)?;
            let alert = AlertMessage {
                dedup_key: format!("test-notify-{}", Utc::now().timestamp()),
                rule_id: "test-notify".to_string(),
                tier,
                title: format!("Klaxon Test Alert ({tier})"),
                summary: "This is a test notification from Klaxon.".to_string(),
                url: "https://example.local/klaxon".to_string(),
                source_name: "klaxon-cli".to_string(),
                source_kind: SourceKind::Rss,
                created_at: Utc::now(),
                bypass_quiet_hours: true,
                related_urls: Vec::new(),
                is_health_alert: false,
                sync_context: None,
            };
            let mut any_err = None;
            for notifier in &notifiers {
                match notifier.send(&alert).await {
                    Ok(()) => info!(notifier = notifier.name(), "test notification delivered"),
                    Err(err) => {
                        error!(notifier = notifier.name(), error = %err, "test notification failed");
                        any_err = Some(err);
                    }
                }
            }
            if let Some(err) = any_err {
                return Err(err);
            }
            Ok(())
        }
        Commands::TestLlm { config } => {
            let cfg = Config::load_from_path(&config)?;
            if !cfg.llm.enabled {
                anyhow::bail!("llm.enabled is false in {}", config.display());
            }
            let gate = LlmTriageGate::new(cfg.llm.clone(), &cfg.general.user_agent)?;
            let now = Utc::now();
            let sample = AlertMessage {
                dedup_key: "test-llm".to_string(),
                rule_id: "sync:embargo:sweeping-digital-currency".to_string(),
                tier: AlertTier::High,
                title: "Embargo / PR Drop (3 outlets): \"sweeping digital currency\"".to_string(),
                summary: "Deterministic fallback (LLM did not enrich)".to_string(),
                url: "https://bbc.co.uk/news/example".to_string(),
                source_name: "BBC + Guardian + ABC".to_string(),
                source_kind: SourceKind::Rss,
                created_at: now,
                bypass_quiet_hours: false,
                related_urls: vec![],
                is_health_alert: false,
                sync_context: Some(SyncClusterContext {
                    trigger_phrase: "sweeping digital currency".to_string(),
                    classification: SyncClassification::EmbargoOrPrDrop,
                    spread_secs: 45,
                    boundary_aligned: true,
                    has_wire_attribution: false,
                    has_organic_trigger: false,
                    owner_groups: vec![
                        "abc_public".to_string(),
                        "bbc_public".to_string(),
                        "scott_trust".to_string(),
                    ],
                    countries: vec!["AU".to_string(), "UK".to_string()],
                    items: vec![
                        SyncClusterItem {
                            source_name: "BBC World".to_string(),
                            domain: "bbc.co.uk".to_string(),
                            owner_group: "bbc_public".to_string(),
                            country: Some("UK".to_string()),
                            title: "Central bank unveils sweeping digital currency framework"
                                .to_string(),
                            excerpt: "Officials propose new rules for stablecoin issuers."
                                .to_string(),
                            url: "https://bbc.co.uk/news/example".to_string(),
                            published_at: now,
                        },
                        SyncClusterItem {
                            source_name: "The Guardian".to_string(),
                            domain: "theguardian.com".to_string(),
                            owner_group: "scott_trust".to_string(),
                            country: Some("UK".to_string()),
                            title: "Regulators publish sweeping digital currency framework"
                                .to_string(),
                            excerpt: "Industry groups given six weeks to respond.".to_string(),
                            url: "https://theguardian.com/example".to_string(),
                            published_at: now,
                        },
                        SyncClusterItem {
                            source_name: "ABC News".to_string(),
                            domain: "abc.net.au".to_string(),
                            owner_group: "abc_public".to_string(),
                            country: Some("AU".to_string()),
                            title: "Treasury backs sweeping digital currency framework for banks"
                                .to_string(),
                            excerpt: "Consultation opens ahead of parliamentary bill.".to_string(),
                            url: "https://abc.net.au/example".to_string(),
                            published_at: now,
                        },
                    ],
                    covered_domains: vec![
                        "abc.net.au".to_string(),
                        "bbc.co.uk".to_string(),
                        "theguardian.com".to_string(),
                    ],
                    silent_wire_domains: vec!["aljazeera.com".to_string(), "npr.org".to_string()],
                    markets: Vec::new(),
                }),
            };

            println!(
                "Querying {} (model: {})...",
                cfg.llm.endpoint, cfg.llm.model
            );
            match gate.triage(sample).await {
                Some(res) => {
                    println!("\n=== LLM Response ===\n{}", res.summary);
                    Ok(())
                }
                None => {
                    println!("\nLLM suppressed the sample alert (below min_severity_to_alert).");
                    Ok(())
                }
            }
        }
        Commands::Run { config, dry_run } => run_daemon(config, dry_run).await,
    }
}

async fn run_daemon(config_path: PathBuf, dry_run: bool) -> Result<()> {
    let cfg = Config::load_from_path(&config_path)?;
    let store = Store::connect(&cfg.general.db_path).await?;
    let health = HealthRegistry::new();
    let notifiers = build_notifiers(&cfg, dry_run)?;
    let quiet_hours = QuietHoursPolicy::from_config(&cfg)?;
    let rate_limiter = AlertRateLimiter::from_config(&cfg);
    let topic_matcher = TopicMatcher::compile(&cfg.topics)?;
    let configured_wire_domains: Vec<String> = cfg
        .feeds
        .iter()
        .filter(|f| f.role == FeedRole::WorldWire)
        .map(|f| extract_domain(&f.url))
        .collect();
    let market_index = std::sync::Arc::new(MarketIndex::new(&cfg.ingesters.polymarket));
    let world_engine = WorldEventEngine::new(
        &cfg.world_events,
        &cfg.ingesters.wikimedia,
        &cfg.narrative_sync,
        configured_wire_domains,
    )
    .with_market_index(market_index.clone());
    let dedup_stage = DedupStage::new(store.clone(), health.clone()).await?;
    let llm_gate = LlmTriageGate::new(cfg.llm.clone(), &cfg.general.user_agent)?;

    let (raw_tx, raw_rx) = mpsc::channel::<RawEvent>(CAP_INGEST_TO_STAGE1);
    let (wiki_tx, wiki_rx) = mpsc::channel::<WikiEditEvent>(CAP_WIKI_TO_STAGE2);
    let (norm_tx, norm_rx) = mpsc::channel::<NormalizedEvent>(CAP_STAGE1_TO_STAGE2);
    let (stage2_tx, stage2_rx) = mpsc::channel::<AlertMessage>(CAP_STAGE2_TO_STAGE3);
    let (dispatch_tx, dispatch_rx) = mpsc::channel::<AlertMessage>(CAP_STAGE3_TO_DISPATCH);
    let (sse_tx, _) = broadcast::channel::<AlertMessage>(CAP_SSE_BROADCAST);

    health
        .register_channel_probe("ingest_to_stage1", raw_tx.clone())
        .await;
    health
        .register_channel_probe("wiki_to_stage2", wiki_tx.clone())
        .await;
    health
        .register_channel_probe("stage1_to_stage2", norm_tx.clone())
        .await;
    health
        .register_channel_probe("stage2_to_stage3", stage2_tx.clone())
        .await;
    health
        .register_channel_probe("stage3_to_dispatch", dispatch_tx.clone())
        .await;

    let cancel = CancellationToken::new();
    let tracker = TaskTracker::new();

    // Retention cleanup loop (every 6 hours)
    tracker.spawn(store.clone().spawn_retention_loop(cancel.clone()));

    // Optional ops HTTP server (/healthz, /metrics, /events SSE)
    if cfg.server.enabled {
        let bind = cfg.server.bind.clone();
        let web_state = WebState {
            store: store.clone(),
            health: health.clone(),
            sse_tx: sse_tx.clone(),
        };
        let web_cancel = cancel.clone();
        tracker.spawn(async move {
            if let Err(err) = run_http_server(bind, web_state, web_cancel).await {
                error!(error = %err, "ops HTTP server failed");
            }
        });
    }

    // Dispatch layer
    tracker.spawn(run_dispatch_loop(
        dispatch_rx,
        notifiers,
        quiet_hours,
        rate_limiter,
        store.clone(),
        health.clone(),
        sse_tx,
        cancel.clone(),
    ));

    // Stage 3: Optional Local LLM Triage Gate
    tracker.spawn(llm_gate.run(
        stage2_rx,
        dispatch_tx.clone(),
        health.clone(),
        cancel.clone(),
    ));

    // Stage 2: Personal Topics + World Event Corroboration + Wikimedia Seismograph + Hard Events
    tracker.spawn(run_stage2_detection(
        norm_rx,
        wiki_rx,
        stage2_tx,
        topic_matcher,
        world_engine,
        cancel.clone(),
    ));

    // Stage 1: Canonicalization + Exact Dedup + Near-Dedup
    tracker.spawn(dedup_stage.run(raw_rx, norm_tx, cancel.clone()));

    // Dead-man's-switch Watchdog
    tracker.spawn(run_watchdog_loop(
        health.clone(),
        dispatch_tx,
        cancel.clone(),
    ));

    // Ingesters: RSS/Atom feeds
    for feed in cfg.feeds.clone() {
        tracker.spawn(rss::run_feed_poller(
            feed,
            cfg.general.user_agent.clone(),
            store.clone(),
            health.clone(),
            raw_tx.clone(),
            cancel.clone(),
        ));
    }

    // Ingester: USGS Earthquakes
    if cfg.ingesters.usgs.enabled {
        tracker.spawn(usgs::run_usgs_poller(
            cfg.ingesters.usgs.clone(),
            cfg.general.user_agent.clone(),
            store.clone(),
            health.clone(),
            raw_tx.clone(),
            cancel.clone(),
        ));
    }

    // Ingester: Wikimedia EventStreams SSE
    if cfg.ingesters.wikimedia.enabled {
        tracker.spawn(wikimedia::run_wikimedia_ingester(
            cfg.ingesters.wikimedia.clone(),
            cfg.general.user_agent.clone(),
            health.clone(),
            wiki_tx.clone(),
            cancel.clone(),
        ));
    }

    // Ingester: Bluesky Jetstream v2
    if cfg.ingesters.jetstream.enabled {
        tracker.spawn(jetstream::run_jetstream_ingester(
            cfg.ingesters.jetstream.clone(),
            cfg.topics.clone(),
            cfg.general.user_agent.clone(),
            store.clone(),
            health.clone(),
            raw_tx.clone(),
            cancel.clone(),
        ));
    }

    // Ingester: Polymarket prediction-market context (Gamma API, read-only, free)
    if cfg.ingesters.polymarket.enabled {
        tracker.spawn(polymarket::run_polymarket_poller(
            cfg.ingesters.polymarket.clone(),
            cfg.general.user_agent.clone(),
            health.clone(),
            market_index.clone(),
            cancel.clone(),
        ));
    }

    // Drop extra sender handles in coordinator so channels close cleanly on shutdown
    drop(raw_tx);
    drop(wiki_tx);

    info!(
        dry_run,
        feeds = cfg.feeds.len(),
        topics = cfg.topics.len(),
        "Klaxon daemon running; press Ctrl+C or send SIGTERM to stop"
    );

    wait_for_shutdown_signal().await;
    info!("shutdown signal received; cancelling tasks...");
    cancel.cancel();
    tracker.close();
    tracker.wait().await;
    info!("Klaxon stopped cleanly");
    Ok(())
}

async fn wait_for_shutdown_signal() {
    let ctrl_c = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            warn!(error = %err, "failed to listen for SIGINT");
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(err) => {
                warn!(error = %err, "failed to install SIGTERM handler");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
