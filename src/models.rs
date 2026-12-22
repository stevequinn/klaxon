use chrono::{DateTime, Utc};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceKind {
    Rss,
    Jetstream,
    WikimediaBurst,
    Usgs,
}

impl fmt::Display for SourceKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SourceKind::Rss => write!(f, "rss"),
            SourceKind::Jetstream => write!(f, "jetstream"),
            SourceKind::WikimediaBurst => write!(f, "wikimedia_burst"),
            SourceKind::Usgs => write!(f, "usgs"),
        }
    }
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, ValueEnum,
)]
pub enum AlertTier {
    /// Quiet / low-priority digest item (ntfy priority 2)
    #[serde(alias = "low", alias = "LOW")]
    #[value(name = "low")]
    Low = 2,
    /// Confirmed personal interest match (ntfy priority 3)
    #[serde(alias = "normal", alias = "NORMAL")]
    #[value(name = "normal")]
    Normal = 3,
    /// High-priority topic or developing event (ntfy priority 4)
    #[serde(alias = "high", alias = "HIGH")]
    #[value(name = "high")]
    High = 4,
    /// Corroborated major world event or severe hazard (ntfy priority 5)
    #[serde(alias = "urgent", alias = "URGENT")]
    #[value(name = "urgent")]
    Urgent = 5,
}

impl AlertTier {
    pub fn as_i64(self) -> i64 {
        self as i64
    }

    pub fn ntfy_priority(self) -> &'static str {
        match self {
            AlertTier::Low => "2",
            AlertTier::Normal => "3",
            AlertTier::High => "4",
            AlertTier::Urgent => "5",
        }
    }

    pub fn ntfy_tags(self) -> &'static str {
        match self {
            AlertTier::Low => "memo",
            AlertTier::Normal => "newspaper",
            AlertTier::High => "warning",
            AlertTier::Urgent => "rotating_light,earth_americas",
        }
    }
}

impl fmt::Display for AlertTier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AlertTier::Low => write!(f, "Low"),
            AlertTier::Normal => write!(f, "Normal"),
            AlertTier::High => write!(f, "High"),
            AlertTier::Urgent => write!(f, "Urgent"),
        }
    }
}

/// Raw event emitted by ingesters into Stage 1.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawEvent {
    /// Optional explicit canonical identity (e.g. `at://did/collection/rkey` or USGS event ID).
    /// When `None`, Stage 1 canonicalizes `url`.
    pub canonical_id: Option<String>,
    pub source_kind: SourceKind,
    pub source_name: String,
    pub source_domain: String,
    #[serde(default)]
    pub owner_group: Option<String>,
    #[serde(default)]
    pub country: Option<String>,
    pub is_world_wire: bool,
    pub title: String,
    pub body: String,
    pub url: String,
    pub published_at: DateTime<Utc>,
    pub ingested_at: DateTime<Utc>,
    /// Optional pre-populated metadata for hard-event rules (e.g. USGS earthquake fields).
    pub hard_event: Option<HardEventMeta>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HardEventMeta {
    pub rule_id: String,
    pub tier: AlertTier,
    pub bypass_quiet_hours: bool,
}

/// Canonical event after Stage 1 normalization and deduplication.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedEvent {
    pub dedup_key: String,
    pub source_kind: SourceKind,
    pub source_name: String,
    pub source_domain: String,
    #[serde(default)]
    pub owner_group: Option<String>,
    #[serde(default)]
    pub country: Option<String>,
    pub is_world_wire: bool,
    pub title: String,
    pub body: String,
    pub url: String,
    pub published_at: DateTime<Utc>,
    pub ingested_at: DateTime<Utc>,
    pub simhash: u64,
    pub entities: Vec<String>,
    /// True if Stage 1 flagged this as a near-duplicate of a recent title.
    /// Near-duplicates skip personal topic alerts but still feed cross-source corroboration.
    pub is_near_duplicate: bool,
    pub hard_event: Option<HardEventMeta>,
}

/// Lightweight event emitted by the Wikimedia EventStreams ingester directly to the Seismograph.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WikiEditEvent {
    pub title: String,
    pub user: String,
    pub timestamp: DateTime<Utc>,
    pub comment: String,
    pub revision_url: String,
}

/// Candidate or finalized alert flowing from Stage 2 -> Stage 3 -> Dispatch.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertMessage {
    pub dedup_key: String,
    pub rule_id: String,
    pub tier: AlertTier,
    pub title: String,
    pub summary: String,
    pub url: String,
    pub source_name: String,
    pub source_kind: SourceKind,
    pub created_at: DateTime<Utc>,
    pub bypass_quiet_hours: bool,
    pub related_urls: Vec<String>,
    pub is_health_alert: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sync_context: Option<SyncClusterContext>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncClassification {
    /// Identical/near-identical copy with explicit wire attribution (Reuters/AP/AFP/AAP)
    WireSyndication,
    /// Tight clock-aligned burst across distinct owners with shared framing and no organic trigger
    EmbargoOrPrDrop,
    /// Multiple outlets belonging to the same parent owner/bloc pushing identical framing
    NetworkPush,
    /// Unrelated ownership groups converging on the same rare framing phrase without an organic trigger
    CoordinatedFraming,
    /// Organic breaking event corroborated by independent signals
    OrganicBreaking,
}

impl fmt::Display for SyncClassification {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SyncClassification::WireSyndication => write!(f, "Wire Syndication"),
            SyncClassification::EmbargoOrPrDrop => write!(f, "Embargo / PR Drop"),
            SyncClassification::NetworkPush => write!(f, "Media-Network Push"),
            SyncClassification::CoordinatedFraming => write!(f, "Synchronized Framing Surge"),
            SyncClassification::OrganicBreaking => write!(f, "Organic Breaking Convergence"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncClusterItem {
    pub source_name: String,
    pub domain: String,
    pub owner_group: String,
    pub country: Option<String>,
    pub title: String,
    pub excerpt: String,
    pub url: String,
    pub published_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncClusterContext {
    pub trigger_phrase: String,
    pub classification: SyncClassification,
    pub spread_secs: i64,
    pub boundary_aligned: bool,
    pub has_wire_attribution: bool,
    pub has_organic_trigger: bool,
    pub owner_groups: Vec<String>,
    pub countries: Vec<String>,
    pub items: Vec<SyncClusterItem>,
    pub covered_domains: Vec<String>,
    pub silent_wire_domains: Vec<String>,
    /// Related Polymarket prediction markets matched to this narrative cluster (optional).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub markets: Vec<MarketQuote>,
}

/// A read-only snapshot of a Polymarket prediction market's implied probability and liquidity.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketQuote {
    pub market_id: String,
    pub question: String,
    pub slug: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_slug: Option<String>,
    pub url: String,
    /// Primary traded outcome (e.g. "Yes" or a candidate name).
    #[serde(default)]
    pub outcome: String,
    /// Implied probability of `outcome` in the range 0.0..=1.0.
    pub probability: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub one_hour_change: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub one_day_change: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub one_week_change: Option<f64>,
    pub volume_24h_usd: f64,
    pub liquidity_usd: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spread: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_date: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<DateTime<Utc>>,
    /// Truncated description used only for deterministic local matching.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub match_text: String,
}

#[derive(Debug, Clone)]
pub struct FeedState {
    pub feed_url: String,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub last_ok_at: Option<i64>,
    pub error_count: i64,
    pub next_poll_at: i64,
}

#[derive(Debug, Clone)]
pub struct SeenEventRow {
    pub dedup_key: String,
    pub simhash: u64,
    pub source_domain: String,
    pub title: String,
    pub first_seen_at: i64,
}
