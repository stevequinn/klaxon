use crate::models::AlertTier;
use aho_corasick::AhoCorasickBuilder;
use anyhow::{Context, Result, bail};
use chrono::NaiveTime;
use chrono_tz::Tz;
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::Path;
use url::Url;

pub const MAX_JETSTREAM_DIDS: usize = 10_000;
pub const MAX_JETSTREAM_COLLECTIONS: usize = 100;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub general: GeneralConfig,
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub notifiers: NotifiersConfig,
    #[serde(default)]
    pub ingesters: IngestersConfig,
    #[serde(default)]
    pub world_events: WorldEventsConfig,
    #[serde(default)]
    pub narrative_sync: NarrativeSyncConfig,
    #[serde(default)]
    pub llm: LlmConfig,
    #[serde(default)]
    pub feeds: Vec<FeedConfig>,
    #[serde(default)]
    pub topics: Vec<TopicConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeneralConfig {
    #[serde(default = "default_db_path")]
    pub db_path: String,
    #[serde(default = "default_timezone")]
    pub timezone: String,
    #[serde(default)]
    pub quiet_hours_start: Option<String>,
    #[serde(default)]
    pub quiet_hours_end: Option<String>,
    #[serde(default = "default_user_agent")]
    pub user_agent: String,
    #[serde(default = "default_normal_rate_limit")]
    pub normal_alerts_per_window: usize,
    #[serde(default = "default_urgent_rate_limit")]
    pub urgent_alerts_per_window: usize,
    #[serde(default = "default_rate_limit_window_secs")]
    pub rate_limit_window_secs: u64,
}

impl Default for GeneralConfig {
    fn default() -> Self {
        Self {
            db_path: default_db_path(),
            timezone: default_timezone(),
            quiet_hours_start: None,
            quiet_hours_end: None,
            user_agent: default_user_agent(),
            normal_alerts_per_window: default_normal_rate_limit(),
            urgent_alerts_per_window: default_urgent_rate_limit(),
            rate_limit_window_secs: default_rate_limit_window_secs(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_bind")]
    pub bind: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            bind: default_bind(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NotifiersConfig {
    #[serde(default)]
    pub ntfy: NtfyConfig,
    #[serde(default)]
    pub telegram: TelegramConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NtfyConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_ntfy_base_url")]
    pub base_url: String,
    #[serde(default)]
    pub topic: String,
    #[serde(default)]
    pub token: Option<String>,
    #[serde(default)]
    pub token_env: Option<String>,
}

impl Default for NtfyConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            base_url: default_ntfy_base_url(),
            topic: String::new(),
            token: None,
            token_env: None,
        }
    }
}

impl NtfyConfig {
    pub fn resolved_token(&self) -> Option<String> {
        if let Some(tok) = &self.token {
            if !tok.is_empty() {
                return Some(tok.clone());
            }
        }
        if let Some(env_var) = &self.token_env {
            if let Ok(val) = std::env::var(env_var) {
                if !val.is_empty() {
                    return Some(val);
                }
            }
        }
        None
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelegramConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_telegram_api_base")]
    pub api_base_url: String,
    #[serde(default)]
    pub bot_token: Option<String>,
    #[serde(default)]
    pub bot_token_env: Option<String>,
    #[serde(default)]
    pub chat_id: String,
}

impl Default for TelegramConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            api_base_url: default_telegram_api_base(),
            bot_token: None,
            bot_token_env: None,
            chat_id: String::new(),
        }
    }
}

impl TelegramConfig {
    pub fn resolved_bot_token(&self) -> Option<String> {
        if let Some(tok) = &self.bot_token {
            if !tok.is_empty() {
                return Some(tok.clone());
            }
        }
        if let Some(env_var) = &self.bot_token_env {
            if let Ok(val) = std::env::var(env_var) {
                if !val.is_empty() {
                    return Some(val);
                }
            }
        }
        None
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct IngestersConfig {
    #[serde(default)]
    pub jetstream: JetstreamConfig,
    #[serde(default)]
    pub wikimedia: WikimediaConfig,
    #[serde(default)]
    pub usgs: UsgsConfig,
    #[serde(default)]
    pub polymarket: PolymarketConfig,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum JetstreamMode {
    #[default]
    CuratedDids,
    FullStream,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JetstreamConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_jetstream_endpoint")]
    pub endpoint: String,
    #[serde(default = "default_jetstream_fallback")]
    pub fallback_endpoint: Option<String>,
    #[serde(default)]
    pub mode: JetstreamMode,
    #[serde(default)]
    pub dids: Vec<String>,
    #[serde(default = "default_jetstream_collections")]
    pub collections: Vec<String>,
}

impl Default for JetstreamConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            endpoint: default_jetstream_endpoint(),
            fallback_endpoint: default_jetstream_fallback(),
            mode: JetstreamMode::CuratedDids,
            dids: Vec::new(),
            collections: default_jetstream_collections(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WikimediaConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_wikimedia_endpoint")]
    pub endpoint: String,
    #[serde(default = "default_wikis")]
    pub wikis: Vec<String>,
    #[serde(default = "default_wiki_window_secs")]
    pub window_secs: u64,
    #[serde(default = "default_corroborated_editors")]
    pub corroborated_unique_editors: usize,
    #[serde(default = "default_standalone_editors")]
    pub standalone_unique_editors: usize,
    #[serde(default = "default_high_tier")]
    pub standalone_tier: AlertTier,
    #[serde(default = "default_cluster_cooldown_secs")]
    pub cooldown_secs: u64,
    #[serde(default = "default_ignored_title_patterns")]
    pub ignored_title_patterns: Vec<String>,
}

impl Default for WikimediaConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            endpoint: default_wikimedia_endpoint(),
            wikis: default_wikis(),
            window_secs: default_wiki_window_secs(),
            corroborated_unique_editors: default_corroborated_editors(),
            standalone_unique_editors: default_standalone_editors(),
            standalone_tier: default_high_tier(),
            cooldown_secs: default_cluster_cooldown_secs(),
            ignored_title_patterns: default_ignored_title_patterns(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsgsRegionConfig {
    pub name: String,
    pub lat: f64,
    pub lon: f64,
    pub radius_km: f64,
    pub min_magnitude: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsgsConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_interval_secs")]
    pub interval_secs: u64,
    #[serde(default = "default_min_magnitude")]
    pub min_magnitude: f64,
    #[serde(default = "default_min_significance")]
    pub min_significance: i64,
    #[serde(default = "default_usgs_endpoints")]
    pub endpoints: Vec<String>,
    #[serde(default)]
    pub regions: Vec<UsgsRegionConfig>,
}

impl Default for UsgsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            interval_secs: default_interval_secs(),
            min_magnitude: default_min_magnitude(),
            min_significance: default_min_significance(),
            endpoints: default_usgs_endpoints(),
            regions: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PolymarketConfig {
    /// Enables read-only Gamma API discovery to enrich narrative-sync alerts with
    /// related prediction-market odds and recent repricing.
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_polymarket_gamma_base_url")]
    pub gamma_base_url: String,
    #[serde(default = "default_polymarket_interval_secs")]
    pub interval_secs: u64,
    #[serde(default = "default_polymarket_max_markets")]
    pub max_markets: usize,
    #[serde(default = "default_polymarket_min_volume_24h")]
    pub min_volume_24h_usd: f64,
    #[serde(default = "default_polymarket_min_liquidity")]
    pub min_liquidity_usd: f64,
    #[serde(default = "default_polymarket_max_spread")]
    pub max_spread: f64,
    /// Gamma tag IDs queried for non-sports markets (politics, geopolitics, economy,
    /// crypto, tech, business, world, elections, Fed). Empty = top markets overall.
    #[serde(default = "default_polymarket_tag_ids")]
    pub tag_ids: Vec<u64>,
    #[serde(default = "default_polymarket_exclude_slug_prefixes")]
    pub exclude_slug_prefixes: Vec<String>,
    /// Explicit market slugs always included when available.
    #[serde(default)]
    pub watch_slugs: Vec<String>,
    #[serde(default = "default_polymarket_max_markets_per_alert")]
    pub max_markets_per_alert: usize,
    #[serde(default = "default_polymarket_min_match_tokens")]
    pub min_match_tokens: usize,
}

impl Default for PolymarketConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            gamma_base_url: default_polymarket_gamma_base_url(),
            interval_secs: default_polymarket_interval_secs(),
            max_markets: default_polymarket_max_markets(),
            min_volume_24h_usd: default_polymarket_min_volume_24h(),
            min_liquidity_usd: default_polymarket_min_liquidity(),
            max_spread: default_polymarket_max_spread(),
            tag_ids: default_polymarket_tag_ids(),
            exclude_slug_prefixes: default_polymarket_exclude_slug_prefixes(),
            watch_slugs: Vec::new(),
            max_markets_per_alert: default_polymarket_max_markets_per_alert(),
            min_match_tokens: default_polymarket_min_match_tokens(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorldEventsConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_corroboration_window_secs")]
    pub corroboration_window_secs: u64,
    #[serde(default = "default_min_distinct_domains")]
    pub min_distinct_domains: usize,
    #[serde(default = "default_cluster_cooldown_secs")]
    pub cluster_cooldown_secs: u64,
}

impl Default for WorldEventsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            corroboration_window_secs: default_corroboration_window_secs(),
            min_distinct_domains: default_min_distinct_domains(),
            cluster_cooldown_secs: default_cluster_cooldown_secs(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NarrativeSyncConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_sync_window_secs")]
    pub window_secs: u64,
    #[serde(default = "default_min_distinct_domains")]
    pub min_distinct_domains: usize,
    #[serde(default = "default_min_distinct_domains")]
    pub min_distinct_owner_groups: usize,
    #[serde(default = "default_tight_burst_secs")]
    pub tight_burst_secs: u64,
    #[serde(default = "default_cluster_cooldown_secs")]
    pub cluster_cooldown_secs: u64,
    #[serde(default = "default_high_tier")]
    pub tier: AlertTier,
    #[serde(default)]
    pub bypass_quiet_hours: bool,
    /// When false (default), suppress routine AP/Reuters/AFP wire syndication duplicates.
    #[serde(default)]
    pub alert_on_wire_syndication: bool,
    /// When false (default), suppress single-parent CMS cross-posting (e.g. sibling mastheads).
    #[serde(default)]
    pub alert_on_network_push: bool,
    /// Minimum average pairwise content-token Jaccard overlap required across cluster stories.
    #[serde(default = "default_min_story_coherence")]
    pub min_story_coherence: f64,
}

impl Default for NarrativeSyncConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            window_secs: default_sync_window_secs(),
            min_distinct_domains: default_min_distinct_domains(),
            min_distinct_owner_groups: default_min_distinct_domains(),
            tight_burst_secs: default_tight_burst_secs(),
            cluster_cooldown_secs: default_cluster_cooldown_secs(),
            tier: default_high_tier(),
            bypass_quiet_hours: false,
            alert_on_wire_syndication: false,
            alert_on_network_push: false,
            min_story_coherence: default_min_story_coherence(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LlmConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_llm_endpoint")]
    pub endpoint: String,
    #[serde(default = "default_llm_model")]
    pub model: String,
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub api_key_env: Option<String>,
    #[serde(default = "default_llm_timeout_secs")]
    pub timeout_secs: u64,
    #[serde(default = "default_min_severity")]
    pub min_severity_to_alert: u8,
    #[serde(default = "default_true")]
    pub use_json_response_format: bool,
}

impl Default for LlmConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            endpoint: default_llm_endpoint(),
            model: default_llm_model(),
            api_key: None,
            api_key_env: None,
            timeout_secs: default_llm_timeout_secs(),
            min_severity_to_alert: default_min_severity(),
            use_json_response_format: true,
        }
    }
}

impl LlmConfig {
    pub fn resolved_api_key(&self) -> Option<String> {
        if let Some(key) = &self.api_key {
            if !key.is_empty() {
                return Some(key.clone());
            }
        }
        if let Some(env_var) = &self.api_key_env {
            if let Ok(val) = std::env::var(env_var) {
                if !val.is_empty() {
                    return Some(val);
                }
            }
        }
        None
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum FeedRole {
    #[default]
    Interest,
    WorldWire,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FeedConfig {
    pub name: String,
    pub url: String,
    #[serde(default = "default_interval_secs")]
    pub interval_secs: u64,
    #[serde(default)]
    pub role: FeedRole,
    #[serde(default)]
    pub owner_group: Option<String>,
    #[serde(default)]
    pub country: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicConfig {
    pub id: String,
    #[serde(default)]
    pub any_keywords: Vec<String>,
    #[serde(default)]
    pub must_keywords: Vec<String>,
    #[serde(default)]
    pub exclude_keywords: Vec<String>,
    #[serde(default)]
    pub title_only: bool,
    #[serde(default)]
    pub sources: Vec<String>,
    #[serde(default = "default_normal_tier")]
    pub tier: AlertTier,
    #[serde(default = "default_topic_cooldown_secs")]
    pub cooldown_secs: u64,
    #[serde(default)]
    pub bypass_quiet_hours: bool,
}

impl Config {
    pub fn load_from_path(path: impl AsRef<Path>) -> Result<Self> {
        let content = std::fs::read_to_string(path.as_ref())
            .with_context(|| format!("failed to read config file {}", path.as_ref().display()))?;
        Self::parse_toml(&content)
    }

    pub fn parse_toml(raw: &str) -> Result<Self> {
        let cfg: Config = toml::from_str(raw).context("failed to parse TOML configuration")?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn parse_timezone(&self) -> Result<Tz> {
        self.general
            .timezone
            .parse::<Tz>()
            .map_err(|_| anyhow::anyhow!("invalid IANA timezone '{}'", self.general.timezone))
    }

    pub fn parse_quiet_hours(&self) -> Result<Option<(NaiveTime, NaiveTime)>> {
        match (
            &self.general.quiet_hours_start,
            &self.general.quiet_hours_end,
        ) {
            (None, None) => Ok(None),
            (Some(start), Some(end)) => {
                let s = NaiveTime::parse_from_str(start, "%H:%M").with_context(|| {
                    format!("invalid quiet_hours_start '{start}' (expected HH:MM)")
                })?;
                let e = NaiveTime::parse_from_str(end, "%H:%M")
                    .with_context(|| format!("invalid quiet_hours_end '{end}' (expected HH:MM)"))?;
                Ok(Some((s, e)))
            }
            _ => bail!("both quiet_hours_start and quiet_hours_end must be set together"),
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.general.db_path.trim().is_empty() {
            bail!("general.db_path must not be empty");
        }
        self.parse_timezone()?;
        self.parse_quiet_hours()?;

        if self.general.user_agent.trim().is_empty() {
            bail!("general.user_agent must not be empty");
        }
        if self.general.rate_limit_window_secs == 0 {
            bail!("general.rate_limit_window_secs must be > 0");
        }

        if self.notifiers.ntfy.enabled {
            let parsed = Url::parse(&self.notifiers.ntfy.base_url).with_context(|| {
                format!(
                    "invalid notifiers.ntfy.base_url '{}'",
                    self.notifiers.ntfy.base_url
                )
            })?;
            if parsed.scheme() != "http" && parsed.scheme() != "https" {
                bail!("notifiers.ntfy.base_url must use http or https");
            }
            if self.notifiers.ntfy.topic.trim().is_empty() {
                bail!("notifiers.ntfy.topic must not be empty when ntfy is enabled");
            }
        }

        if self.notifiers.telegram.enabled {
            let parsed = Url::parse(&self.notifiers.telegram.api_base_url).with_context(|| {
                format!(
                    "invalid notifiers.telegram.api_base_url '{}'",
                    self.notifiers.telegram.api_base_url
                )
            })?;
            if parsed.scheme() != "http" && parsed.scheme() != "https" {
                bail!("notifiers.telegram.api_base_url must use http or https");
            }
            if self.notifiers.telegram.chat_id.trim().is_empty() {
                bail!("notifiers.telegram.chat_id must not be empty when telegram is enabled");
            }
            if self.notifiers.telegram.bot_token.is_none()
                && self.notifiers.telegram.bot_token_env.is_none()
            {
                bail!("notifiers.telegram requires either bot_token or bot_token_env when enabled");
            }
        }

        // Jetstream constraints
        if self.ingesters.jetstream.dids.len() > MAX_JETSTREAM_DIDS {
            bail!(
                "ingesters.jetstream.dids exceeds maximum of {} DIDs (got {})",
                MAX_JETSTREAM_DIDS,
                self.ingesters.jetstream.dids.len()
            );
        }
        if self.ingesters.jetstream.collections.len() > MAX_JETSTREAM_COLLECTIONS {
            bail!(
                "ingesters.jetstream.collections exceeds maximum of {} collections (got {})",
                MAX_JETSTREAM_COLLECTIONS,
                self.ingesters.jetstream.collections.len()
            );
        }
        if self.ingesters.jetstream.enabled {
            let parsed = Url::parse(&self.ingesters.jetstream.endpoint).with_context(|| {
                format!(
                    "invalid ingesters.jetstream.endpoint '{}'",
                    self.ingesters.jetstream.endpoint
                )
            })?;
            if parsed.scheme() != "ws" && parsed.scheme() != "wss" {
                bail!("ingesters.jetstream.endpoint must use ws or wss");
            }
            if let Some(fallback) = &self.ingesters.jetstream.fallback_endpoint {
                let fp = Url::parse(fallback).with_context(|| {
                    format!("invalid ingesters.jetstream.fallback_endpoint '{fallback}'")
                })?;
                if fp.scheme() != "ws" && fp.scheme() != "wss" {
                    bail!("ingesters.jetstream.fallback_endpoint must use ws or wss");
                }
            }
            if self.ingesters.jetstream.collections.is_empty() {
                bail!("ingesters.jetstream.collections must not be empty when enabled");
            }
        }

        // Wikimedia constraints
        for pattern in &self.ingesters.wikimedia.ignored_title_patterns {
            Regex::new(pattern).with_context(|| {
                format!("invalid regex in ingesters.wikimedia.ignored_title_patterns: '{pattern}'")
            })?;
        }
        if self.ingesters.wikimedia.enabled {
            let parsed = Url::parse(&self.ingesters.wikimedia.endpoint).with_context(|| {
                format!(
                    "invalid ingesters.wikimedia.endpoint '{}'",
                    self.ingesters.wikimedia.endpoint
                )
            })?;
            if parsed.scheme() != "http" && parsed.scheme() != "https" {
                bail!("ingesters.wikimedia.endpoint must use http or https");
            }
            if self.ingesters.wikimedia.window_secs == 0 {
                bail!("ingesters.wikimedia.window_secs must be > 0");
            }
            if self.ingesters.wikimedia.wikis.is_empty() {
                bail!("ingesters.wikimedia.wikis must not be empty when wikimedia is enabled");
            }
        }

        // USGS constraints
        if self.ingesters.usgs.enabled {
            if self.ingesters.usgs.interval_secs == 0 {
                bail!("ingesters.usgs.interval_secs must be > 0");
            }
            if self.ingesters.usgs.endpoints.is_empty() {
                bail!("ingesters.usgs.endpoints must not be empty when usgs is enabled");
            }
            for ep in &self.ingesters.usgs.endpoints {
                let parsed = Url::parse(ep)
                    .with_context(|| format!("invalid ingesters.usgs.endpoints url '{ep}'"))?;
                if parsed.scheme() != "http" && parsed.scheme() != "https" {
                    bail!("ingesters.usgs.endpoints must use http or https");
                }
            }
            for region in &self.ingesters.usgs.regions {
                if region.radius_km <= 0.0 {
                    bail!("USGS region '{}' radius_km must be > 0", region.name);
                }
            }
        }

        // Polymarket prediction-market context
        if self.ingesters.polymarket.enabled {
            let parsed =
                Url::parse(&self.ingesters.polymarket.gamma_base_url).with_context(|| {
                    format!(
                        "invalid ingesters.polymarket.gamma_base_url '{}'",
                        self.ingesters.polymarket.gamma_base_url
                    )
                })?;
            if parsed.scheme() != "http" && parsed.scheme() != "https" {
                bail!("ingesters.polymarket.gamma_base_url must use http or https");
            }
            if self.ingesters.polymarket.interval_secs == 0 {
                bail!("ingesters.polymarket.interval_secs must be > 0");
            }
            if self.ingesters.polymarket.max_markets == 0 {
                bail!("ingesters.polymarket.max_markets must be > 0");
            }
            if self.ingesters.polymarket.max_markets_per_alert == 0 {
                bail!("ingesters.polymarket.max_markets_per_alert must be > 0");
            }
            if self.ingesters.polymarket.min_match_tokens == 0 {
                bail!("ingesters.polymarket.min_match_tokens must be > 0");
            }
            if self.ingesters.polymarket.max_spread <= 0.0 {
                bail!("ingesters.polymarket.max_spread must be > 0");
            }
            if self
                .ingesters
                .polymarket
                .watch_slugs
                .iter()
                .any(|s| s.trim().is_empty())
            {
                bail!("ingesters.polymarket.watch_slugs must not contain empty slugs");
            }
        }

        // World events
        if self.world_events.corroboration_window_secs == 0 {
            bail!("world_events.corroboration_window_secs must be > 0");
        }
        if self.world_events.min_distinct_domains == 0 {
            bail!("world_events.min_distinct_domains must be > 0");
        }

        // Narrative synchronization detector
        if self.narrative_sync.enabled {
            if self.narrative_sync.window_secs == 0 {
                bail!("narrative_sync.window_secs must be > 0");
            }
            if self.narrative_sync.min_distinct_domains < 2 {
                bail!("narrative_sync.min_distinct_domains must be >= 2");
            }
            if self.narrative_sync.min_distinct_owner_groups == 0 {
                bail!("narrative_sync.min_distinct_owner_groups must be >= 1");
            }
            if self.narrative_sync.tight_burst_secs == 0 {
                bail!("narrative_sync.tight_burst_secs must be > 0");
            }
        }

        // LLM constraints
        if self.llm.enabled {
            let parsed = Url::parse(&self.llm.endpoint)
                .with_context(|| format!("invalid llm.endpoint '{}'", self.llm.endpoint))?;
            if parsed.scheme() != "http" && parsed.scheme() != "https" {
                bail!("llm.endpoint must use http or https");
            }
            if self.llm.model.trim().is_empty() {
                bail!("llm.model must not be empty when llm is enabled");
            }
            if self.llm.timeout_secs == 0 {
                bail!("llm.timeout_secs must be > 0");
            }
        }

        // Feeds
        let mut feed_urls = HashSet::new();
        for feed in &self.feeds {
            if feed.name.trim().is_empty() {
                bail!("feed name must not be empty");
            }
            let parsed = Url::parse(&feed.url)
                .with_context(|| format!("invalid feed url '{}'", feed.url))?;
            if parsed.scheme() != "http" && parsed.scheme() != "https" {
                bail!("feed url '{}' must use http or https", feed.url);
            }
            if feed.interval_secs == 0 {
                bail!("feed '{}' interval_secs must be > 0", feed.name);
            }
            if !feed_urls.insert(feed.url.as_str()) {
                bail!("duplicate feed url '{}'", feed.url);
            }
        }

        // Topics & Aho-Corasick automaton compilation verification
        let mut topic_ids = HashSet::new();
        for topic in &self.topics {
            if topic.id.trim().is_empty() {
                bail!("topic id must not be empty");
            }
            if !topic_ids.insert(topic.id.as_str()) {
                bail!("duplicate topic id '{}'", topic.id);
            }
            if topic.any_keywords.is_empty() {
                bail!(
                    "topic '{}' must define at least one any_keywords entry",
                    topic.id
                );
            }
            if topic.any_keywords.iter().any(|k| k.trim().is_empty()) {
                bail!(
                    "topic '{}' contains empty keyword in any_keywords",
                    topic.id
                );
            }
            if topic.must_keywords.iter().any(|k| k.trim().is_empty()) {
                bail!(
                    "topic '{}' contains empty keyword in must_keywords",
                    topic.id
                );
            }
            if topic.exclude_keywords.iter().any(|k| k.trim().is_empty()) {
                bail!(
                    "topic '{}' contains empty keyword in exclude_keywords",
                    topic.id
                );
            }

            AhoCorasickBuilder::new()
                .ascii_case_insensitive(true)
                .build(&topic.any_keywords)
                .with_context(|| format!("failed to build automaton for topic '{}'", topic.id))?;
            if !topic.must_keywords.is_empty() {
                AhoCorasickBuilder::new()
                    .ascii_case_insensitive(true)
                    .build(&topic.must_keywords)
                    .with_context(|| {
                        format!(
                            "failed to build must_keywords automaton for topic '{}'",
                            topic.id
                        )
                    })?;
            }
            if !topic.exclude_keywords.is_empty() {
                AhoCorasickBuilder::new()
                    .ascii_case_insensitive(true)
                    .build(&topic.exclude_keywords)
                    .with_context(|| {
                        format!(
                            "failed to build exclude_keywords automaton for topic '{}'",
                            topic.id
                        )
                    })?;
            }
        }

        Ok(())
    }
}

fn default_db_path() -> String {
    "./data/klaxon.db".to_string()
}

fn default_timezone() -> String {
    "UTC".to_string()
}

fn default_user_agent() -> String {
    "Klaxon/0.1 (https://example.local/klaxon; contact@example.com)".to_string()
}

fn default_normal_rate_limit() -> usize {
    10
}

fn default_urgent_rate_limit() -> usize {
    5
}

fn default_rate_limit_window_secs() -> u64 {
    600
}

fn default_true() -> bool {
    true
}

fn default_bind() -> String {
    "127.0.0.1:8080".to_string()
}

fn default_ntfy_base_url() -> String {
    "https://ntfy.sh".to_string()
}

fn default_telegram_api_base() -> String {
    "https://api.telegram.org".to_string()
}

fn default_jetstream_endpoint() -> String {
    "wss://jetstream.us-east.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents".to_string()
}

fn default_jetstream_fallback() -> Option<String> {
    Some(
        "wss://jetstream.us-west.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents"
            .to_string(),
    )
}

fn default_jetstream_collections() -> Vec<String> {
    vec!["app.bsky.feed.post".to_string()]
}

fn default_wikimedia_endpoint() -> String {
    "https://stream.wikimedia.org/v2/stream/recentchange".to_string()
}

fn default_wikis() -> Vec<String> {
    vec!["enwiki".to_string()]
}

fn default_wiki_window_secs() -> u64 {
    300
}

fn default_corroborated_editors() -> usize {
    6
}

fn default_standalone_editors() -> usize {
    14
}

fn default_high_tier() -> AlertTier {
    AlertTier::High
}

fn default_normal_tier() -> AlertTier {
    AlertTier::Normal
}

fn default_ignored_title_patterns() -> Vec<String> {
    vec![
        "^Deaths in \\d{4}$".to_string(),
        "^Portal:".to_string(),
        "^List of ".to_string(),
    ]
}

fn default_interval_secs() -> u64 {
    60
}

fn default_min_magnitude() -> f64 {
    6.5
}

fn default_min_significance() -> i64 {
    600
}

fn default_usgs_endpoints() -> Vec<String> {
    vec![
        "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/significant_hour.geojson"
            .to_string(),
        "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/4.5_hour.geojson".to_string(),
    ]
}

fn default_polymarket_gamma_base_url() -> String {
    "https://gamma-api.polymarket.com".to_string()
}

fn default_polymarket_interval_secs() -> u64 {
    300
}

fn default_polymarket_max_markets() -> usize {
    300
}

fn default_polymarket_min_volume_24h() -> f64 {
    10_000.0
}

fn default_polymarket_min_liquidity() -> f64 {
    5_000.0
}

fn default_polymarket_max_spread() -> f64 {
    0.10
}

fn default_polymarket_tag_ids() -> Vec<u64> {
    vec![2, 100265, 100328, 21, 1401, 107, 101970, 144, 159]
}

fn default_polymarket_exclude_slug_prefixes() -> Vec<String> {
    vec![
        "nba-".to_string(),
        "nfl-".to_string(),
        "nhl-".to_string(),
        "mlb-".to_string(),
        "wnba-".to_string(),
        "ufc-".to_string(),
        "boxing-".to_string(),
        "soccer-".to_string(),
        "f1-".to_string(),
        "tennis-".to_string(),
        "golf-".to_string(),
        "cfb-".to_string(),
        "cbb-".to_string(),
        "cs2-".to_string(),
    ]
}

fn default_polymarket_max_markets_per_alert() -> usize {
    1
}

fn default_polymarket_min_match_tokens() -> usize {
    2
}

fn default_corroboration_window_secs() -> u64 {
    900
}

fn default_min_distinct_domains() -> usize {
    3
}

fn default_cluster_cooldown_secs() -> u64 {
    3600
}

fn default_sync_window_secs() -> u64 {
    900
}

fn default_tight_burst_secs() -> u64 {
    300
}

fn default_min_story_coherence() -> f64 {
    0.15
}

fn default_llm_endpoint() -> String {
    "http://127.0.0.1:11434/v1/chat/completions".to_string()
}

fn default_llm_model() -> String {
    "qwen2.5:3b".to_string()
}

fn default_llm_timeout_secs() -> u64 {
    8
}

fn default_min_severity() -> u8 {
    7
}

fn default_topic_cooldown_secs() -> u64 {
    300
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn example_config_parses_and_validates() {
        let raw = include_str!("../config.example.toml");
        let cfg = Config::parse_toml(raw).expect("example config should be valid");
        assert_eq!(cfg.feeds.len(), 67);
        assert_eq!(cfg.ingesters.jetstream.dids.len(), 16);
        assert_eq!(cfg.topics.len(), 1);
        assert_eq!(cfg.general.timezone, "Australia/Melbourne");
    }

    #[test]
    fn rejects_invalid_regex_in_wikimedia() {
        let raw = r#"
[ingesters.wikimedia]
enabled = true
ignored_title_patterns = ["[unclosed"]
"#;
        let err = Config::parse_toml(raw).unwrap_err();
        assert!(err.to_string().contains("invalid regex"));
    }

    #[test]
    fn rejects_too_many_jetstream_dids() {
        let mut cfg = Config::parse_toml("").unwrap();
        cfg.ingesters.jetstream.dids = (0..=MAX_JETSTREAM_DIDS)
            .map(|i| format!("did:plc:user{i}"))
            .collect();
        let err = cfg.validate().unwrap_err();
        assert!(err.to_string().contains("exceeds maximum"));
    }

    #[test]
    fn rejects_invalid_timezone() {
        let raw = r#"
[general]
timezone = "Mars/Olympus_Mons"
"#;
        assert!(Config::parse_toml(raw).is_err());
    }

    #[test]
    fn rejects_invalid_polymarket_config() {
        let raw = r#"
[ingesters.polymarket]
enabled = true
gamma_base_url = "ftp://gamma.example"
"#;
        let err = Config::parse_toml(raw).unwrap_err();
        assert!(err.to_string().contains("gamma_base_url"));

        let raw = r#"
[ingesters.polymarket]
enabled = true
min_match_tokens = 0
"#;
        let err = Config::parse_toml(raw).unwrap_err();
        assert!(err.to_string().contains("min_match_tokens"));

        let raw = r#"
[ingesters.polymarket]
enabled = true
watch_slugs = ["  "]
"#;
        let err = Config::parse_toml(raw).unwrap_err();
        assert!(err.to_string().contains("watch_slugs"));
    }

    #[test]
    fn rejects_duplicate_topic_ids() {
        let raw = r#"
[[topics]]
id = "dup"
any_keywords = ["rust"]

[[topics]]
id = "dup"
any_keywords = ["cargo"]
"#;
        assert!(Config::parse_toml(raw).is_err());
    }
}
