use crate::config::{NarrativeSyncConfig, WikimediaConfig, WorldEventsConfig};
use crate::ingest::wikimedia::wikipedia_article_url;
use crate::market::{MarketIndex, format_market_line};
use crate::models::{
    AlertMessage, AlertTier, NormalizedEvent, SourceKind, SyncClassification, SyncClusterContext,
    SyncClusterItem, WikiEditEvent,
};
use crate::pipeline::dedup::{
    extract_entities, jaccard_similarity, normalize_title_tokens, sha256_hex,
};
use chrono::{DateTime, Timelike, Utc};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

const WIRE_WIKI_CORROBORATION_WINDOW_SECS: i64 = 30 * 60;
const ORGANIC_TRIGGER_WINDOW_SECS: i64 = 30 * 60;
const WIKI_ORGANIC_MIN_EDITORS: usize = 3;

#[derive(Debug, Clone)]
struct WireMention {
    domain: String,
    source_name: String,
    url: String,
    ts: i64,
}

#[derive(Debug, Clone)]
struct WikiEditRecord {
    user: String,
    ts: i64,
    comment: String,
}

#[derive(Debug, Clone)]
struct SyncMention {
    domain: String,
    source_name: String,
    owner_group: String,
    country: Option<String>,
    title: String,
    excerpt: String,
    url: String,
    published_at: DateTime<Utc>,
    ingested_ts: i64,
}

pub struct WorldEventEngine {
    world_events_enabled: bool,
    corroboration_window_secs: i64,
    min_distinct_domains: usize,
    cluster_cooldown_secs: i64,

    wiki_window_secs: i64,
    wiki_corroborated_editors: usize,
    wiki_standalone_editors: usize,
    wiki_standalone_tier: AlertTier,
    wiki_cooldown_secs: i64,

    sync_enabled: bool,
    sync_window_secs: i64,
    sync_min_distinct_domains: usize,
    sync_min_distinct_owner_groups: usize,
    sync_tight_burst_secs: i64,
    sync_cooldown_secs: i64,
    sync_tier: AlertTier,
    sync_bypass_quiet_hours: bool,
    sync_alert_on_wire: bool,
    sync_alert_on_network_push: bool,
    sync_min_story_coherence: f64,

    /// Known world-wire domains (configured + observed) for reporting silent outlets.
    known_wire_domains: HashSet<String>,

    /// entity_token -> recent wire mentions (sliding window)
    entity_mentions: HashMap<String, VecDeque<WireMention>>,
    /// entity_token -> last fired epoch
    entity_cooldowns: HashMap<String, i64>,

    /// normalized wire title tokens -> recent wire mentions (30 min window for Wikipedia corroboration)
    recent_wire_tokens: HashMap<String, VecDeque<WireMention>>,

    /// wikipedia article title -> recent human edits (5 min sliding window)
    wiki_edits: HashMap<String, VecDeque<WikiEditRecord>>,
    /// wikipedia article title -> last fired epoch
    wiki_cooldowns: HashMap<String, i64>,

    /// framing phrase (3-gram / 4-gram) -> recent mentions across distinct outlets
    phrase_mentions: HashMap<String, VecDeque<SyncMention>>,
    /// phrase -> last fired epoch
    phrase_cooldowns: HashMap<String, i64>,

    /// content token -> last epoch seen in an organic breaking trigger (USGS quake or Wikipedia edit activity)
    organic_trigger_tokens: HashMap<String, i64>,

    /// Optional read-only Polymarket quote index for enriching narrative-sync alerts.
    market_index: Option<Arc<MarketIndex>>,
}

impl WorldEventEngine {
    pub fn new(
        world_cfg: &WorldEventsConfig,
        wiki_cfg: &WikimediaConfig,
        sync_cfg: &NarrativeSyncConfig,
        configured_wire_domains: Vec<String>,
    ) -> Self {
        let known_wire_domains = configured_wire_domains
            .into_iter()
            .map(|d| d.to_ascii_lowercase())
            .collect();

        Self {
            world_events_enabled: world_cfg.enabled,
            corroboration_window_secs: world_cfg.corroboration_window_secs as i64,
            min_distinct_domains: world_cfg.min_distinct_domains,
            cluster_cooldown_secs: world_cfg.cluster_cooldown_secs as i64,
            wiki_window_secs: wiki_cfg.window_secs as i64,
            wiki_corroborated_editors: wiki_cfg.corroborated_unique_editors,
            wiki_standalone_editors: wiki_cfg.standalone_unique_editors,
            wiki_standalone_tier: wiki_cfg.standalone_tier,
            wiki_cooldown_secs: wiki_cfg.cooldown_secs as i64,
            sync_enabled: sync_cfg.enabled,
            sync_window_secs: sync_cfg.window_secs as i64,
            sync_min_distinct_domains: sync_cfg.min_distinct_domains,
            sync_min_distinct_owner_groups: sync_cfg.min_distinct_owner_groups,
            sync_tight_burst_secs: sync_cfg.tight_burst_secs as i64,
            sync_cooldown_secs: sync_cfg.cluster_cooldown_secs as i64,
            sync_tier: sync_cfg.tier,
            sync_bypass_quiet_hours: sync_cfg.bypass_quiet_hours,
            sync_alert_on_wire: sync_cfg.alert_on_wire_syndication,
            sync_alert_on_network_push: sync_cfg.alert_on_network_push,
            sync_min_story_coherence: sync_cfg.min_story_coherence,
            known_wire_domains,
            entity_mentions: HashMap::new(),
            entity_cooldowns: HashMap::new(),
            recent_wire_tokens: HashMap::new(),
            wiki_edits: HashMap::new(),
            wiki_cooldowns: HashMap::new(),
            phrase_mentions: HashMap::new(),
            phrase_cooldowns: HashMap::new(),
            organic_trigger_tokens: HashMap::new(),
            market_index: None,
        }
    }

    /// Attaches a shared Polymarket quote index used to add related market odds,
    /// recent repricing, and volume to narrative-sync alerts.
    pub fn with_market_index(mut self, market_index: Arc<MarketIndex>) -> Self {
        self.market_index = Some(market_index);
        self
    }

    /// Records organic physical-event triggers (e.g. USGS earthquakes) so narrative-sync
    /// detection can distinguish genuine physical breaking events from unprompted framing bursts.
    pub fn record_organic_event(&mut self, event: &NormalizedEvent, now_epoch: i64) {
        if event.source_kind == SourceKind::Usgs || event.hard_event.is_some() {
            for tok in meaningful_title_tokens(&event.title) {
                self.organic_trigger_tokens.insert(tok, now_epoch);
            }
        }
    }

    /// Processes a normalized wire/social item for cross-source corroboration
    /// and indexes its tokens for Wikipedia edit-burst corroboration.
    pub fn process_wire_event(
        &mut self,
        event: &NormalizedEvent,
        now_epoch: i64,
    ) -> Option<AlertMessage> {
        self.record_organic_event(event, now_epoch);

        if !event.is_world_wire {
            return None;
        }

        let domain_lower = event.source_domain.to_ascii_lowercase();
        self.known_wire_domains.insert(domain_lower.clone());

        if !self.world_events_enabled {
            return None;
        }

        let mention = WireMention {
            domain: domain_lower,
            source_name: event.source_name.clone(),
            url: event.url.clone(),
            ts: now_epoch,
        };

        // 1. Index tokens for 30-min Wikipedia corroboration window
        for tok in meaningful_title_tokens(&event.title) {
            let entry = self.recent_wire_tokens.entry(tok).or_default();
            prune_mentions(entry, now_epoch - WIRE_WIKI_CORROBORATION_WINDOW_SECS);
            entry.push_back(mention.clone());
        }

        // 2. Track entities for cross-source wire corroboration
        let entities: Vec<String> = if event.entities.is_empty() {
            extract_entities(&event.title)
        } else {
            event.entities.clone()
        };

        if entities.is_empty() {
            return None;
        }

        let cutoff = now_epoch - self.corroboration_window_secs;

        // First insert this mention under every extracted entity
        for ent in &entities {
            let list = self.entity_mentions.entry(ent.clone()).or_default();
            prune_mentions(list, cutoff);
            list.push_back(mention.clone());
        }

        // Check if any entity of this event is already under cluster cooldown
        let any_in_cooldown = entities.iter().any(|ent| {
            self.entity_cooldowns
                .get(ent)
                .is_some_and(|&last| now_epoch - last < self.cluster_cooldown_secs)
        });
        if any_in_cooldown {
            return None;
        }

        // Find the strongest entity cluster (prefer longest phrase with >= min_distinct_domains)
        let mut best: Option<(String, Vec<WireMention>, usize)> = None;
        for ent in &entities {
            if let Some(list) = self.entity_mentions.get(ent) {
                let mut distinct_domains: HashSet<&str> = HashSet::new();
                let mut unique_domain_mentions: Vec<WireMention> = Vec::new();
                for m in list {
                    if distinct_domains.insert(m.domain.as_str()) {
                        unique_domain_mentions.push(m.clone());
                    }
                }
                let count = distinct_domains.len();
                if count >= self.min_distinct_domains {
                    let replace = match &best {
                        None => true,
                        Some((prev_ent, _, prev_count)) => {
                            count > *prev_count
                                || (count == *prev_count && ent.len() > prev_ent.len())
                        }
                    };
                    if replace {
                        best = Some((ent.clone(), unique_domain_mentions, count));
                    }
                }
            }
        }

        let (trigger_entity, corroborating, domain_count) = best?;

        // Put all entities in this event on cooldown so overlapping tokens don't double-fire
        for ent in &entities {
            self.entity_cooldowns.insert(ent.clone(), now_epoch);
        }

        let sources_str: Vec<String> = corroborating
            .iter()
            .map(|m| m.source_name.clone())
            .collect();
        let related_urls: Vec<String> = corroborating.iter().map(|m| m.url.clone()).collect();

        let summary = format!(
            "Corroborated by {} independent domains ({}) within {}m regarding '{}': {}",
            domain_count,
            sources_str.join(", "),
            self.corroboration_window_secs / 60,
            trigger_entity,
            event.title
        );

        Some(AlertMessage {
            dedup_key: sha256_hex(&format!("world:{trigger_entity}:{now_epoch}")),
            rule_id: format!("world:corroborated:{trigger_entity}"),
            tier: AlertTier::Urgent,
            title: format!("World Event ({domain_count} sources): {}", event.title),
            summary,
            url: event.url.clone(),
            source_name: sources_str.join(" + "),
            source_kind: event.source_kind,
            created_at: Utc::now(),
            bypass_quiet_hours: true,
            related_urls,
            is_health_alert: false,
            sync_context: None,
        })
    }

    /// Detects verbatim phrase / talking-point convergence across multiple distinct domains,
    /// classifies the synchronization pattern (NetworkPush, EmbargoOrPrDrop, CoordinatedFraming,
    /// WireSyndication, OrganicBreaking), and generates a deterministic analysis (enriched by Stage 3 LLM if enabled).
    pub fn process_narrative_sync(
        &mut self,
        event: &NormalizedEvent,
        now_epoch: i64,
    ) -> Option<AlertMessage> {
        if !self.sync_enabled || event.source_kind == SourceKind::Usgs {
            return None;
        }

        // Ignore stale RSS backfill articles published outside the synchronization window
        let pub_ts = event.published_at.timestamp();
        if now_epoch - pub_ts > self.sync_window_secs {
            return None;
        }

        let phrases = extract_framing_ngrams(&event.title, &event.body);
        if phrases.is_empty() {
            return None;
        }

        let domain_lower = event.source_domain.to_ascii_lowercase();
        let owner_group = event
            .owner_group
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&domain_lower)
            .to_ascii_lowercase();

        let excerpt: String = event.body.chars().take(280).collect();
        let mention = SyncMention {
            domain: domain_lower,
            source_name: event.source_name.clone(),
            owner_group,
            country: event.country.clone(),
            title: event.title.clone(),
            excerpt,
            url: event.url.clone(),
            published_at: event.published_at,
            ingested_ts: now_epoch,
        };

        let cutoff = now_epoch - self.sync_window_secs;
        for phrase in &phrases {
            let list = self.phrase_mentions.entry(phrase.clone()).or_default();
            while let Some(front) = list.front() {
                if front.published_at.timestamp() < cutoff || front.ingested_ts < cutoff {
                    list.pop_front();
                } else {
                    break;
                }
            }
            list.push_back(mention.clone());
        }

        // Suppress if any phrase of this article is already within cluster cooldown
        let any_in_cooldown = phrases.iter().any(|p| {
            self.phrase_cooldowns
                .get(p)
                .is_some_and(|&last| now_epoch - last < self.sync_cooldown_secs)
        });
        if any_in_cooldown {
            return None;
        }

        // Select the strongest converging phrase that satisfies domain, owner-group,
        // and story-coherence thresholds.
        let mut best: Option<(String, Vec<SyncMention>, usize)> = None;
        for phrase in &phrases {
            if let Some(list) = self.phrase_mentions.get(phrase) {
                let mut seen_domains: HashSet<&str> = HashSet::new();
                let mut unique_domain_mentions: Vec<SyncMention> = Vec::new();
                for m in list {
                    if seen_domains.insert(m.domain.as_str()) {
                        unique_domain_mentions.push(m.clone());
                    }
                }
                if unique_domain_mentions.len() < self.sync_min_distinct_domains {
                    continue;
                }

                // Count distinct ownership groups and pick one representative per owner
                // when evaluating cross-owner clusters (prevents a single shared CMS from
                // inflating outlet count).
                let mut seen_owners: HashSet<&str> = HashSet::new();
                let mut unique_owner_mentions: Vec<SyncMention> = Vec::new();
                for m in &unique_domain_mentions {
                    if seen_owners.insert(m.owner_group.as_str()) {
                        unique_owner_mentions.push(m.clone());
                    }
                }
                let distinct_owners = unique_owner_mentions.len();

                let (selected_mentions, score_count) =
                    if distinct_owners == 1 && self.sync_alert_on_network_push {
                        (unique_domain_mentions, seen_domains.len())
                    } else if distinct_owners >= self.sync_min_distinct_owner_groups {
                        (unique_owner_mentions, distinct_owners)
                    } else {
                        continue;
                    };

                // Enforce story coherence so unrelated articles colliding on a generic phrase
                // do not cluster together.
                let coherence = story_coherence_score(&selected_mentions);
                if coherence < self.sync_min_story_coherence {
                    continue;
                }

                let replace = match &best {
                    None => true,
                    Some((prev_p, _, prev_c)) => {
                        score_count > *prev_c
                            || (score_count == *prev_c && phrase.len() > prev_p.len())
                    }
                };
                if replace {
                    best = Some((phrase.clone(), selected_mentions, score_count));
                }
            }
        }

        let (trigger_phrase, cluster_mentions, outlet_count) = best?;

        // Put all phrases from this event on cooldown so overlapping n-grams never double-fire
        for phrase in &phrases {
            self.phrase_cooldowns.insert(phrase.clone(), now_epoch);
        }

        let ctx = self.build_sync_context(trigger_phrase, cluster_mentions, now_epoch);

        // Guard: actual publish-time spread must genuinely fall within the sync window
        if ctx.spread_secs > self.sync_window_secs {
            return None;
        }

        if ctx.classification == SyncClassification::WireSyndication && !self.sync_alert_on_wire {
            return None;
        }
        if ctx.classification == SyncClassification::NetworkPush && !self.sync_alert_on_network_push
        {
            return None;
        }

        let summary = format_deterministic_sync_summary(&ctx);
        let related_urls: Vec<String> = ctx.items.iter().map(|i| i.url.clone()).collect();
        let sources_joined = ctx
            .items
            .iter()
            .map(|i| i.source_name.as_str())
            .collect::<Vec<_>>()
            .join(" + ");

        let slug: String = ctx
            .trigger_phrase
            .chars()
            .map(|c| if c.is_alphanumeric() { c } else { '-' })
            .take(40)
            .collect();

        Some(AlertMessage {
            dedup_key: sha256_hex(&format!("sync:{}:{now_epoch}", ctx.trigger_phrase)),
            rule_id: format!("sync:{}:{slug}", classification_slug(ctx.classification)),
            tier: self.sync_tier,
            title: format!(
                "{} ({outlet_count} outlets): \"{}\"",
                ctx.classification, ctx.trigger_phrase
            ),
            summary,
            url: event.url.clone(),
            source_name: sources_joined,
            source_kind: event.source_kind,
            created_at: Utc::now(),
            bypass_quiet_hours: self.sync_bypass_quiet_hours,
            related_urls,
            is_health_alert: false,
            sync_context: Some(ctx),
        })
    }

    fn build_sync_context(
        &self,
        trigger_phrase: String,
        mentions: Vec<SyncMention>,
        now_epoch: i64,
    ) -> SyncClusterContext {
        let mut min_ts = i64::MAX;
        let mut max_ts = i64::MIN;
        let mut boundary_hits = 0_usize;
        let mut wire_hits = 0_usize;

        let mut owner_set: HashSet<String> = HashSet::new();
        let mut country_set: HashSet<String> = HashSet::new();
        let mut covered_set: HashSet<String> = HashSet::new();
        let mut title_token_sets: Vec<Vec<String>> = Vec::with_capacity(mentions.len());
        let mut items: Vec<SyncClusterItem> = Vec::with_capacity(mentions.len());

        for m in mentions {
            let ts = m.published_at.timestamp();
            if ts < min_ts {
                min_ts = ts;
            }
            if ts > max_ts {
                max_ts = ts;
            }

            let minute = m.published_at.minute();
            if matches!(minute, 0 | 1 | 2 | 29 | 30 | 31 | 59) {
                boundary_hits += 1;
            }

            if contains_wire_attribution(&m.title, &m.excerpt) {
                wire_hits += 1;
            }

            owner_set.insert(m.owner_group.clone());
            if let Some(c) = &m.country {
                if !c.trim().is_empty() {
                    country_set.insert(c.trim().to_uppercase());
                }
            }
            covered_set.insert(m.domain.clone());
            title_token_sets.push(normalize_title_tokens(&m.title));

            items.push(SyncClusterItem {
                source_name: m.source_name,
                domain: m.domain,
                owner_group: m.owner_group,
                country: m.country,
                title: m.title,
                excerpt: m.excerpt,
                url: m.url,
                published_at: m.published_at,
            });
        }

        let spread_secs = if max_ts >= min_ts { max_ts - min_ts } else { 0 };
        let boundary_aligned = !items.is_empty() && boundary_hits * 2 >= items.len();
        let has_wire_attribution = wire_hits > 0;
        let avg_jaccard = average_pairwise_jaccard(&title_token_sets);

        // Check whether any meaningful token in the trigger phrase or headlines matches
        // an organic physical/Wikipedia trigger in the last 30 minutes.
        let organic_cutoff = now_epoch - ORGANIC_TRIGGER_WINDOW_SECS;
        let mut cluster_tokens: HashSet<String> = meaningful_title_tokens(&trigger_phrase)
            .into_iter()
            .collect();
        for item in &items {
            cluster_tokens.extend(meaningful_title_tokens(&item.title));
        }
        let has_organic_trigger = cluster_tokens.iter().any(|tok| {
            self.organic_trigger_tokens
                .get(tok)
                .is_some_and(|&ts| ts >= organic_cutoff)
        });

        let classification = if has_wire_attribution {
            SyncClassification::WireSyndication
        } else if owner_set.len() == 1 && covered_set.len() >= 2 {
            SyncClassification::NetworkPush
        } else if spread_secs <= self.sync_tight_burst_secs
            && !has_organic_trigger
            && (boundary_aligned || avg_jaccard >= 0.55)
        {
            SyncClassification::EmbargoOrPrDrop
        } else if !has_organic_trigger {
            SyncClassification::CoordinatedFraming
        } else {
            SyncClassification::OrganicBreaking
        };

        let mut owner_groups: Vec<String> = owner_set.into_iter().collect();
        owner_groups.sort();
        let mut countries: Vec<String> = country_set.into_iter().collect();
        countries.sort();
        let mut covered_domains: Vec<String> = covered_set.iter().cloned().collect();
        covered_domains.sort();
        let mut silent_wire_domains: Vec<String> = self
            .known_wire_domains
            .difference(&covered_set)
            .cloned()
            .collect();
        silent_wire_domains.sort();

        let mut ctx = SyncClusterContext {
            trigger_phrase,
            classification,
            spread_secs,
            boundary_aligned,
            has_wire_attribution,
            has_organic_trigger,
            owner_groups,
            countries,
            items,
            covered_domains,
            silent_wire_domains,
            markets: Vec::new(),
        };
        if let Some(index) = &self.market_index {
            index.enrich_sync_context(&mut ctx);
        }
        ctx
    }

    /// Processes a human Wikipedia main-namespace edit event and detects unique-editor bursts.
    pub fn process_wiki_edit(
        &mut self,
        edit: &WikiEditEvent,
        now_epoch: i64,
    ) -> Option<AlertMessage> {
        let cutoff = now_epoch - self.wiki_window_secs;
        let (unique_count, recent_comments) = {
            let entry = self.wiki_edits.entry(edit.title.clone()).or_default();
            while let Some(front) = entry.front() {
                if front.ts < cutoff {
                    entry.pop_front();
                } else {
                    break;
                }
            }

            entry.push_back(WikiEditRecord {
                user: edit.user.clone(),
                ts: now_epoch,
                comment: edit.comment.clone(),
            });

            let unique_users: HashSet<&str> = entry.iter().map(|e| e.user.as_str()).collect();
            let unique_count = unique_users.len();
            let recent_comments: Vec<String> = entry
                .iter()
                .rev()
                .filter_map(|r| {
                    let c = r.comment.trim();
                    if c.is_empty() {
                        None
                    } else {
                        Some(c.chars().take(100).collect::<String>())
                    }
                })
                .take(3)
                .collect();
            (unique_count, recent_comments)
        };

        // Any article with >= 3 distinct human editors signals organic public interest
        if unique_count >= WIKI_ORGANIC_MIN_EDITORS {
            for tok in meaningful_title_tokens(&edit.title) {
                self.organic_trigger_tokens.insert(tok, now_epoch);
            }
        }

        // Check per-article cooldown
        if let Some(&last) = self.wiki_cooldowns.get(&edit.title) {
            if now_epoch - last < self.wiki_cooldown_secs {
                return None;
            }
        }

        let wire_matches = self.find_corroborating_wire_mentions(&edit.title, now_epoch);

        let triggered_tier =
            if unique_count >= self.wiki_corroborated_editors && !wire_matches.is_empty() {
                Some((AlertTier::Urgent, true, "corroborated"))
            } else if unique_count >= self.wiki_standalone_editors {
                let bypass = self.wiki_standalone_tier == AlertTier::Urgent;
                Some((self.wiki_standalone_tier, bypass, "standalone"))
            } else {
                None
            };

        let (tier, bypass_quiet_hours, mode) = triggered_tier?;

        self.wiki_cooldowns.insert(edit.title.clone(), now_epoch);

        let article_url = wikipedia_article_url(&edit.title);
        let mut related_urls: Vec<String> = wire_matches.iter().map(|m| m.url.clone()).collect();
        related_urls.sort();
        related_urls.dedup();

        let mut summary = format!(
            "Wikipedia article '{}' edited by {} unique human editors in {}m ({} burst).",
            edit.title,
            unique_count,
            self.wiki_window_secs / 60,
            mode
        );
        if !recent_comments.is_empty() {
            summary.push_str(" Recent edits: ");
            summary.push_str(&recent_comments.join(" | "));
        }

        Some(AlertMessage {
            dedup_key: sha256_hex(&format!("wiki:{}:{now_epoch}", edit.title)),
            rule_id: format!("wiki:{mode}:{}", edit.title.to_lowercase()),
            tier,
            title: format!(
                "Wikipedia Edit Surge: {} ({unique_count} editors)",
                edit.title
            ),
            summary,
            url: article_url,
            source_name: "Wikimedia EventStreams".to_string(),
            source_kind: SourceKind::WikimediaBurst,
            created_at: Utc::now(),
            bypass_quiet_hours,
            related_urls,
            is_health_alert: false,
            sync_context: None,
        })
    }

    fn find_corroborating_wire_mentions(
        &mut self,
        article_title: &str,
        now_epoch: i64,
    ) -> Vec<WireMention> {
        let cutoff = now_epoch - WIRE_WIKI_CORROBORATION_WINDOW_SECS;
        let tokens = meaningful_title_tokens(article_title);
        let mut matches = Vec::new();
        let mut seen_urls = HashSet::new();

        for tok in tokens {
            if let Some(list) = self.recent_wire_tokens.get_mut(&tok) {
                prune_mentions(list, cutoff);
                for m in list.iter() {
                    if seen_urls.insert(m.url.clone()) {
                        matches.push(m.clone());
                    }
                }
            }
        }
        matches
    }

    /// Periodic memory hygiene to evict expired map keys.
    pub fn prune_all(&mut self, now_epoch: i64) {
        let wire_cutoff = now_epoch - self.corroboration_window_secs;
        self.entity_mentions.retain(|_, list| {
            prune_mentions(list, wire_cutoff);
            !list.is_empty()
        });

        let wiki_wire_cutoff = now_epoch - WIRE_WIKI_CORROBORATION_WINDOW_SECS;
        self.recent_wire_tokens.retain(|_, list| {
            prune_mentions(list, wiki_wire_cutoff);
            !list.is_empty()
        });

        let wiki_cutoff = now_epoch - self.wiki_window_secs;
        self.wiki_edits.retain(|_, list| {
            while let Some(front) = list.front() {
                if front.ts < wiki_cutoff {
                    list.pop_front();
                } else {
                    break;
                }
            }
            !list.is_empty()
        });

        let sync_cutoff = now_epoch - self.sync_window_secs;
        self.phrase_mentions.retain(|_, list| {
            while let Some(front) = list.front() {
                if front.published_at.timestamp() < sync_cutoff || front.ingested_ts < sync_cutoff {
                    list.pop_front();
                } else {
                    break;
                }
            }
            !list.is_empty()
        });

        let organic_cutoff = now_epoch - ORGANIC_TRIGGER_WINDOW_SECS;
        self.organic_trigger_tokens
            .retain(|_, &mut ts| ts >= organic_cutoff);

        self.entity_cooldowns
            .retain(|_, &mut ts| now_epoch - ts < self.cluster_cooldown_secs);
        self.wiki_cooldowns
            .retain(|_, &mut ts| now_epoch - ts < self.wiki_cooldown_secs);
        self.phrase_cooldowns
            .retain(|_, &mut ts| now_epoch - ts < self.sync_cooldown_secs);
    }
}

fn classification_slug(c: SyncClassification) -> &'static str {
    match c {
        SyncClassification::WireSyndication => "wire",
        SyncClassification::EmbargoOrPrDrop => "embargo",
        SyncClassification::NetworkPush => "network",
        SyncClassification::CoordinatedFraming => "framing",
        SyncClassification::OrganicBreaking => "organic",
    }
}

/// Formats a duration in seconds into a compact human-readable form (e.g. `45s`, `3m 10s`).
pub fn format_spread_duration(secs: i64) -> String {
    let s = secs.max(0);
    if s < 60 {
        format!("{s}s")
    } else if s % 60 == 0 {
        format!("{}m", s / 60)
    } else {
        format!("{}m {}s", s / 60, s % 60)
    }
}

fn truncate_ellipsis(s: &str, max_chars: usize) -> String {
    let mut chars = s.chars();
    let head: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{}…", head.trim_end())
    } else {
        head
    }
}

/// Formats a compact, mobile-friendly Markdown narrative-synchronization brief (~450-650 chars)
/// putting the pattern, blocs, and implication first so push banners never truncate key info.
/// Individual outlet links are attached as tappable `ntfy` action buttons (`X-Actions`).
pub fn format_deterministic_sync_summary(ctx: &SyncClusterContext) -> String {
    let spread = format_spread_duration(ctx.spread_secs);
    let timing_note = if ctx.boundary_aligned {
        format!("{spread} spread (clock-aligned)")
    } else {
        format!("{spread} spread")
    };

    let owners = if ctx.owner_groups.is_empty() {
        "unknown".to_string()
    } else {
        ctx.owner_groups.join(", ")
    };

    let blocs_line = if ctx.countries.is_empty() {
        format!("**Blocs:** {owners}")
    } else {
        format!("**Blocs:** {owners} ({})", ctx.countries.join(", "))
    };

    let implication = deterministic_repercussion_hint(ctx);

    let mut sections = vec![
        format!("**{}** · {}", ctx.classification, timing_note),
        blocs_line,
    ];
    if !ctx.markets.is_empty() {
        let market_lines: Vec<String> =
            ctx.markets.iter().take(2).map(format_market_line).collect();
        sections.push(market_lines.join("\n"));
    }
    sections.push(format!("\n**What it may mean:**\n{implication}"));

    let outlet_lines: Vec<String> = ctx
        .items
        .iter()
        .take(4)
        .map(|i| {
            format!(
                "- **{}** (`{}`): {}",
                i.source_name,
                i.owner_group,
                truncate_ellipsis(&i.title, 85)
            )
        })
        .collect();

    let extra_outlets = ctx.items.len().saturating_sub(4);
    let mut outlets_block = format!(
        "\n**Outlets ({}):**\n{}",
        ctx.items.len(),
        outlet_lines.join("\n")
    );
    if extra_outlets > 0 {
        outlets_block.push_str(&format!("\n- *+{extra_outlets} more*"));
    }
    sections.push(outlets_block);

    if !ctx.silent_wire_domains.is_empty() {
        let preview: Vec<&str> = ctx
            .silent_wire_domains
            .iter()
            .take(3)
            .map(String::as_str)
            .collect();
        let remaining = ctx.silent_wire_domains.len().saturating_sub(3);
        let suffix = if remaining > 0 {
            format!(" (+{remaining} more)")
        } else {
            String::new()
        };
        sections.push(format!("\n**Silent:** {}{}", preview.join(", "), suffix));
    }

    sections.join("\n")
}

fn deterministic_repercussion_hint(ctx: &SyncClusterContext) -> String {
    let mut combined = ctx.trigger_phrase.to_lowercase();
    for item in &ctx.items {
        combined.push(' ');
        combined.push_str(&item.title.to_lowercase());
    }

    let domain_cue = if contains_any(
        &combined,
        &[
            "rate",
            "inflation",
            "tariff",
            "recession",
            "central bank",
            "treasury",
            "fiscal",
            "market",
            "tax",
        ],
    ) {
        "Possible economic/policy pre-positioning or coordinated market-moving briefing."
    } else if contains_any(
        &combined,
        &[
            "sanction", "missile", "nato", "military", "defence", "defense", "border", "troops",
            "security",
        ],
    ) {
        "Possible diplomatic/security messaging alignment ahead of geopolitical or defense action."
    } else if contains_any(
        &combined,
        &[
            "regulation",
            "ban",
            "legislation",
            "bill",
            "parliament",
            "congress",
            "antitrust",
            "inquiry",
            "probe",
        ],
    ) {
        "Possible coordinated policy/regulatory push attempting to shape public consensus."
    } else if contains_any(
        &combined,
        &[
            "breach",
            "outage",
            "recall",
            "lawsuit",
            "earnings",
            "layoffs",
            "merger",
            "acquisition",
        ],
    ) {
        "Possible corporate PR disclosure, embargoed investigation, or crisis-management rollout."
    } else {
        "Watch for follow-on official announcements, policy shifts, or counter-narratives from silent outlets."
    };

    let pattern_cue = match ctx.classification {
        SyncClassification::NetworkPush => {
            "Single ownership bloc amplifying identical phrasing across sibling titles."
        }
        SyncClassification::EmbargoOrPrDrop => {
            "Simultaneous clock-aligned publication suggests an embargoed press release, study, or government briefing."
        }
        SyncClassification::CoordinatedFraming => {
            "Unrelated outlets converged on identical phrasing without wire credit or an organic breaking trigger."
        }
        SyncClassification::WireSyndication => {
            "Attributed wire copy syndicated across subscribing outlets."
        }
        SyncClassification::OrganicBreaking => {
            "Convergent phrasing coincides with an active physical or Wikipedia-tracked breaking event."
        }
    };

    format!("{pattern_cue} {domain_cue}")
}

fn contains_any(haystack: &str, needles: &[&str]) -> bool {
    needles.iter().any(|n| haystack.contains(n))
}

fn contains_wire_attribution(title: &str, excerpt: &str) -> bool {
    let combined = format!("{} {}", title.to_lowercase(), excerpt.to_lowercase());
    const WIRE_MARKERS: &[&str] = &[
        "reuters",
        "associated press",
        "(ap)",
        " — ap",
        " - ap ",
        "afp",
        "agence france-presse",
        "aap",
        "pa media",
        "press association",
    ];
    WIRE_MARKERS.iter().any(|m| combined.contains(m))
}

fn story_coherence_score(mentions: &[SyncMention]) -> f64 {
    let token_sets: Vec<Vec<String>> = mentions
        .iter()
        .map(|m| {
            let combined = format!("{} {}", m.title, m.excerpt);
            meaningful_title_tokens(&combined)
        })
        .collect();
    average_pairwise_jaccard(&token_sets)
}

fn average_pairwise_jaccard(token_sets: &[Vec<String>]) -> f64 {
    if token_sets.len() < 2 {
        return 0.0;
    }
    let mut sum = 0.0;
    let mut pairs = 0_usize;
    for i in 0..token_sets.len() {
        for j in (i + 1)..token_sets.len() {
            sum += jaccard_similarity(&token_sets[i], &token_sets[j]);
            pairs += 1;
        }
    }
    if pairs == 0 {
        0.0
    } else {
        sum / (pairs as f64)
    }
}

/// Extracts non-boilerplate 3-gram and 4-gram framing phrases from headline + lead sentence.
pub fn extract_framing_ngrams(title: &str, body: &str) -> Vec<String> {
    const STOP: &[&str] = &[
        "the",
        "and",
        "for",
        "with",
        "from",
        "into",
        "over",
        "after",
        "near",
        "that",
        "this",
        "have",
        "been",
        "were",
        "will",
        "would",
        "could",
        "should",
        "says",
        "said",
        "about",
        "under",
        "more",
        "than",
        "their",
        "there",
        "which",
        "while",
        "where",
        "when",
        "what",
        "your",
        "they",
        "them",
        "some",
        "such",
        "also",
        "just",
        "only",
        "very",
        "most",
        "many",
        "been",
        "being",
        "does",
        "doing",
        "done",
        "each",
        "both",
        "through",
        "between",
        "before",
        "during",
        "against",
        "without",
        "within",
        "around",
        "first",
        "second",
        "third",
        "last",
        "year",
        "years",
        "month",
        "months",
        "week",
        "weeks",
        "today",
        "yesterday",
        "tomorrow",
    ];
    const BOILERPLATE: &[&str] = &[
        "according to",
        "in a statement",
        "told reporters",
        "at a press conference",
        "for the first time",
        "read more",
        "sign up for",
        "click here to",
        "spokesperson said",
        "prime minister",
        "vice president",
        "president donald trump",
        "donald trump",
        "charged with murder",
        "secretary of state",
        "attorney general",
        "supreme court",
        "justice department",
        "house of representatives",
        "security council",
        "foreign minister",
        "defence minister",
        "defense minister",
        "united states",
        "united nations",
        "european union",
        "white house",
        "middle east",
        "new york",
        "south korea",
        "north korea",
        "new zealand",
        "united kingdom",
        "world health organization",
    ];

    let stop_set: HashSet<&str> = STOP.iter().copied().collect();

    // Use headline plus first lead sentence (up to 220 chars)
    let lead_sentence = body
        .split(['.', '!', '?'])
        .next()
        .unwrap_or_default()
        .chars()
        .take(220)
        .collect::<String>();

    let mut out = Vec::new();
    let mut seen = HashSet::new();

    for segment in [title, lead_sentence.as_str()] {
        let tokens = normalize_title_tokens(segment);
        if tokens.len() < 3 {
            continue;
        }
        for n in [3_usize, 4_usize] {
            if tokens.len() < n {
                continue;
            }
            for win in tokens.windows(n) {
                // Start and end on non-stopword tokens so phrases are self-contained
                if win[0].len() < 3
                    || win[n - 1].len() < 3
                    || stop_set.contains(win[0].as_str())
                    || stop_set.contains(win[n - 1].as_str())
                {
                    continue;
                }
                let content_words = win
                    .iter()
                    .filter(|w| w.len() >= 4 && !stop_set.contains(w.as_str()))
                    .count();
                if content_words < 2 {
                    continue;
                }

                let phrase = win.join(" ");
                if BOILERPLATE.iter().any(|bp| phrase.contains(bp)) {
                    continue;
                }
                if seen.insert(phrase.clone()) {
                    out.push(phrase);
                }
            }
        }
    }

    out
}

fn prune_mentions(list: &mut VecDeque<WireMention>, cutoff: i64) {
    while let Some(front) = list.front() {
        if front.ts < cutoff {
            list.pop_front();
        } else {
            break;
        }
    }
}

fn meaningful_title_tokens(title: &str) -> Vec<String> {
    const STOP: &[&str] = &[
        "the", "and", "for", "with", "from", "into", "over", "after", "near", "that", "this",
        "have", "been", "were", "will", "says", "said", "about", "under", "list", "death",
        "deaths", "portal", "current", "events", "breaking", "live", "update", "news",
    ];
    let stop_set: HashSet<&str> = STOP.iter().copied().collect();
    normalize_title_tokens(title)
        .into_iter()
        .filter(|t| t.len() >= 4 && !stop_set.contains(t.as_str()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingest::wikimedia::WikiFilter;
    use chrono::TimeZone;

    fn make_wire_event(domain: &str, name: &str, title: &str, url: &str) -> NormalizedEvent {
        let entities = extract_entities(title);
        NormalizedEvent {
            dedup_key: sha256_hex(url),
            source_kind: SourceKind::Rss,
            source_name: name.into(),
            source_domain: domain.into(),
            owner_group: Some(domain.into()),
            country: None,
            is_world_wire: true,
            title: title.into(),
            body: String::new(),
            url: url.into(),
            published_at: Utc::now(),
            ingested_at: Utc::now(),
            simhash: 0,
            entities,
            is_near_duplicate: false,
            hard_event: None,
        }
    }

    fn make_sync_event(
        domain: &str,
        name: &str,
        owner: &str,
        country: &str,
        title: &str,
        body: &str,
        published_at: DateTime<Utc>,
    ) -> NormalizedEvent {
        let url = format!("https://{domain}/story/{}", sha256_hex(title));
        NormalizedEvent {
            dedup_key: sha256_hex(&url),
            source_kind: SourceKind::Rss,
            source_name: name.into(),
            source_domain: domain.into(),
            owner_group: Some(owner.into()),
            country: Some(country.into()),
            is_world_wire: true,
            title: title.into(),
            body: body.into(),
            url,
            published_at,
            ingested_at: published_at,
            simhash: 0,
            entities: extract_entities(title),
            is_near_duplicate: false,
            hard_event: None,
        }
    }

    #[test]
    fn two_domains_do_not_trigger_but_three_distinct_domains_trigger_once() {
        let mut engine = WorldEventEngine::new(
            &WorldEventsConfig::default(),
            &WikimediaConfig::default(),
            &NarrativeSyncConfig::default(),
            vec![],
        );
        let base_ts = 1_750_000_000;

        let e1 = make_wire_event(
            "bbc.co.uk",
            "BBC World",
            "Large volcanic eruption reported at Mount Etna",
            "https://bbc.co.uk/news/etna-1",
        );
        let e2 = make_wire_event(
            "aljazeera.com",
            "Al Jazeera",
            "Authorities evacuate villages near Mount Etna after eruption",
            "https://aljazeera.com/news/etna-2",
        );
        let e2_same_domain = make_wire_event(
            "bbc.co.uk",
            "BBC World",
            "Flight disruptions reported around Mount Etna",
            "https://bbc.co.uk/news/etna-3",
        );

        assert!(engine.process_wire_event(&e1, base_ts).is_none());
        assert!(engine.process_wire_event(&e2, base_ts + 60).is_none());
        assert!(
            engine
                .process_wire_event(&e2_same_domain, base_ts + 120)
                .is_none()
        );

        let e3 = make_wire_event(
            "abc.net.au",
            "ABC News",
            "Mount Etna ash plume forces Catania airport closure",
            "https://abc.net.au/news/etna-4",
        );
        let alert = engine
            .process_wire_event(&e3, base_ts + 180)
            .expect("3 distinct domains should trigger Urgent alert");
        assert_eq!(alert.tier, AlertTier::Urgent);
        assert!(alert.bypass_quiet_hours);
        assert_eq!(alert.related_urls.len(), 3);

        let e4 = make_wire_event(
            "reuters.com",
            "Reuters",
            "Italian civil protection monitors Mount Etna activity",
            "https://reuters.com/world/etna-5",
        );
        assert!(engine.process_wire_event(&e4, base_ts + 240).is_none());
    }

    #[test]
    fn wiki_burst_ignores_bots_and_duplicate_users_and_triggers_at_14_editors() {
        let wiki_cfg = WikimediaConfig::default();
        let filter = WikiFilter::from_config(&wiki_cfg).unwrap();
        let mut engine = WorldEventEngine::new(
            &WorldEventsConfig::default(),
            &wiki_cfg,
            &NarrativeSyncConfig::default(),
            vec![],
        );
        let base_ts = 1_750_000_000;

        for i in 0..20 {
            let payload = format!(
                r#"{{"wiki":"enwiki","type":"edit","bot":true,"namespace":0,"title":"Reykjavik","user":"Bot{i}","timestamp":{base_ts}}}"#
            );
            assert!(filter.parse_and_filter(&payload).is_none());
        }

        for i in 0..20 {
            let edit = WikiEditEvent {
                title: "Reykjavik".into(),
                user: "RepeatEditor".into(),
                timestamp: Utc::now(),
                comment: format!("edit {i}"),
                revision_url: "https://en.wikipedia.org/wiki/Reykjavik".into(),
            };
            assert!(engine.process_wiki_edit(&edit, base_ts + i).is_none());
        }

        for i in 1..13 {
            let edit = WikiEditEvent {
                title: "Reykjavik".into(),
                user: format!("Human{i}"),
                timestamp: Utc::now(),
                comment: "updating details".into(),
                revision_url: "https://en.wikipedia.org/wiki/Reykjavik".into(),
            };
            assert!(engine.process_wiki_edit(&edit, base_ts + 30 + i).is_none());
        }

        let edit14 = WikiEditEvent {
            title: "Reykjavik".into(),
            user: "Human13".into(),
            timestamp: Utc::now(),
            comment: "major event reported".into(),
            revision_url: "https://en.wikipedia.org/wiki/Reykjavik".into(),
        };
        let alert = engine
            .process_wiki_edit(&edit14, base_ts + 60)
            .expect("14 distinct editors should trigger standalone burst alert");
        assert_eq!(alert.tier, AlertTier::High);
        assert_eq!(alert.source_kind, SourceKind::WikimediaBurst);
        assert!(alert.url.contains("en.wikipedia.org/wiki/Reykjavik"));

        let edit15 = WikiEditEvent {
            title: "Reykjavik".into(),
            user: "Human14".into(),
            timestamp: Utc::now(),
            comment: "more details".into(),
            revision_url: "https://en.wikipedia.org/wiki/Reykjavik".into(),
        };
        assert!(engine.process_wiki_edit(&edit15, base_ts + 70).is_none());
    }

    #[test]
    fn wiki_corroborated_burst_triggers_urgent_at_6_editors_with_wire_match() {
        let mut engine = WorldEventEngine::new(
            &WorldEventsConfig::default(),
            &WikimediaConfig::default(),
            &NarrativeSyncConfig::default(),
            vec![],
        );
        let base_ts = 1_750_000_000;

        let wire = make_wire_event(
            "bbc.co.uk",
            "BBC World",
            "Sakurajima volcano erupts in southern Japan",
            "https://bbc.co.uk/news/sakurajima",
        );
        assert!(engine.process_wire_event(&wire, base_ts).is_none());

        for i in 0..5 {
            let edit = WikiEditEvent {
                title: "Sakurajima".into(),
                user: format!("Editor{i}"),
                timestamp: Utc::now(),
                comment: "adding eruption section".into(),
                revision_url: "https://en.wikipedia.org/wiki/Sakurajima".into(),
            };
            assert!(engine.process_wiki_edit(&edit, base_ts + 10 + i).is_none());
        }

        let edit6 = WikiEditEvent {
            title: "Sakurajima".into(),
            user: "Editor5".into(),
            timestamp: Utc::now(),
            comment: "confirmed eruption".into(),
            revision_url: "https://en.wikipedia.org/wiki/Sakurajima".into(),
        };
        let alert = engine
            .process_wiki_edit(&edit6, base_ts + 20)
            .expect("6 editors + wire match should trigger Urgent alert");
        assert_eq!(alert.tier, AlertTier::Urgent);
        assert!(
            alert
                .related_urls
                .contains(&"https://bbc.co.uk/news/sakurajima".to_string())
        );
    }

    #[test]
    fn narrative_sync_suppresses_single_owner_by_default_and_detects_when_enabled() {
        let t0 = Utc.with_ymd_and_hms(2026, 12, 18, 9, 15, 0).unwrap();

        let e1 = make_sync_event(
            "heraldsun.com.au",
            "Herald Sun",
            "news_corp",
            "AU",
            "New energy tax poses unprecedented threat to households",
            "Analysts warn of soaring power bills.",
            t0,
        );
        let e2 = make_sync_event(
            "dailytelegraph.com.au",
            "Daily Telegraph",
            "news_corp",
            "AU",
            "Critics say plan poses unprecedented threat to households",
            "Industry groups join the warning.",
            t0 + chrono::Duration::seconds(45),
        );
        let e3 = make_sync_event(
            "couriermail.com.au",
            "Courier Mail",
            "news_corp",
            "AU",
            "Why this policy poses unprecedented threat to households",
            "Families face higher costs this winter.",
            t0 + chrono::Duration::seconds(90),
        );

        // Default config suppresses single-owner CMS cross-posting (alert_on_network_push = false)
        let mut default_engine = WorldEventEngine::new(
            &WorldEventsConfig::default(),
            &WikimediaConfig::default(),
            &NarrativeSyncConfig::default(),
            vec!["bbc.co.uk".into(), "theguardian.com".into()],
        );
        assert!(
            default_engine
                .process_narrative_sync(&e1, t0.timestamp())
                .is_none()
        );
        assert!(
            default_engine
                .process_narrative_sync(&e2, t0.timestamp() + 45)
                .is_none()
        );
        assert!(
            default_engine
                .process_narrative_sync(&e3, t0.timestamp() + 90)
                .is_none()
        );

        // When explicitly opted in, NetworkPush fires cleanly
        let mut opt_in_engine = WorldEventEngine::new(
            &WorldEventsConfig::default(),
            &WikimediaConfig::default(),
            &NarrativeSyncConfig {
                alert_on_network_push: true,
                ..NarrativeSyncConfig::default()
            },
            vec!["bbc.co.uk".into(), "theguardian.com".into()],
        );
        assert!(
            opt_in_engine
                .process_narrative_sync(&e1, t0.timestamp())
                .is_none()
        );
        assert!(
            opt_in_engine
                .process_narrative_sync(&e2, t0.timestamp() + 45)
                .is_none()
        );
        let alert = opt_in_engine
            .process_narrative_sync(&e3, t0.timestamp() + 90)
            .expect("opt-in alert_on_network_push should trigger NetworkPush");

        let ctx = alert.sync_context.expect("sync_context must be attached");
        assert_eq!(ctx.classification, SyncClassification::NetworkPush);
        assert_eq!(ctx.owner_groups, vec!["news_corp"]);
        assert!(ctx.silent_wire_domains.contains(&"bbc.co.uk".to_string()));
        assert!(alert.summary.contains("**What it may mean:**"));
        assert!(alert.summary.contains("**Outlets (3):**"));
    }

    #[test]
    fn narrative_sync_requires_three_distinct_owners_and_story_coherence() {
        let mut engine = WorldEventEngine::new(
            &WorldEventsConfig::default(),
            &WikimediaConfig::default(),
            &NarrativeSyncConfig::default(),
            vec![],
        );
        let t0 = Utc.with_ymd_and_hms(2026, 12, 18, 10, 0, 0).unwrap();

        // 3 domains, but only 2 owner groups (two Nine siblings + Fox) -> must NOT trigger
        let a1 = make_sync_event(
            "foxnews.com",
            "Fox News",
            "fox_corp",
            "US",
            "Sweeping carbon tariff overhaul sparks heated summit clash",
            "Trade delegates argue over border levies.",
            t0,
        );
        let a2 = make_sync_event(
            "theage.com.au",
            "The Age",
            "nine_entertainment",
            "AU",
            "Sweeping carbon tariff overhaul sparks heated summit clash",
            "Trade delegates argue over border levies.",
            t0 + chrono::Duration::seconds(30),
        );
        let a3 = make_sync_event(
            "watoday.com.au",
            "WA Today",
            "nine_entertainment",
            "AU",
            "Sweeping carbon tariff overhaul sparks heated summit clash",
            "Trade delegates argue over border levies.",
            t0 + chrono::Duration::seconds(30),
        );
        assert!(engine.process_narrative_sync(&a1, t0.timestamp()).is_none());
        assert!(
            engine
                .process_narrative_sync(&a2, t0.timestamp() + 30)
                .is_none()
        );
        assert!(
            engine
                .process_narrative_sync(&a3, t0.timestamp() + 30)
                .is_none()
        );

        // 3 unrelated stories colliding on one phrase with low story overlap -> must NOT trigger
        let u1 = make_sync_event(
            "bbc.co.uk",
            "BBC",
            "bbc_public",
            "UK",
            "Hospital workers face critical funding gap in London",
            "Nurses union calls for emergency winter staffing.",
            t0 + chrono::Duration::seconds(60),
        );
        let u2 = make_sync_event(
            "cbc.ca",
            "CBC",
            "cbc_public",
            "CA",
            "Arctic wildlife sanctuaries face critical funding gap this spring",
            "Biologists warn caribou migration monitors may shut.",
            t0 + chrono::Duration::seconds(70),
        );
        let u3 = make_sync_event(
            "rnz.co.nz",
            "RNZ",
            "rnz_public",
            "NZ",
            "Rural ferry operators face critical funding gap across Cook Strait",
            "Freight companies prepare alternative shipping timetables.",
            t0 + chrono::Duration::seconds(80),
        );
        assert!(
            engine
                .process_narrative_sync(&u1, t0.timestamp() + 60)
                .is_none()
        );
        assert!(
            engine
                .process_narrative_sync(&u2, t0.timestamp() + 70)
                .is_none()
        );
        assert!(
            engine
                .process_narrative_sync(&u3, t0.timestamp() + 80)
                .is_none()
        );
    }

    #[test]
    fn narrative_sync_detects_clock_aligned_embargo_drop_across_distinct_owners() {
        let mut engine = WorldEventEngine::new(
            &WorldEventsConfig::default(),
            &WikimediaConfig::default(),
            &NarrativeSyncConfig::default(),
            vec![],
        );
        // Published right at 09:00:05, 09:00:30, 09:01:00 UTC -> classic embargo lift
        let t0 = Utc.with_ymd_and_hms(2026, 12, 18, 9, 0, 5).unwrap();

        let e1 = make_sync_event(
            "bbc.co.uk",
            "BBC",
            "bbc_public",
            "UK",
            "Central bank unveils sweeping digital currency framework",
            "Officials outline strict liquidity safeguards.",
            t0,
        );
        let e2 = make_sync_event(
            "theguardian.com",
            "Guardian",
            "scott_trust",
            "UK",
            "Regulators publish sweeping digital currency framework",
            "New rules target stablecoin issuers.",
            t0 + chrono::Duration::seconds(25),
        );
        let e3 = make_sync_event(
            "abc.net.au",
            "ABC",
            "abc_public",
            "AU",
            "Treasury backs sweeping digital currency framework for banks",
            "Consultation opens for six weeks.",
            t0 + chrono::Duration::seconds(55),
        );

        assert!(engine.process_narrative_sync(&e1, t0.timestamp()).is_none());
        assert!(
            engine
                .process_narrative_sync(&e2, t0.timestamp() + 25)
                .is_none()
        );
        let alert = engine
            .process_narrative_sync(&e3, t0.timestamp() + 55)
            .expect("tight 09:00 burst across distinct owners should trigger EmbargoOrPrDrop");

        let ctx = alert.sync_context.unwrap();
        assert_eq!(ctx.classification, SyncClassification::EmbargoOrPrDrop);
        assert!(ctx.boundary_aligned);
        assert_eq!(ctx.spread_secs, 55);
    }

    #[test]
    fn narrative_sync_suppresses_attributed_wire_syndication_by_default() {
        let mut engine = WorldEventEngine::new(
            &WorldEventsConfig::default(),
            &WikimediaConfig::default(),
            &NarrativeSyncConfig::default(),
            vec![],
        );
        let t0 = Utc.with_ymd_and_hms(2026, 12, 18, 10, 12, 0).unwrap();

        let e1 = make_sync_event(
            "outlet1.com",
            "Outlet 1",
            "owner1",
            "US",
            "Shipping lanes face prolonged disruption in Red Sea",
            "(Reuters) - Container vessels reroute around Cape of Good Hope.",
            t0,
        );
        let e2 = make_sync_event(
            "outlet2.com",
            "Outlet 2",
            "owner2",
            "UK",
            "Global shipping lanes face prolonged disruption in Red Sea",
            "Reuters reports freight insurance premiums jumped 40%.",
            t0 + chrono::Duration::seconds(60),
        );
        let e3 = make_sync_event(
            "outlet3.com",
            "Outlet 3",
            "owner3",
            "AU",
            "Major shipping lanes face prolonged disruption in Red Sea",
            "By Reuters: Tankers delay transit.",
            t0 + chrono::Duration::seconds(120),
        );

        assert!(engine.process_narrative_sync(&e1, t0.timestamp()).is_none());
        assert!(
            engine
                .process_narrative_sync(&e2, t0.timestamp() + 60)
                .is_none()
        );
        // Wire syndication is suppressed when alert_on_wire_syndication = false (default)
        assert!(
            engine
                .process_narrative_sync(&e3, t0.timestamp() + 120)
                .is_none()
        );
    }

    #[test]
    fn narrative_sync_ignores_stale_backfill_articles() {
        let mut engine = WorldEventEngine::new(
            &WorldEventsConfig::default(),
            &WikimediaConfig::default(),
            &NarrativeSyncConfig::default(),
            vec![],
        );
        let now = Utc.with_ymd_and_hms(2026, 12, 18, 12, 0, 0).unwrap();

        // One article from 3 days ago, two from today — all ingested at `now`
        let stale = make_sync_event(
            "latimes.com",
            "LA Times",
            "nant_capital",
            "US",
            "Regulators probe sweeping digital currency framework",
            "Old backfill article.",
            now - chrono::Duration::days(3),
        );
        let fresh1 = make_sync_event(
            "bbc.co.uk",
            "BBC",
            "bbc_public",
            "UK",
            "Central bank unveils sweeping digital currency framework",
            "Fresh article 1.",
            now - chrono::Duration::seconds(60),
        );
        let fresh2 = make_sync_event(
            "theguardian.com",
            "Guardian",
            "scott_trust",
            "UK",
            "Ministers back sweeping digital currency framework",
            "Fresh article 2.",
            now - chrono::Duration::seconds(30),
        );

        assert!(
            engine
                .process_narrative_sync(&stale, now.timestamp())
                .is_none()
        );
        assert!(
            engine
                .process_narrative_sync(&fresh1, now.timestamp())
                .is_none()
        );
        // Only 2 fresh domains -> must NOT trigger using the stale 3-day-old article
        assert!(
            engine
                .process_narrative_sync(&fresh2, now.timestamp())
                .is_none()
        );
    }

    #[test]
    fn narrative_sync_attaches_matched_polymarket_quote_to_alert() {
        let market_cfg = crate::config::PolymarketConfig {
            max_markets_per_alert: 1,
            min_match_tokens: 2,
            ..crate::config::PolymarketConfig::default()
        };
        let index = Arc::new(MarketIndex::new(&market_cfg));
        index.replace(vec![crate::models::MarketQuote {
            market_id: "m1".into(),
            question: "Will central banks launch a digital currency framework by 2027?".into(),
            slug: "will-central-banks-launch-a-digital-currency-framework".into(),
            event_slug: Some("digital-currency-framework".into()),
            url: "https://polymarket.com/event/digital-currency-framework".into(),
            outcome: "Yes".into(),
            probability: 0.42,
            one_hour_change: Some(0.08),
            one_day_change: None,
            one_week_change: None,
            volume_24h_usd: 750_000.0,
            liquidity_usd: 100_000.0,
            spread: Some(0.01),
            end_date: None,
            updated_at: None,
            match_text: String::new(),
        }]);
        let mut engine = WorldEventEngine::new(
            &WorldEventsConfig::default(),
            &WikimediaConfig::default(),
            &NarrativeSyncConfig::default(),
            vec![],
        )
        .with_market_index(index);

        let t0 = Utc.with_ymd_and_hms(2026, 12, 18, 9, 0, 5).unwrap();
        let e1 = make_sync_event(
            "bbc.co.uk",
            "BBC",
            "bbc_public",
            "UK",
            "Central bank unveils sweeping digital currency framework",
            "Officials outline strict liquidity safeguards.",
            t0,
        );
        let e2 = make_sync_event(
            "theguardian.com",
            "Guardian",
            "scott_trust",
            "UK",
            "Regulators publish sweeping digital currency framework",
            "New rules target stablecoin issuers.",
            t0 + chrono::Duration::seconds(25),
        );
        let e3 = make_sync_event(
            "abc.net.au",
            "ABC",
            "abc_public",
            "AU",
            "Treasury backs sweeping digital currency framework for banks",
            "Consultation opens for six weeks.",
            t0 + chrono::Duration::seconds(55),
        );

        assert!(engine.process_narrative_sync(&e1, t0.timestamp()).is_none());
        assert!(
            engine
                .process_narrative_sync(&e2, t0.timestamp() + 25)
                .is_none()
        );
        let alert = engine
            .process_narrative_sync(&e3, t0.timestamp() + 55)
            .expect("cluster should alert");

        assert!(alert.summary.contains("**Market:**"));
        assert!(alert.summary.contains("42% (+8 pts/1h)"));
        assert!(alert.summary.contains("**What it may mean:**"));
        let ctx = alert.sync_context.expect("sync context present");
        assert_eq!(ctx.markets.len(), 1);
        assert_eq!(
            ctx.markets[0].url,
            "https://polymarket.com/event/digital-currency-framework"
        );
    }
}
