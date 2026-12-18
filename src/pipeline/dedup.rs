use crate::health::HealthRegistry;
use crate::models::{NormalizedEvent, RawEvent};
use crate::store::Store;
use anyhow::Result;
use chrono::Utc;
use sha2::{Digest, Sha256};
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use unicode_normalization::UnicodeNormalization;
use url::Url;

const NEAR_DEDUP_WINDOW_SECS: i64 = 24 * 3600;
const SIMHASH_HAMMING_THRESHOLD: u32 = 4;
const JACCARD_THRESHOLD: f64 = 0.72;
const SHORT_TITLE_WORD_LIMIT: usize = 6;
const MAX_BODY_CHARS: usize = 1000;

const LEADING_PREFIXES: &[&str] = &[
    "breaking:",
    "breaking news:",
    "live:",
    "live updates:",
    "update:",
    "updated:",
    "exclusive:",
    "developing:",
    "watch:",
    "alert:",
    "urgent:",
];

/// Normalizes a URL by lowercasing host, stripping tracking query params,
/// removing fragment, and stripping trailing slash.
pub fn canonicalize_url(raw: &str) -> String {
    let trimmed = raw.trim();
    let Ok(mut parsed) = Url::parse(trimmed) else {
        return trimmed.to_string();
    };

    parsed.set_fragment(None);

    // Collect non-tracking query parameters and sort deterministically.
    let kept_pairs: Vec<(String, String)> = parsed
        .query_pairs()
        .filter(|(k, _)| !is_tracking_param(k))
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();

    if kept_pairs.is_empty() {
        parsed.set_query(None);
    } else {
        let mut sorted = kept_pairs;
        sorted.sort();
        let mut serializer = url::form_urlencoded::Serializer::new(String::new());
        for (k, v) in sorted {
            serializer.append_pair(&k, &v);
        }
        let encoded = serializer.finish();
        parsed.set_query(Some(&encoded));
    }

    let path = parsed.path().to_string();
    if path.len() > 1 && path.ends_with('/') {
        let trimmed_path = path.trim_end_matches('/');
        parsed.set_path(if trimmed_path.is_empty() {
            "/"
        } else {
            trimmed_path
        });
    }

    let mut out = parsed.to_string();
    if parsed.path() == "/" && parsed.query().is_none() && out.ends_with('/') {
        out.pop();
    }
    out
}

fn is_tracking_param(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    lower.starts_with("utm_")
        || lower.starts_with("mc_")
        || lower.starts_with("ns_")
        || matches!(
            lower.as_str(),
            "fbclid"
                | "gclid"
                | "ref"
                | "ref_src"
                | "ref_url"
                | "igshid"
                | "si"
                | "traffic_source"
                | "ito"
        )
}

pub fn sha256_hex(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    hex::encode(hasher.finalize())
}

pub fn compute_dedup_key(raw: &RawEvent) -> String {
    if let Some(canonical_id) = &raw.canonical_id {
        return sha256_hex(canonical_id.trim());
    }
    let canonical = canonicalize_url(&raw.url);
    sha256_hex(&canonical)
}

/// Strips HTML tags, decodes common entities, collapses whitespace, and caps length.
pub fn strip_html_and_truncate(input: &str, max_chars: usize) -> String {
    let mut no_tags = String::with_capacity(input.len());
    let mut in_tag = false;
    for ch in input.chars() {
        match ch {
            '<' => {
                in_tag = true;
                no_tags.push(' ');
            }
            '>' => {
                in_tag = false;
            }
            _ if !in_tag => no_tags.push(ch),
            _ => {}
        }
    }

    let decoded = no_tags
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&apos;", "'")
        .replace("&nbsp;", " ");

    let nfc: String = decoded.nfc().collect();
    let collapsed = nfc.split_whitespace().collect::<Vec<_>>().join(" ");
    collapsed.chars().take(max_chars).collect()
}

/// Normalizes a headline for near-duplicate comparison by stripping prefixes,
/// lowercasing, and removing punctuation.
pub fn normalize_title_tokens(title: &str) -> Vec<String> {
    let mut s: String = title.nfc().collect::<String>().trim().to_lowercase();
    loop {
        let mut stripped = false;
        for prefix in LEADING_PREFIXES {
            if let Some(rest) = s.strip_prefix(prefix) {
                s = rest.trim_start().to_string();
                stripped = true;
            }
        }
        if !stripped {
            break;
        }
    }

    let cleaned: String = s
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { ' ' })
        .collect();

    cleaned
        .split_whitespace()
        .filter(|tok| !tok.is_empty())
        .map(String::from)
        .collect()
}

/// Computes a 64-bit SimHash over word 2-grams (falling back to 1-grams if < 2 tokens).
pub fn compute_simhash(tokens: &[String]) -> u64 {
    if tokens.is_empty() {
        return 0;
    }

    let mut features: Vec<String> = Vec::new();
    if tokens.len() >= 2 {
        for win in tokens.windows(2) {
            features.push(format!("{} {}", win[0], win[1]));
        }
    } else {
        features.push(tokens[0].clone());
    }

    let mut weights = [0_i32; 64];
    for feat in &features {
        let mut hasher = Sha256::new();
        hasher.update(feat.as_bytes());
        let digest = hasher.finalize();
        let mut bytes = [0u8; 8];
        bytes.copy_from_slice(&digest[..8]);
        let h = u64::from_le_bytes(bytes);

        for (bit, weight) in weights.iter_mut().enumerate() {
            if (h >> bit) & 1 == 1 {
                *weight += 1;
            } else {
                *weight -= 1;
            }
        }
    }

    let mut fingerprint = 0_u64;
    for (bit, &w) in weights.iter().enumerate() {
        if w > 0 {
            fingerprint |= 1_u64 << bit;
        }
    }
    fingerprint
}

pub fn hamming_distance(a: u64, b: u64) -> u32 {
    (a ^ b).count_ones()
}

pub fn jaccard_similarity(a: &[String], b: &[String]) -> f64 {
    if a.is_empty() && b.is_empty() {
        return 1.0;
    }
    if a.is_empty() || b.is_empty() {
        return 0.0;
    }
    let set_a: HashSet<&str> = a.iter().map(String::as_str).collect();
    let set_b: HashSet<&str> = b.iter().map(String::as_str).collect();
    let intersection = set_a.intersection(&set_b).count() as f64;
    let union = set_a.union(&set_b).count() as f64;
    if union == 0.0 {
        0.0
    } else {
        intersection / union
    }
}

#[derive(Debug, Clone)]
struct RecentEntry {
    first_seen_at: i64,
    simhash: u64,
    tokens: Vec<String>,
}

/// Rolling 24-hour in-memory near-duplicate detector.
#[derive(Debug, Default)]
pub struct NearDedupCache {
    entries: VecDeque<RecentEntry>,
    window_secs: i64,
}

impl NearDedupCache {
    pub fn new(window_secs: i64) -> Self {
        Self {
            entries: VecDeque::new(),
            window_secs,
        }
    }

    pub fn rehydrate(&mut self, rows: Vec<crate::models::SeenEventRow>, now_epoch: i64) {
        self.prune(now_epoch);
        for row in rows {
            if now_epoch - row.first_seen_at <= self.window_secs {
                let tokens = normalize_title_tokens(&row.title);
                self.entries.push_back(RecentEntry {
                    first_seen_at: row.first_seen_at,
                    simhash: row.simhash,
                    tokens,
                });
            }
        }
    }

    pub fn prune(&mut self, now_epoch: i64) {
        let cutoff = now_epoch - self.window_secs;
        while let Some(front) = self.entries.front() {
            if front.first_seen_at < cutoff {
                self.entries.pop_front();
            } else {
                break;
            }
        }
    }

    /// Checks whether `title` is a near-duplicate of any headline seen within the rolling window,
    /// then records it in the ring buffer.
    pub fn check_and_insert(&mut self, title: &str, now_epoch: i64) -> (u64, bool) {
        self.prune(now_epoch);
        let tokens = normalize_title_tokens(title);
        let simhash = compute_simhash(&tokens);

        let is_near_dup = if tokens.is_empty() {
            false
        } else {
            self.entries.iter().any(|existing| {
                if tokens.len() < SHORT_TITLE_WORD_LIMIT
                    || existing.tokens.len() < SHORT_TITLE_WORD_LIMIT
                {
                    jaccard_similarity(&tokens, &existing.tokens) >= JACCARD_THRESHOLD
                } else {
                    hamming_distance(simhash, existing.simhash) <= SIMHASH_HAMMING_THRESHOLD
                        || jaccard_similarity(&tokens, &existing.tokens) >= JACCARD_THRESHOLD
                }
            })
        };

        self.entries.push_back(RecentEntry {
            first_seen_at: now_epoch,
            simhash,
            tokens,
        });

        (simhash, is_near_dup)
    }
}

/// Extracts domain from a URL (lowercase, stripping leading `www.`).
pub fn extract_domain(raw_url: &str) -> String {
    if let Ok(parsed) = Url::parse(raw_url) {
        if let Some(host) = parsed.host_str() {
            let lower = host.to_ascii_lowercase();
            return lower.strip_prefix("www.").unwrap_or(&lower).to_string();
        }
    }
    "unknown".to_string()
}

/// Extracts lightweight proper-noun / keyphrase entity tokens from a title.
/// Excludes sentence-initial stopwords and common news outlet names.
pub fn extract_entities(title: &str) -> Vec<String> {
    const STOPWORDS: &[&str] = &[
        "the",
        "a",
        "an",
        "in",
        "on",
        "at",
        "of",
        "to",
        "for",
        "with",
        "by",
        "from",
        "as",
        "is",
        "are",
        "was",
        "were",
        "be",
        "been",
        "being",
        "that",
        "this",
        "these",
        "those",
        "it",
        "its",
        "after",
        "before",
        "during",
        "over",
        "under",
        "into",
        "about",
        "against",
        "between",
        "breaking",
        "live",
        "update",
        "updates",
        "exclusive",
        "watch",
        "news",
        "report",
        "reports",
        "says",
        "say",
        "said",
        "will",
        "would",
        "could",
        "should",
        "may",
        "might",
        "has",
        "have",
        "had",
        "new",
        "more",
        "most",
        "how",
        "why",
        "what",
        "who",
        "when",
        "where",
        "world",
        "global",
        "today",
        "now",
        "here",
        "there",
        "amid",
        "following",
    ];
    const OUTLETS: &[&str] = &[
        "bbc",
        "reuters",
        "ap",
        "afp",
        "cnn",
        "abc",
        "al jazeera",
        "guardian",
        "nytimes",
        "bloomberg",
        "cnbc",
        "fox",
        "sky",
        "nbc",
        "cbs",
    ];

    let stop_set: HashSet<&str> = STOPWORDS.iter().copied().collect();
    let outlet_set: HashSet<&str> = OUTLETS.iter().copied().collect();

    // Strip leading BREAKING: etc.
    let mut cleaned_title = title.trim().to_string();
    loop {
        let lower = cleaned_title.to_lowercase();
        let mut matched = false;
        for prefix in LEADING_PREFIXES {
            if lower.starts_with(prefix) {
                cleaned_title = cleaned_title[prefix.len()..].trim_start().to_string();
                matched = true;
                break;
            }
        }
        if !matched {
            break;
        }
    }

    let words: Vec<&str> = cleaned_title.split_whitespace().collect();
    let mut entities: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut current_phrase: Vec<String> = Vec::new();

    let flush_phrase =
        |phrase: &mut Vec<String>, out: &mut Vec<String>, seen: &mut HashSet<String>| {
            if phrase.is_empty() {
                return;
            }
            let joined = phrase.join(" ");
            let lower = joined.to_lowercase();
            if lower.len() >= 2
                && !stop_set.contains(lower.as_str())
                && !outlet_set.contains(lower.as_str())
            {
                if seen.insert(lower.clone()) {
                    out.push(lower);
                }
                // Also emit individual tokens of multi-word entities if substantial (e.g. "Mount Fuji" -> "fuji")
                if phrase.len() > 1 {
                    for tok in phrase.iter() {
                        let tl = tok.to_lowercase();
                        if tl.len() >= 4
                            && !stop_set.contains(tl.as_str())
                            && !outlet_set.contains(tl.as_str())
                            && seen.insert(tl.clone())
                        {
                            out.push(tl);
                        }
                    }
                }
            }
            phrase.clear();
        };

    for (idx, raw_word) in words.iter().enumerate() {
        let trimmed =
            raw_word.trim_matches(|c: char| !c.is_alphanumeric() && c != '-' && c != '\'');
        // Handle possessives like "Tokyo's" -> "Tokyo"
        let token = trimmed
            .strip_suffix("'s")
            .or_else(|| trimmed.strip_suffix("’s"))
            .unwrap_or(trimmed);

        if token.is_empty() {
            flush_phrase(&mut current_phrase, &mut entities, &mut seen);
            continue;
        }

        let is_acronym = token.len() >= 2
            && token
                .chars()
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
            && token.chars().any(|c| c.is_ascii_uppercase());

        let starts_upper = token.chars().next().is_some_and(|c| c.is_uppercase());

        let lower = token.to_lowercase();
        let is_stop = stop_set.contains(lower.as_str());

        if is_acronym || (starts_upper && !is_stop && (idx > 0 || token.len() >= 3)) {
            current_phrase.push(token.to_string());
        } else {
            flush_phrase(&mut current_phrase, &mut entities, &mut seen);
        }

        // Break phrase on strong trailing punctuation
        if raw_word.ends_with(',')
            || raw_word.ends_with('.')
            || raw_word.ends_with(':')
            || raw_word.ends_with(';')
            || raw_word.ends_with('?')
            || raw_word.ends_with('!')
        {
            flush_phrase(&mut current_phrase, &mut entities, &mut seen);
        }
    }
    flush_phrase(&mut current_phrase, &mut entities, &mut seen);

    entities
}

pub struct DedupStage {
    store: Store,
    cache: NearDedupCache,
    health: Arc<HealthRegistry>,
}

impl DedupStage {
    pub async fn new(store: Store, health: Arc<HealthRegistry>) -> Result<Self> {
        let now = Utc::now().timestamp();
        let recent = store.load_recent_seen(now - NEAR_DEDUP_WINDOW_SECS).await?;
        let mut cache = NearDedupCache::new(NEAR_DEDUP_WINDOW_SECS);
        let count = recent.len();
        cache.rehydrate(recent, now);
        info!(rehydrated = count, "Stage 1 near-dedup cache initialized");
        Ok(Self {
            store,
            cache,
            health,
        })
    }

    /// Processes a single `RawEvent`. Returns `Ok(None)` if dropped as exact duplicate.
    pub async fn process(&mut self, raw: RawEvent) -> Result<Option<NormalizedEvent>> {
        self.health.inc_ingested();
        let dedup_key = compute_dedup_key(&raw);
        let canonical_url = canonicalize_url(&raw.url);
        let clean_title = strip_html_and_truncate(&raw.title, 300);
        let clean_body = strip_html_and_truncate(&raw.body, MAX_BODY_CHARS);
        let now = Utc::now().timestamp();

        // Exact check first (avoid inserting into near-dedup cache if exact dup)
        if self.store.has_seen(&dedup_key).await? {
            self.health.inc_deduped();
            debug!(dedup_key = %dedup_key, title = %clean_title, "dropped exact duplicate");
            return Ok(None);
        }

        let (simhash, is_near_duplicate) = self.cache.check_and_insert(&clean_title, now);
        let inserted = self
            .store
            .insert_seen(&dedup_key, simhash, &raw.source_domain, &clean_title, now)
            .await?;

        if !inserted {
            self.health.inc_deduped();
            return Ok(None);
        }

        if is_near_duplicate {
            self.health.inc_deduped();
            debug!(
                title = %clean_title,
                domain = %raw.source_domain,
                "flagged near-duplicate (will skip topic alert, retain for corroboration)"
            );
        }

        let entities = extract_entities(&clean_title);

        Ok(Some(NormalizedEvent {
            dedup_key,
            source_kind: raw.source_kind,
            source_name: raw.source_name,
            source_domain: raw.source_domain,
            owner_group: raw.owner_group,
            country: raw.country,
            is_world_wire: raw.is_world_wire,
            title: clean_title,
            body: clean_body,
            url: canonical_url,
            published_at: raw.published_at,
            ingested_at: raw.ingested_at,
            simhash,
            entities,
            is_near_duplicate,
            hard_event: raw.hard_event,
        }))
    }

    pub async fn run(
        mut self,
        mut rx: mpsc::Receiver<RawEvent>,
        tx: mpsc::Sender<NormalizedEvent>,
        cancel: CancellationToken,
    ) {
        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    info!("Stage 1 dedup task shutting down");
                    break;
                }
                maybe_raw = rx.recv() => {
                    let Some(raw) = maybe_raw else {
                        break;
                    };
                    match self.process(raw).await {
                        Ok(Some(norm)) => {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                res = tx.send(norm) => {
                                    if res.is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                        Ok(None) => {}
                        Err(err) => {
                            warn!(error = %err, "Stage 1 dedup failed to process event");
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::SourceKind;

    #[test]
    fn canonicalize_url_strips_tracking_params_fragment_and_slash() {
        let u1 = "https://BBC.CO.UK/news/world-123/?utm_source=twitter&utm_medium=social&id=42&fbclid=xyz#section";
        let u2 = "https://bbc.co.uk/news/world-123?id=42&gclid=999&ref=home&mc_cid=abc";
        assert_eq!(
            canonicalize_url(u1),
            "https://bbc.co.uk/news/world-123?id=42"
        );
        assert_eq!(canonicalize_url(u1), canonicalize_url(u2));
        assert_eq!(
            sha256_hex(&canonicalize_url(u1)),
            sha256_hex(&canonicalize_url(u2))
        );
    }

    #[test]
    fn near_dedup_detects_syndicated_headlines() {
        let mut cache = NearDedupCache::new(NEAR_DEDUP_WINDOW_SECS);
        let now = 1_700_000_000;

        let (_, dup1) = cache.check_and_insert(
            "BREAKING: Major earthquake strikes northern Chile coastal region",
            now,
        );
        assert!(!dup1);

        let (_, dup2) = cache.check_and_insert(
            "LIVE: Major earthquake strikes northern Chile coastal region!",
            now + 60,
        );
        assert!(dup2);

        let (_, dup3) =
            cache.check_and_insert("Rust 1.98 released with new async improvements", now + 120);
        assert!(!dup3);
    }

    #[test]
    fn near_dedup_handles_short_titles_via_jaccard() {
        let mut cache = NearDedupCache::new(NEAR_DEDUP_WINDOW_SECS);
        let now = 1_700_000_000;

        let (_, dup1) = cache.check_and_insert("Volcano erupts in Iceland", now);
        assert!(!dup1);

        let (_, dup2) = cache.check_and_insert("BREAKING: Volcano erupts in Iceland", now + 10);
        assert!(dup2);
    }

    #[tokio::test]
    async fn dedup_stage_drops_exact_and_flags_near_duplicates() {
        let store = Store::connect(":memory:").await.unwrap();
        let health = HealthRegistry::new();
        let mut stage = DedupStage::new(store, health).await.unwrap();

        let make_raw = |url: &str, domain: &str, title: &str| RawEvent {
            canonical_id: None,
            source_kind: SourceKind::Rss,
            source_name: domain.into(),
            source_domain: domain.into(),
            owner_group: None,
            country: None,
            is_world_wire: true,
            title: title.into(),
            body: "<p>Details &amp; updates</p>".into(),
            url: url.into(),
            published_at: Utc::now(),
            ingested_at: Utc::now(),
            hard_event: None,
        };

        let first = stage
            .process(make_raw(
                "https://bbc.co.uk/news/story-1?utm_source=rss",
                "bbc.co.uk",
                "BREAKING: Massive cyclone makes landfall in northern Queensland",
            ))
            .await
            .unwrap()
            .unwrap();
        assert!(!first.is_near_duplicate);
        assert_eq!(first.body, "Details & updates");

        // Exact duplicate (same URL ignoring utm) -> dropped
        let exact_dup = stage
            .process(make_raw(
                "https://bbc.co.uk/news/story-1?fbclid=123",
                "bbc.co.uk",
                "BREAKING: Massive cyclone makes landfall in northern Queensland",
            ))
            .await
            .unwrap();
        assert!(exact_dup.is_none());

        // Syndicated near-duplicate from a second domain -> flagged but passed through
        let near_dup = stage
            .process(make_raw(
                "https://aljazeera.com/news/cyclone-queensland",
                "aljazeera.com",
                "UPDATE: Massive cyclone makes landfall in northern Queensland",
            ))
            .await
            .unwrap()
            .unwrap();
        assert!(near_dup.is_near_duplicate);
    }
}
