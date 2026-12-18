use crate::config::TopicConfig;
use crate::models::{AlertMessage, AlertTier, NormalizedEvent};
use aho_corasick::{AhoCorasick, AhoCorasickBuilder};
use anyhow::{Context, Result};
use chrono::Utc;
use std::collections::{HashMap, HashSet};

struct CompiledTopic {
    id: String,
    any_ac: AhoCorasick,
    must_ac: Option<AhoCorasick>,
    must_count: usize,
    exclude_ac: Option<AhoCorasick>,
    title_only: bool,
    sources_lower: HashSet<String>,
    tier: AlertTier,
    cooldown_secs: i64,
    bypass_quiet_hours: bool,
}

pub struct TopicMatcher {
    topics: Vec<CompiledTopic>,
    last_fired: HashMap<String, i64>,
}

impl TopicMatcher {
    pub fn compile(configs: &[TopicConfig]) -> Result<Self> {
        let mut topics = Vec::with_capacity(configs.len());
        for cfg in configs {
            let any_ac = AhoCorasickBuilder::new()
                .ascii_case_insensitive(true)
                .build(&cfg.any_keywords)
                .with_context(|| format!("failed to compile any_keywords for '{}'", cfg.id))?;

            let must_ac = if cfg.must_keywords.is_empty() {
                None
            } else {
                Some(
                    AhoCorasickBuilder::new()
                        .ascii_case_insensitive(true)
                        .build(&cfg.must_keywords)
                        .with_context(|| {
                            format!("failed to compile must_keywords for '{}'", cfg.id)
                        })?,
                )
            };

            let exclude_ac = if cfg.exclude_keywords.is_empty() {
                None
            } else {
                Some(
                    AhoCorasickBuilder::new()
                        .ascii_case_insensitive(true)
                        .build(&cfg.exclude_keywords)
                        .with_context(|| {
                            format!("failed to compile exclude_keywords for '{}'", cfg.id)
                        })?,
                )
            };

            let sources_lower = cfg.sources.iter().map(|s| s.to_ascii_lowercase()).collect();

            topics.push(CompiledTopic {
                id: cfg.id.clone(),
                any_ac,
                must_ac,
                must_count: cfg.must_keywords.len(),
                exclude_ac,
                title_only: cfg.title_only,
                sources_lower,
                tier: cfg.tier,
                cooldown_secs: cfg.cooldown_secs as i64,
                bypass_quiet_hours: cfg.bypass_quiet_hours,
            });
        }

        Ok(Self {
            topics,
            last_fired: HashMap::new(),
        })
    }

    /// Evaluates an event against all topic rules, enforcing blocklists and cooldowns.
    /// Near-duplicate events never trigger personal topic alerts.
    /// When an event matches multiple topics, matches are coalesced into a single alert
    /// using the highest matched tier so the same article never sends duplicate notifications.
    pub fn evaluate(&mut self, event: &NormalizedEvent, now_epoch: i64) -> Vec<AlertMessage> {
        if event.is_near_duplicate {
            return Vec::new();
        }

        let combined_body;
        let full_text = if event.body.is_empty() {
            event.title.as_str()
        } else {
            combined_body = format!("{}\n{}", event.title, event.body);
            combined_body.as_str()
        };

        let source_lower = event.source_name.to_ascii_lowercase();
        let mut matched_ids: Vec<String> = Vec::new();
        let mut best_tier = AlertTier::Low;
        let mut bypass_quiet = false;

        for topic in &self.topics {
            if !topic.sources_lower.is_empty() && !topic.sources_lower.contains(&source_lower) {
                continue;
            }

            let haystack = if topic.title_only {
                event.title.as_str()
            } else {
                full_text
            };

            if !topic.any_ac.is_match(haystack) {
                continue;
            }

            if let Some(must_ac) = &topic.must_ac {
                let mut matched_patterns = HashSet::with_capacity(topic.must_count);
                for mat in must_ac.find_overlapping_iter(haystack) {
                    matched_patterns.insert(mat.pattern());
                    if matched_patterns.len() == topic.must_count {
                        break;
                    }
                }
                if matched_patterns.len() < topic.must_count {
                    continue;
                }
            }

            if let Some(exclude_ac) = &topic.exclude_ac {
                if exclude_ac.is_match(haystack) {
                    continue;
                }
            }

            if let Some(&last) = self.last_fired.get(&topic.id) {
                if now_epoch - last < topic.cooldown_secs {
                    continue;
                }
            }
            self.last_fired.insert(topic.id.clone(), now_epoch);

            if matched_ids.is_empty() || topic.tier > best_tier {
                best_tier = topic.tier;
            }
            bypass_quiet |= topic.bypass_quiet_hours;
            matched_ids.push(topic.id.clone());
        }

        if matched_ids.is_empty() {
            return Vec::new();
        }

        let rule_id = format!("topic:{}", matched_ids.join("+"));
        let summary = if event.body.is_empty() {
            format!(
                "Matched {} from {}",
                matched_ids.join(", "),
                event.source_name
            )
        } else if matched_ids.len() > 1 {
            format!("[{}] {}", matched_ids.join(", "), event.body)
        } else {
            event.body.clone()
        };

        vec![AlertMessage {
            dedup_key: event.dedup_key.clone(),
            rule_id,
            tier: best_tier,
            title: event.title.clone(),
            summary,
            url: event.url.clone(),
            source_name: event.source_name.clone(),
            source_kind: event.source_kind,
            created_at: Utc::now(),
            bypass_quiet_hours: bypass_quiet,
            related_urls: Vec::new(),
            is_health_alert: false,
            sync_context: None,
        }]
    }
}

/// Convenience keyword pre-filter for Jetstream `full_stream` mode so non-matching firehose posts
/// are dropped directly inside the ingester before hitting Stage 1 channels.
pub struct StreamKeywordFilter {
    ac: Option<AhoCorasick>,
}

impl StreamKeywordFilter {
    pub fn from_topics(topics: &[TopicConfig]) -> Result<Self> {
        let keywords: Vec<String> = topics
            .iter()
            .flat_map(|t| t.any_keywords.iter().cloned())
            .collect();
        if keywords.is_empty() {
            return Ok(Self { ac: None });
        }
        let ac = AhoCorasickBuilder::new()
            .ascii_case_insensitive(true)
            .build(&keywords)
            .context("failed to compile full-stream keyword filter")?;
        Ok(Self { ac: Some(ac) })
    }

    pub fn is_match(&self, text: &str) -> bool {
        match &self.ac {
            Some(ac) => ac.is_match(text),
            None => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::SourceKind;

    fn sample_event(title: &str, body: &str, near_dup: bool) -> NormalizedEvent {
        NormalizedEvent {
            dedup_key: "k1".into(),
            source_kind: SourceKind::Rss,
            source_name: "RustSec".into(),
            source_domain: "rustsec.org".into(),
            owner_group: None,
            country: None,
            is_world_wire: false,
            title: title.into(),
            body: body.into(),
            url: "https://rustsec.org/advisory/1".into(),
            published_at: Utc::now(),
            ingested_at: Utc::now(),
            simhash: 123,
            entities: vec![],
            is_near_duplicate: near_dup,
            hard_event: None,
        }
    }

    #[test]
    fn topic_matcher_handles_must_exclude_title_only_and_cooldowns() {
        let cfg = vec![TopicConfig {
            id: "rust-sec".into(),
            any_keywords: vec!["rustsec".into(), "cargo vulnerability".into()],
            must_keywords: vec!["critical".into()],
            exclude_keywords: vec!["hiring".into()],
            title_only: false,
            sources: vec!["RustSec".into()],
            tier: AlertTier::High,
            cooldown_secs: 300,
            bypass_quiet_hours: false,
        }];

        let mut matcher = TopicMatcher::compile(&cfg).unwrap();

        // Missing must_keyword ("critical") -> no alert
        let ev1 = sample_event("RUSTSEC-2026-0001 advisory", "minor issue", false);
        assert!(matcher.evaluate(&ev1, 1000).is_empty());

        // Excluded keyword ("hiring") -> no alert
        let ev2 = sample_event(
            "Critical RustSec advisory",
            "We are hiring engineers",
            false,
        );
        assert!(matcher.evaluate(&ev2, 1000).is_empty());

        // Near-duplicate -> no personal alert
        let ev_dup = sample_event("Critical RustSec advisory", "Details", true);
        assert!(matcher.evaluate(&ev_dup, 1000).is_empty());

        // Valid match -> alerts
        let ev3 = sample_event("Critical RustSec advisory", "Upgrade immediately", false);
        let res = matcher.evaluate(&ev3, 1000);
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].rule_id, "topic:rust-sec");
        assert_eq!(res[0].tier, AlertTier::High);

        // Within cooldown (1000 + 299) -> suppressed
        assert!(matcher.evaluate(&ev3, 1299).is_empty());

        // After cooldown (1000 + 300) -> fires again
        assert_eq!(matcher.evaluate(&ev3, 1300).len(), 1);
    }

    #[test]
    fn multi_topic_match_coalesces_into_single_alert() {
        let cfg = vec![
            TopicConfig {
                id: "technology".into(),
                any_keywords: vec!["openai".into()],
                must_keywords: vec![],
                exclude_keywords: vec![],
                title_only: false,
                sources: vec![],
                tier: AlertTier::Normal,
                cooldown_secs: 600,
                bypass_quiet_hours: false,
            },
            TopicConfig {
                id: "court".into(),
                any_keywords: vec!["lawsuit".into(), "sues".into()],
                must_keywords: vec![],
                exclude_keywords: vec![],
                title_only: false,
                sources: vec![],
                tier: AlertTier::High,
                cooldown_secs: 600,
                bypass_quiet_hours: true,
            },
        ];

        let mut matcher = TopicMatcher::compile(&cfg).unwrap();
        let ev = sample_event("Newsweek sues OpenAI", "Copyright lawsuit filed.", false);
        let res = matcher.evaluate(&ev, 1000);
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].rule_id, "topic:technology+court");
        assert_eq!(res[0].tier, AlertTier::High);
        assert!(res[0].bypass_quiet_hours);
    }
}
