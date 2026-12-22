use crate::config::PolymarketConfig;
use crate::models::{MarketQuote, SyncClusterContext};
use crate::pipeline::dedup::normalize_title_tokens;
use std::collections::HashSet;
use std::sync::RwLock;

const CUT_WORDS: &[&str] = &[
    "cut", "lower", "reduce", "decrease", "slash", "dovish", "ease", "pause", "hold",
];
const HIKE_WORDS: &[&str] = &["hike", "raise", "increase", "higher", "tighten", "hawkish"];

const MARKET_STOPWORDS: &[&str] = &[
    "the",
    "and",
    "for",
    "but",
    "all",
    "any",
    "one",
    "two",
    "out",
    "off",
    "per",
    "via",
    "its",
    "his",
    "her",
    "our",
    "you",
    "your",
    "will",
    "would",
    "could",
    "should",
    "may",
    "might",
    "must",
    "can",
    "does",
    "did",
    "done",
    "not",
    "this",
    "that",
    "these",
    "those",
    "with",
    "from",
    "into",
    "over",
    "under",
    "after",
    "before",
    "during",
    "between",
    "against",
    "about",
    "above",
    "below",
    "than",
    "then",
    "there",
    "their",
    "them",
    "they",
    "have",
    "has",
    "had",
    "been",
    "being",
    "were",
    "was",
    "are",
    "is",
    "what",
    "when",
    "where",
    "which",
    "who",
    "whom",
    "whose",
    "how",
    "why",
    "yes",
    "market",
    "markets",
    "price",
    "prices",
    "reach",
    "reaches",
    "dip",
    "dips",
    "rise",
    "rises",
    "fall",
    "falls",
    "end",
    "ends",
    "ending",
    "before",
    "after",
    "between",
    "january",
    "february",
    "march",
    "april",
    "june",
    "july",
    "august",
    "september",
    "october",
    "november",
    "december",
    "year",
    "years",
    "month",
    "months",
    "week",
    "weeks",
    "today",
    "tomorrow",
    "resolution",
    "resolve",
    "resolves",
    "resolved",
    "outcome",
    "outcomes",
    "win",
    "wins",
    "winner",
    "best",
    "next",
    "first",
    "last",
    "new",
    "2024",
    "2025",
    "2026",
    "2027",
    "2028",
    "2029",
    "2030",
];

/// Shared read-only cache of Polymarket quotes populated by the ingester and
/// queried synchronously by the narrative-sync detector.
#[derive(Debug)]
pub struct MarketIndex {
    quotes: RwLock<Vec<MarketQuote>>,
    max_markets_per_alert: usize,
    min_match_tokens: usize,
}

impl MarketIndex {
    pub fn new(cfg: &PolymarketConfig) -> Self {
        Self {
            quotes: RwLock::new(Vec::new()),
            max_markets_per_alert: cfg.max_markets_per_alert.max(1),
            min_match_tokens: cfg.min_match_tokens.max(1),
        }
    }

    pub fn replace(&self, quotes: Vec<MarketQuote>) {
        let mut guard = self.quotes.write().unwrap_or_else(|e| e.into_inner());
        *guard = quotes;
    }

    pub fn is_empty(&self) -> bool {
        self.quotes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    }

    pub fn snapshot(&self) -> Vec<MarketQuote> {
        self.quotes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Attaches up to `max_markets_per_alert` matched Polymarket quotes to a
    /// narrative-sync cluster context.
    pub fn enrich_sync_context(&self, ctx: &mut SyncClusterContext) {
        let cluster_tokens = cluster_tokens(ctx);
        if cluster_tokens.is_empty() {
            ctx.markets.clear();
            return;
        }
        let cluster_text = cluster_text(ctx);

        let guard = self.quotes.read().unwrap_or_else(|e| e.into_inner());
        let mut scored: Vec<(usize, f64, &MarketQuote)> = guard
            .iter()
            .filter_map(|quote| {
                if direction_conflict(&cluster_text, &quote.question) {
                    return None;
                }
                let quote_tokens = market_tokens(quote);
                let shared = cluster_tokens.intersection(&quote_tokens).count();
                if shared < self.min_match_tokens {
                    return None;
                }
                let mut score = shared as f64;
                if question_mentions_trigger(quote, &ctx.trigger_phrase) {
                    score += 1.5;
                }
                // Prefer liquid markets when token overlap is identical.
                score += (quote.volume_24h_usd.max(0.0) + 1.0).ln() * 0.05;
                Some((shared, score, quote))
            })
            .collect();

        scored.sort_by(|a, b| {
            b.1.partial_cmp(&a.1)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| {
                    b.2.volume_24h_usd
                        .partial_cmp(&a.2.volume_24h_usd)
                        .unwrap_or(std::cmp::Ordering::Equal)
                })
        });

        ctx.markets = scored
            .into_iter()
            .take(self.max_markets_per_alert)
            .map(|(_, _, quote)| quote.clone())
            .collect();
    }
}

fn cluster_text(ctx: &SyncClusterContext) -> String {
    let mut combined = ctx.trigger_phrase.clone();
    for item in &ctx.items {
        combined.push(' ');
        combined.push_str(&item.title);
    }
    combined
}

fn cluster_tokens(ctx: &SyncClusterContext) -> HashSet<String> {
    token_set(&cluster_text(ctx))
}

fn market_tokens(quote: &MarketQuote) -> HashSet<String> {
    let slug_words = quote.slug.replace(['-', '_'], " ");
    let combined = format!("{} {} {}", quote.question, slug_words, quote.match_text);
    token_set(&combined)
}

fn stem_token(tok: &str) -> String {
    if tok.len() > 3 && tok.ends_with('s') && !tok.ends_with("ss") {
        tok.trim_end_matches('s').to_string()
    } else {
        tok.to_string()
    }
}

fn token_set(text: &str) -> HashSet<String> {
    let stop: HashSet<&str> = MARKET_STOPWORDS.iter().copied().collect();
    normalize_title_tokens(text)
        .into_iter()
        .map(|tok| stem_token(&tok))
        .filter(|tok| {
            tok.len() >= 3
                && !tok.chars().all(|c| c.is_ascii_digit())
                && !stop.contains(tok.as_str())
        })
        .collect()
}

fn contains_direction(text: &str, words: &[&str]) -> bool {
    let tokens = token_set(text);
    words
        .iter()
        .any(|w| tokens.contains(stem_token(w).as_str()))
}

/// Rejects markets whose directional outcome is opposite to the narrative
/// (e.g., a "rate cut" cluster should not attach to a "rate hike" market).
fn direction_conflict(cluster_text: &str, question: &str) -> bool {
    let cluster_cut = contains_direction(cluster_text, CUT_WORDS);
    let cluster_hike = contains_direction(cluster_text, HIKE_WORDS);
    if cluster_cut == cluster_hike {
        return false;
    }
    let market_cut = contains_direction(question, CUT_WORDS);
    let market_hike = contains_direction(question, HIKE_WORDS);
    (cluster_cut && market_hike && !market_cut) || (cluster_hike && market_cut && !market_hike)
}

fn question_mentions_trigger(quote: &MarketQuote, trigger_phrase: &str) -> bool {
    let phrase = trigger_phrase.trim().to_ascii_lowercase();
    if phrase.is_empty() {
        return false;
    }
    let question = quote.question.to_ascii_lowercase();
    let slug = quote.slug.replace(['-', '_'], " ").to_ascii_lowercase();
    question.contains(&phrase) || slug.contains(&phrase)
}

fn format_probability(probability: f64) -> String {
    let pct = (probability.clamp(0.0, 1.0)) * 100.0;
    if pct < 10.0 {
        let rounded = (pct * 10.0).round() / 10.0;
        if (rounded.fract()).abs() < f64::EPSILON {
            format!("{rounded:.0}%")
        } else {
            format!("{rounded:.1}%")
        }
    } else {
        format!("{:.0}%", pct.round())
    }
}

fn format_volume(usd: f64) -> String {
    let v = usd.max(0.0);
    if v >= 1_000_000_000.0 {
        format!("${:.1}B", v / 1_000_000_000.0)
    } else if v >= 1_000_000.0 {
        format!("${:.1}M", v / 1_000_000.0)
    } else if v >= 1_000.0 {
        format!("${:.0}k", v / 1_000.0)
    } else {
        format!("${v:.0}")
    }
}

fn format_change(quote: &MarketQuote) -> Option<String> {
    let (label, change) = if let Some(c) = quote.one_hour_change {
        ("1h", c)
    } else if let Some(c) = quote.one_day_change {
        ("1d", c)
    } else {
        ("1w", quote.one_week_change?)
    };
    if !change.is_finite() {
        return None;
    }
    let pts = change * 100.0;
    let rounded = pts.round();
    if rounded.abs() < 0.5 {
        return Some(format!("flat/{label}"));
    }
    let sign = if rounded > 0.0 { "+" } else { "" };
    Some(format!("{sign}{rounded:.0} pts/{label}"))
}

/// Formats one compact Markdown line for a prediction market, suitable for push alerts.
pub fn format_market_line(quote: &MarketQuote) -> String {
    let question = quote.question.trim();
    let short_question: String = question.chars().take(78).collect();
    let question = if question.chars().count() > 78 {
        format!("{}…", short_question.trim_end())
    } else {
        short_question
    };

    let prob = format_probability(quote.probability);
    let change = format_change(quote);
    let volume = format_volume(quote.volume_24h_usd);
    let outcome_prefix = if quote.outcome.is_empty() || quote.outcome.eq_ignore_ascii_case("yes") {
        String::new()
    } else {
        format!("{} ", quote.outcome)
    };

    match change {
        Some(change) => {
            format!("**Market:** \"{question}\" — {outcome_prefix}{prob} ({change}) · {volume}/24h")
        }
        None => {
            format!("**Market:** \"{question}\" — {outcome_prefix}{prob} · {volume}/24h")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{MarketQuote, SyncClassification};
    use chrono::Utc;

    fn sample_quote(
        id: &str,
        question: &str,
        slug: &str,
        probability: f64,
        volume: f64,
        hour_change: Option<f64>,
    ) -> MarketQuote {
        MarketQuote {
            market_id: id.into(),
            question: question.into(),
            slug: slug.into(),
            event_slug: Some("fed-decision-in-january".into()),
            url: "https://polymarket.com/event/fed-decision-in-january".into(),
            outcome: "Yes".into(),
            probability,
            one_hour_change: hour_change,
            one_day_change: None,
            one_week_change: None,
            volume_24h_usd: volume,
            liquidity_usd: 100_000.0,
            spread: Some(0.01),
            end_date: None,
            updated_at: Some(Utc::now()),
            match_text: "Federal Reserve interest rate decision".into(),
        }
    }

    #[test]
    fn enriches_cluster_with_best_matching_markets_and_respects_cap() {
        let cfg = PolymarketConfig {
            max_markets_per_alert: 1,
            min_match_tokens: 2,
            ..PolymarketConfig::default()
        };
        let index = MarketIndex::new(&cfg);
        index.replace(vec![
            sample_quote(
                "1",
                "Will the Fed cut interest rates in March?",
                "will-the-fed-cut-interest-rates-in-march",
                0.34,
                1_200_000.0,
                Some(0.09),
            ),
            sample_quote(
                "2",
                "Will the Fed cut interest rates in June?",
                "will-the-fed-cut-interest-rates-in-june",
                0.62,
                400_000.0,
                Some(0.02),
            ),
            sample_quote(
                "3",
                "Will it rain in Paris tomorrow?",
                "will-it-rain-in-paris-tomorrow",
                0.5,
                50_000.0,
                None,
            ),
        ]);

        let mut ctx = SyncClusterContext {
            trigger_phrase: "fed cut interest rates".into(),
            classification: SyncClassification::CoordinatedFraming,
            spread_secs: 60,
            boundary_aligned: false,
            has_wire_attribution: false,
            has_organic_trigger: false,
            owner_groups: vec!["owner1".into(), "owner2".into(), "owner3".into()],
            countries: vec!["US".into()],
            items: vec![],
            covered_domains: vec![],
            silent_wire_domains: vec![],
            markets: vec![],
        };

        index.enrich_sync_context(&mut ctx);
        assert_eq!(ctx.markets.len(), 1);
        assert_eq!(ctx.markets[0].market_id, "1");
    }

    #[test]
    fn rejects_opposite_direction_market_match() {
        let cfg = PolymarketConfig {
            max_markets_per_alert: 2,
            min_match_tokens: 2,
            ..PolymarketConfig::default()
        };
        let index = MarketIndex::new(&cfg);
        index.replace(vec![sample_quote(
            "1",
            "Will the Fed increase interest rates in March?",
            "will-the-fed-increase-interest-rates-in-march",
            0.12,
            500_000.0,
            None,
        )]);

        let mut ctx = SyncClusterContext {
            trigger_phrase: "fed expected to cut interest rates".into(),
            classification: SyncClassification::CoordinatedFraming,
            spread_secs: 60,
            boundary_aligned: false,
            has_wire_attribution: false,
            has_organic_trigger: false,
            owner_groups: vec!["a".into(), "b".into(), "c".into()],
            countries: vec![],
            items: vec![],
            covered_domains: vec![],
            silent_wire_domains: vec![],
            markets: vec![],
        };
        index.enrich_sync_context(&mut ctx);
        assert!(ctx.markets.is_empty());
    }

    #[test]
    fn formats_compact_market_line() {
        let quote = sample_quote(
            "1",
            "Will the Fed cut interest rates in March?",
            "will-the-fed-cut-interest-rates-in-march",
            0.34,
            1_200_000.0,
            Some(0.09),
        );
        let line = format_market_line(&quote);
        assert!(line.contains("34%"));
        assert!(line.contains("+9 pts/1h"));
        assert!(line.contains("$1.2M/24h"));
        assert!(line.chars().count() < 140);
    }
}
