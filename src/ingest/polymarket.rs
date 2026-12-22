use crate::config::PolymarketConfig;
use crate::health::{HealthRegistry, IngesterCategory};
use crate::ingest::rss::compute_backoff_secs;
use crate::market::MarketIndex;
use crate::models::MarketQuote;
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use reqwest::Client;
use serde::{Deserialize, Deserializer};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

const GAMMA_PAGE_LIMIT: usize = 100;
const POLL_TIMEOUT_SECS: u64 = 25;

fn de_opt_f64<'de, D>(deserializer: D) -> Result<Option<f64>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<Value>::deserialize(deserializer)?;
    Ok(match value {
        None | Some(Value::Null) => None,
        Some(Value::Number(n)) => n.as_f64(),
        Some(Value::String(s)) => s.trim().parse::<f64>().ok(),
        _ => None,
    })
}

#[derive(Debug, Deserialize)]
struct GammaMarket {
    #[serde(default)]
    id: Value,
    #[serde(default)]
    question: Option<String>,
    #[serde(default)]
    slug: Option<String>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    outcomes: Option<String>,
    #[serde(default, rename = "outcomePrices")]
    outcome_prices: Option<String>,
    #[serde(default, rename = "volume24hr", deserialize_with = "de_opt_f64")]
    volume_24hr: Option<f64>,
    #[serde(default, rename = "liquidityNum", deserialize_with = "de_opt_f64")]
    liquidity_num: Option<f64>,
    #[serde(default, deserialize_with = "de_opt_f64")]
    liquidity: Option<f64>,
    #[serde(default, deserialize_with = "de_opt_f64")]
    spread: Option<f64>,
    #[serde(
        default,
        rename = "oneHourPriceChange",
        deserialize_with = "de_opt_f64"
    )]
    one_hour_price_change: Option<f64>,
    #[serde(default, rename = "oneDayPriceChange", deserialize_with = "de_opt_f64")]
    one_day_price_change: Option<f64>,
    #[serde(
        default,
        rename = "oneWeekPriceChange",
        deserialize_with = "de_opt_f64"
    )]
    one_week_price_change: Option<f64>,
    #[serde(default)]
    active: Option<bool>,
    #[serde(default)]
    closed: Option<bool>,
    #[serde(default)]
    archived: Option<bool>,
    #[serde(default, rename = "endDate")]
    end_date: Option<String>,
    #[serde(default, rename = "updatedAt")]
    updated_at: Option<String>,
    #[serde(default)]
    events: Vec<GammaEvent>,
}

#[derive(Debug, Deserialize)]
struct GammaEvent {
    #[serde(default)]
    slug: Option<String>,
}

fn parse_json_array(raw: &str) -> Vec<Value> {
    serde_json::from_str::<Vec<Value>>(raw).unwrap_or_default()
}

fn parse_outcomes_and_prices(market: &GammaMarket) -> Option<(String, f64)> {
    let outcomes_raw = market.outcomes.as_deref()?;
    let prices_raw = market.outcome_prices.as_deref()?;
    let outcome_values = parse_json_array(outcomes_raw);
    let price_values = parse_json_array(prices_raw);
    if outcome_values.is_empty() || outcome_values.len() != price_values.len() {
        return None;
    }

    let mut outcomes: Vec<String> = Vec::with_capacity(outcome_values.len());
    let mut prices: Vec<f64> = Vec::with_capacity(price_values.len());
    for (outcome, price) in outcome_values.iter().zip(price_values.iter()) {
        let outcome_str = match outcome {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        let price_f64 = match price {
            Value::Number(n) => n.as_f64()?,
            Value::String(s) => s.trim().parse::<f64>().ok()?,
            _ => return None,
        };
        outcomes.push(outcome_str);
        prices.push(price_f64);
    }

    let primary_idx = outcomes
        .iter()
        .position(|o| o.eq_ignore_ascii_case("yes"))
        .unwrap_or(0);
    let probability = *prices.get(primary_idx)?;
    if !probability.is_finite() || !(0.0..=1.0).contains(&probability) {
        return None;
    }
    Some((outcomes[primary_idx].clone(), probability))
}

fn parse_rfc3339(raw: Option<&str>) -> Option<DateTime<Utc>> {
    raw.and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc))
}

fn market_id(raw: &Value) -> Option<String> {
    match raw {
        Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn parse_gamma_market(market: &GammaMarket) -> Option<MarketQuote> {
    let market_id = market_id(&market.id)?;
    let question = market
        .question
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())?
        .to_string();
    let slug = market
        .slug
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())?
        .to_string();
    let (outcome, probability) = parse_outcomes_and_prices(market)?;
    // Skip fully resolved thresholds.
    if probability <= 0.0 || probability >= 1.0 {
        return None;
    }

    let event_slug = market
        .events
        .iter()
        .find_map(|e| e.slug.as_deref().map(str::trim))
        .filter(|s| !s.is_empty())
        .map(String::from);
    let url = match &event_slug {
        Some(es) => format!("https://polymarket.com/event/{es}"),
        None => format!("https://polymarket.com/market/{slug}"),
    };

    let match_text: String = market
        .description
        .as_deref()
        .unwrap_or_default()
        .chars()
        .take(400)
        .collect();

    Some(MarketQuote {
        market_id,
        question,
        slug,
        event_slug,
        url,
        outcome,
        probability,
        one_hour_change: market.one_hour_price_change,
        one_day_change: market.one_day_price_change,
        one_week_change: market.one_week_price_change,
        volume_24h_usd: market.volume_24hr.unwrap_or(0.0).max(0.0),
        liquidity_usd: market
            .liquidity_num
            .or(market.liquidity)
            .unwrap_or(0.0)
            .max(0.0),
        spread: market.spread.filter(|s| s.is_finite() && *s >= 0.0),
        end_date: parse_rfc3339(market.end_date.as_deref()),
        updated_at: parse_rfc3339(market.updated_at.as_deref()),
        match_text,
    })
}

async fn fetch_market_page(
    client: &Client,
    base_url: &str,
    limit: usize,
    offset: usize,
    tag_id: Option<u64>,
) -> Result<Vec<GammaMarket>> {
    let endpoint = format!("{}/markets", base_url.trim_end_matches('/'));
    let mut req = client.get(&endpoint).query(&[
        ("active", "true".to_string()),
        ("closed", "false".to_string()),
        ("archived", "false".to_string()),
        ("order", "volume24hr".to_string()),
        ("ascending", "false".to_string()),
        ("limit", limit.to_string()),
        ("offset", offset.to_string()),
    ]);
    if let Some(tag) = tag_id {
        req = req.query(&[("tag_id", tag.to_string())]);
    }
    let resp = req
        .send()
        .await
        .with_context(|| format!("Polymarket Gamma request failed for {endpoint}"))?;
    let status = resp.status();
    if !status.is_success() {
        anyhow::bail!("Polymarket Gamma returned HTTP {status}");
    }
    resp.json::<Vec<GammaMarket>>()
        .await
        .context("failed to parse Polymarket Gamma market list")
}

async fn fetch_watch_slugs(client: &Client, base_url: &str, slugs: &[String]) -> Vec<GammaMarket> {
    let endpoint = format!("{}/markets", base_url.trim_end_matches('/'));
    let mut out = Vec::new();
    for slug in slugs {
        let slug = slug.trim();
        if slug.is_empty() {
            continue;
        }
        let res = client.get(&endpoint).query(&[("slug", slug)]).send().await;
        match res {
            Ok(resp) if resp.status().is_success() => match resp.json::<Vec<GammaMarket>>().await {
                Ok(mut list) => out.append(&mut list),
                Err(err) => {
                    warn!(slug = %slug, error = %err, "failed to parse watched Polymarket slug")
                }
            },
            Ok(resp) => {
                warn!(slug = %slug, status = %resp.status(), "watched Polymarket slug request failed")
            }
            Err(err) => warn!(slug = %slug, error = %err, "watched Polymarket slug request error"),
        }
    }
    out
}

/// Fetches active, liquid Polymarket markets from the public Gamma API and
/// returns compact quotes ready to populate the in-memory `MarketIndex`.
pub async fn fetch_markets(client: &Client, cfg: &PolymarketConfig) -> Result<Vec<MarketQuote>> {
    let mut raw: Vec<GammaMarket> = Vec::new();

    if cfg.tag_ids.is_empty() {
        let page_limit = GAMMA_PAGE_LIMIT.min(cfg.max_markets.max(1));
        let mut offset = 0_usize;
        while raw.len() < cfg.max_markets {
            let page =
                fetch_market_page(client, &cfg.gamma_base_url, page_limit, offset, None).await?;
            let count = page.len();
            raw.extend(page);
            offset += count;
            if count < page_limit || offset >= cfg.max_markets {
                break;
            }
        }
    } else {
        let mut any_ok = false;
        let mut first_err: Option<anyhow::Error> = None;
        for tag_id in &cfg.tag_ids {
            let page_limit = GAMMA_PAGE_LIMIT.min(cfg.max_markets.max(1));
            match fetch_market_page(client, &cfg.gamma_base_url, page_limit, 0, Some(*tag_id)).await
            {
                Ok(page) => {
                    any_ok = true;
                    raw.extend(page);
                }
                Err(err) => {
                    warn!(tag_id = *tag_id, error = %err, "failed to fetch Polymarket tag");
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }
        if !any_ok {
            return Err(first_err.unwrap_or_else(|| anyhow::anyhow!("Polymarket fetch failed")));
        }
    }

    if !cfg.watch_slugs.is_empty() {
        raw.extend(fetch_watch_slugs(client, &cfg.gamma_base_url, &cfg.watch_slugs).await);
    }

    let watched: HashSet<String> = cfg
        .watch_slugs
        .iter()
        .map(|s| s.trim().to_ascii_lowercase())
        .collect();

    let mut by_id: HashMap<String, MarketQuote> = HashMap::new();
    for market in &raw {
        if market.closed == Some(true) || market.archived == Some(true) {
            continue;
        }
        if market.active == Some(false) {
            continue;
        }
        let Some(slug) = market
            .slug
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let slug_lower = slug.to_ascii_lowercase();
        let is_watched = watched.contains(&slug_lower);
        if !is_watched
            && cfg
                .exclude_slug_prefixes
                .iter()
                .any(|prefix| slug_lower.starts_with(&prefix.to_ascii_lowercase()))
        {
            continue;
        }
        let Some(quote) = parse_gamma_market(market) else {
            continue;
        };
        if !is_watched {
            if quote.volume_24h_usd < cfg.min_volume_24h_usd
                || quote.liquidity_usd < cfg.min_liquidity_usd
            {
                continue;
            }
            if quote.spread.is_some_and(|spread| spread > cfg.max_spread) {
                continue;
            }
        }
        by_id.entry(quote.market_id.clone()).or_insert(quote);
    }

    let mut quotes: Vec<MarketQuote> = by_id.into_values().collect();
    quotes.sort_by(|a, b| {
        let a_watched = watched.contains(&a.slug.to_ascii_lowercase());
        let b_watched = watched.contains(&b.slug.to_ascii_lowercase());
        b_watched
            .cmp(&a_watched)
            .then_with(|| {
                b.volume_24h_usd
                    .partial_cmp(&a.volume_24h_usd)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .then_with(|| a.market_id.cmp(&b.market_id))
    });
    quotes.truncate(cfg.max_markets.max(1));
    Ok(quotes)
}

pub async fn run_polymarket_poller(
    cfg: PolymarketConfig,
    user_agent: String,
    health: Arc<HealthRegistry>,
    index: Arc<MarketIndex>,
    cancel: CancellationToken,
) -> Result<()> {
    health
        .register_source("polymarket", IngesterCategory::Polling)
        .await;
    let client = Client::builder()
        .user_agent(user_agent)
        .timeout(Duration::from_secs(POLL_TIMEOUT_SECS))
        .build()
        .context("failed to build reqwest client for Polymarket poller")?;

    let mut consecutive_errors: i64 = 0;
    loop {
        match fetch_markets(&client, &cfg).await {
            Ok(quotes) => {
                consecutive_errors = 0;
                let count = quotes.len();
                index.replace(quotes);
                health.record_poll_ok("polymarket").await;
                info!(markets = count, "Polymarket market context refreshed");
            }
            Err(err) => {
                consecutive_errors = consecutive_errors.saturating_add(1);
                health.record_error("polymarket", format!("{err:#}")).await;
                warn!(
                    error = format!("{err:#}"),
                    consecutive_errors, "Polymarket market refresh failed"
                );
            }
        }

        let delay = if consecutive_errors == 0 {
            cfg.interval_secs
        } else {
            compute_backoff_secs(cfg.interval_secs, consecutive_errors)
        };
        debug!(delay_secs = delay, "Polymarket poller sleeping");
        tokio::select! {
            _ = cancel.cancelled() => {
                info!("Polymarket poller shutting down");
                return Ok(());
            }
            _ = tokio::time::sleep(Duration::from_secs(delay)) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::routing::get;
    use tokio::net::TcpListener;

    fn sample_market_json() -> &'static str {
        r#"[
          {
            "id": "123",
            "question": "Will the Fed cut interest rates in March?",
            "slug": "will-the-fed-cut-interest-rates-in-march",
            "description": "This market resolves Yes if the Federal Reserve cuts rates.",
            "outcomes": "[\"Yes\", \"No\"]",
            "outcomePrices": "[\"0.34\", \"0.66\"]",
            "volume24hr": 1200000.5,
            "liquidityNum": 400000.0,
            "spread": 0.01,
            "oneHourPriceChange": 0.09,
            "oneDayPriceChange": 0.12,
            "active": true,
            "closed": false,
            "archived": false,
            "endDate": "2027-03-31T00:00:00Z",
            "updatedAt": "2026-12-22T02:00:00Z",
            "events": [{"slug": "fed-decision-in-march-2027"}]
          },
          {
            "id": "456",
            "question": "Knicks vs. Cavaliers",
            "slug": "nba-nyk-cle-2026-12-21",
            "outcomes": "[\"Knicks\", \"Cavaliers\"]",
            "outcomePrices": "[\"0.45\", \"0.55\"]",
            "volume24hr": 9000000,
            "liquidityNum": 500000,
            "active": true,
            "closed": false
          },
          {
            "id": "789",
            "question": "Tiny illiquid market?",
            "slug": "will-tiny-market-happen",
            "outcomes": "[\"Yes\", \"No\"]",
            "outcomePrices": "[\"0.5\", \"0.5\"]",
            "volume24hr": 100,
            "liquidityNum": 50,
            "active": true,
            "closed": false
          }
        ]"#
    }

    #[test]
    fn parses_gamma_market_primary_probability_and_url() {
        let markets: Vec<GammaMarket> = serde_json::from_str(sample_market_json()).unwrap();
        let quote = parse_gamma_market(&markets[0]).expect("valid quote");
        assert_eq!(quote.market_id, "123");
        assert_eq!(quote.outcome, "Yes");
        assert!((quote.probability - 0.34).abs() < 1e-9);
        assert_eq!(quote.one_hour_change, Some(0.09));
        assert_eq!(
            quote.url,
            "https://polymarket.com/event/fed-decision-in-march-2027"
        );
        assert!(quote.match_text.contains("Federal Reserve"));
    }

    #[tokio::test]
    async fn fetch_markets_filters_sports_and_illiquid_markets() {
        let app = Router::new().route(
            "/markets",
            get(|| async { (axum::http::StatusCode::OK, sample_market_json()) }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cfg = PolymarketConfig {
            gamma_base_url: format!("http://{addr}"),
            tag_ids: vec![2],
            max_markets: 10,
            min_volume_24h_usd: 10_000.0,
            min_liquidity_usd: 5_000.0,
            max_spread: 0.10,
            ..PolymarketConfig::default()
        };
        let client = Client::builder().build().unwrap();
        let quotes = fetch_markets(&client, &cfg).await.unwrap();
        server.abort();

        assert_eq!(quotes.len(), 1);
        assert_eq!(quotes[0].market_id, "123");
    }
}
