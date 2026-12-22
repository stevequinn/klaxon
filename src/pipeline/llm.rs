use crate::config::LlmConfig;
use crate::health::HealthRegistry;
use crate::market::format_market_line;
use crate::models::{AlertMessage, SyncClusterContext};
use anyhow::{Context, Result};
use reqwest::Client;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

const TRIAGE_SYSTEM_PROMPT: &str = r#"You are a factual news and event triage filter for an alerting daemon.
Evaluate the alert and respond ONLY with a JSON object matching this exact schema:
{
  "relevant": true,
  "severity": 8,
  "summary": "One concise factual sentence explaining what happened.",
  "reason": "Short justification for the score."
}
Severity must be an integer from 1 (noise/clickbait) to 10 (critical real-world event)."#;

const SYNC_SYSTEM_PROMPT: &str = r#"You are a strict media-analysis and OSINT triage engine evaluating synchronized headlines sharing verbatim phrasing across independent outlets.
Be objective and grounded strictly in the provided headlines, excerpts, timing, ownership groups, and silent outlets. Never claim unproven secret directives as fact.

STRICT SCORING RULES (filter out noise ruthlessly):
- Set relevant=false and severity 1-4 for: routine crime, sports, celebrity, lifestyle, weather, human-interest stories, single-owner CMS syndication, or coincidental overlap on generic phrases.
- Set severity 5-6 for: routine factual breaking news or ordinary political/court coverage with no notable framing convergence.
- Set relevant=true and severity 7-10 ONLY when >=3 independent ownership groups show notable synchronized framing, repeated talking points, an embargoed/coordinated briefing drop, or strategic narrative alignment on a consequential policy, economic, geopolitical, regulatory, security, or major corporate event.

If related prediction-market odds are provided, treat them as independent evidence of expected impact: note briefly whether they confirm or contradict the framing, and never invent prices or treat thin markets as definitive.

IMPORTANT: Output is displayed inside a compact mobile push notification. Keep EVERY text field ultra-concise (1 short sentence, no filler):
- shared_framing: <= 15 words
- likely_origin: <= 12 words
- omissions_or_counter_framing: <= 15 words
- potential_repercussions: <= 18 words
Respond ONLY with a JSON object matching this exact schema:
{
  "relevant": true,
  "severity": 8,
  "shared_framing": "One terse sentence (<=15 words) on the shared angle.",
  "likely_origin": "Likely source (<=12 words, e.g. embargoed briefing, corporate PR, coordinated policy push).",
  "omissions_or_counter_framing": "Key missing context or silent blocs (<=15 words).",
  "potential_repercussions": "Plausible policy, market, or public-opinion impact to watch (<=18 words).",
  "reason": "Brief score justification."
}"#;

#[derive(Debug, Serialize)]
struct ChatRequest<'a> {
    model: &'a str,
    temperature: f32,
    #[serde(skip_serializing_if = "Option::is_none")]
    response_format: Option<ResponseFormat<'static>>,
    messages: Vec<ChatMessage<'a>>,
}

#[derive(Debug, Serialize)]
struct ResponseFormat<'a> {
    #[serde(rename = "type")]
    format_type: &'a str,
}

#[derive(Debug, Serialize)]
struct ChatMessage<'a> {
    role: &'a str,
    content: String,
}

#[derive(Debug, Deserialize)]
struct ChatResponse {
    choices: Vec<ChatChoice>,
}

#[derive(Debug, Deserialize)]
struct ChatChoice {
    message: ChatChoiceMessage,
}

#[derive(Debug, Deserialize)]
struct ChatChoiceMessage {
    content: String,
}

#[derive(Debug, Deserialize)]
pub struct TriageVerdict {
    pub relevant: bool,
    pub severity: u8,
    pub summary: String,
    #[serde(default)]
    pub reason: String,
}

#[derive(Debug, Deserialize)]
pub struct SyncSynthesisVerdict {
    pub relevant: bool,
    pub severity: u8,
    pub shared_framing: String,
    pub likely_origin: String,
    #[serde(default)]
    pub omissions_or_counter_framing: String,
    pub potential_repercussions: String,
    #[serde(default)]
    pub reason: String,
}

pub struct LlmTriageGate {
    cfg: LlmConfig,
    client: Client,
    api_key: Option<String>,
}

impl LlmTriageGate {
    pub fn new(cfg: LlmConfig, user_agent: &str) -> Result<Self> {
        let timeout = Duration::from_secs(cfg.timeout_secs);
        let client = Client::builder()
            .user_agent(user_agent)
            .timeout(timeout + Duration::from_secs(2))
            .build()
            .context("failed to build reqwest client for LLM triage gate")?;
        let api_key = cfg.resolved_api_key();
        if cfg.enabled && cfg.api_key_env.is_some() && api_key.is_none() {
            warn!(
                env_var = ?cfg.api_key_env,
                "LLM enabled with api_key_env configured, but environment variable is unset/empty; requests may fail and fall back deterministically"
            );
        }
        Ok(Self {
            cfg,
            client,
            api_key,
        })
    }

    /// Triages an alert via the configured OpenAI-compatible endpoint.
    ///
    /// For narrative-synchronization alerts (`sync_context.is_some()`), requests a structured
    /// framing & repercussions brief. When LLM is disabled, times out, or fails, automatically
    /// falls back to the deterministic Stage 2 summary and tier.
    pub async fn triage(&self, alert: AlertMessage) -> Option<AlertMessage> {
        if !self.cfg.enabled || alert.is_health_alert {
            return Some(alert);
        }

        if let Some(sync_ctx) = alert.sync_context.clone() {
            return self.triage_sync_alert(alert, &sync_ctx).await;
        }

        let timeout = Duration::from_secs(self.cfg.timeout_secs);
        let verdict = match tokio::time::timeout(timeout, self.query_standard_triage(&alert)).await
        {
            Ok(Ok(v)) => v,
            Ok(Err(err)) => {
                warn!(
                    rule_id = %alert.rule_id,
                    error = format!("{err:#}"),
                    "LLM triage failed; failing open with deterministic Stage 2 tier"
                );
                return Some(alert);
            }
            Err(_) => {
                warn!(
                    rule_id = %alert.rule_id,
                    timeout_secs = self.cfg.timeout_secs,
                    "LLM triage timed out; failing open with deterministic Stage 2 tier"
                );
                return Some(alert);
            }
        };

        if !verdict.relevant || verdict.severity < self.cfg.min_severity_to_alert {
            debug!(
                rule_id = %alert.rule_id,
                relevant = verdict.relevant,
                severity = verdict.severity,
                threshold = self.cfg.min_severity_to_alert,
                reason = %verdict.reason,
                "LLM triage suppressed alert"
            );
            return None;
        }

        let mut enriched = alert;
        let trimmed = verdict.summary.trim();
        if !trimmed.is_empty() {
            enriched.summary = trimmed.to_string();
        }
        Some(enriched)
    }

    async fn triage_sync_alert(
        &self,
        alert: AlertMessage,
        ctx: &SyncClusterContext,
    ) -> Option<AlertMessage> {
        let timeout = Duration::from_secs(self.cfg.timeout_secs);
        let verdict = match tokio::time::timeout(timeout, self.query_sync_synthesis(ctx)).await {
            Ok(Ok(v)) => v,
            Ok(Err(err)) => {
                warn!(
                    rule_id = %alert.rule_id,
                    error = format!("{err:#}"),
                    "LLM narrative synthesis failed; falling back to deterministic summary"
                );
                return Some(alert);
            }
            Err(_) => {
                warn!(
                    rule_id = %alert.rule_id,
                    timeout_secs = self.cfg.timeout_secs,
                    "LLM narrative synthesis timed out; falling back to deterministic summary"
                );
                return Some(alert);
            }
        };

        if !verdict.relevant || verdict.severity < self.cfg.min_severity_to_alert {
            debug!(
                rule_id = %alert.rule_id,
                relevant = verdict.relevant,
                severity = verdict.severity,
                reason = %verdict.reason,
                "LLM narrative synthesis suppressed alert"
            );
            return None;
        }

        let mut enriched = alert;
        let spread = crate::pipeline::world::format_spread_duration(ctx.spread_secs);
        let region = if ctx.countries.is_empty() {
            ctx.owner_groups.join(", ")
        } else {
            ctx.countries.join(", ")
        };

        let mut lines = vec![
            format!(
                "**{}** · {} spread · {}",
                ctx.classification, spread, region
            ),
            format!(
                "**Framing:** {}",
                compact_field(&verdict.shared_framing, 120)
            ),
            format!("**Origin:** {}", compact_field(&verdict.likely_origin, 100)),
        ];
        if !verdict.omissions_or_counter_framing.trim().is_empty() {
            lines.push(format!(
                "**Gaps:** {}",
                compact_field(&verdict.omissions_or_counter_framing, 120)
            ));
        }
        lines.push(format!(
            "**Impact:** {}",
            compact_field(&verdict.potential_repercussions, 140)
        ));
        for market in ctx.markets.iter().take(2) {
            lines.push(format_market_line(market));
        }

        if !ctx.items.is_empty() {
            let names: Vec<&str> = ctx
                .items
                .iter()
                .take(4)
                .map(|i| i.source_name.as_str())
                .collect();
            let extra = ctx.items.len().saturating_sub(4);
            let suffix = if extra > 0 {
                format!(" (+{extra})")
            } else {
                String::new()
            };
            lines.push(format!(
                "\n**Outlets ({}):** {}{}",
                ctx.items.len(),
                names.join(", "),
                suffix
            ));
        }

        enriched.summary = lines.join("\n");
        Some(enriched)
    }

    async fn send_chat(&self, system_prompt: &str, user_content: String) -> Result<String> {
        match self
            .send_chat_with_format(
                system_prompt,
                &user_content,
                self.cfg.use_json_response_format,
            )
            .await
        {
            Ok(content) => Ok(content),
            Err(err)
                if self.cfg.use_json_response_format && err.to_string().contains("HTTP 400") =>
            {
                debug!(
                    error = %err,
                    "LLM endpoint returned HTTP 400 with response_format; retrying without response_format"
                );
                self.send_chat_with_format(system_prompt, &user_content, false)
                    .await
            }
            Err(err) => Err(err),
        }
    }

    async fn send_chat_with_format(
        &self,
        system_prompt: &str,
        user_content: &str,
        include_json_format: bool,
    ) -> Result<String> {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        if let Some(key) = &self.api_key {
            if let Ok(hv) = HeaderValue::from_str(&format!("Bearer {key}")) {
                headers.insert(AUTHORIZATION, hv);
            }
        }

        let body = ChatRequest {
            model: &self.cfg.model,
            temperature: 0.1,
            response_format: include_json_format.then_some(ResponseFormat {
                format_type: "json_object",
            }),
            messages: vec![
                ChatMessage {
                    role: "system",
                    content: system_prompt.to_string(),
                },
                ChatMessage {
                    role: "user",
                    content: user_content.to_string(),
                },
            ],
        };

        let resp = self
            .client
            .post(&self.cfg.endpoint)
            .headers(headers)
            .json(&body)
            .send()
            .await
            .context("LLM request transport error")?;

        let status = resp.status();
        if !status.is_success() {
            let err_text = resp.text().await.unwrap_or_default();
            anyhow::bail!("LLM endpoint returned HTTP {status}: {err_text}");
        }

        let parsed: ChatResponse = resp
            .json()
            .await
            .context("failed to parse OpenAI-compatible chat response JSON")?;

        parsed
            .choices
            .first()
            .map(|c| c.message.content.clone())
            .context("LLM response contained no choices")
    }

    async fn query_standard_triage(&self, alert: &AlertMessage) -> Result<TriageVerdict> {
        let user_content = format!(
            "Rule: {}\nTier: {}\nSource: {}\nTitle: {}\nSummary: {}\nURL: {}",
            alert.rule_id, alert.tier, alert.source_name, alert.title, alert.summary, alert.url
        );
        let content = self.send_chat(TRIAGE_SYSTEM_PROMPT, user_content).await?;
        parse_json_object(&content)
    }

    async fn query_sync_synthesis(&self, ctx: &SyncClusterContext) -> Result<SyncSynthesisVerdict> {
        let mut user_content = format!(
            "Detected Classification: {}\nShared Phrase: \"{}\"\nPublish Spread: {}s (clock-boundary aligned: {})\nWire Attribution Present: {}\nOrganic Trigger (USGS/Wikipedia): {}\nOwner Groups: {}\nCountries: {}\nSilent Configured Wire Domains: {}\n\nMatching Articles:\n",
            ctx.classification,
            ctx.trigger_phrase,
            ctx.spread_secs,
            ctx.boundary_aligned,
            ctx.has_wire_attribution,
            ctx.has_organic_trigger,
            ctx.owner_groups.join(", "),
            ctx.countries.join(", "),
            ctx.silent_wire_domains.join(", ")
        );
        for item in &ctx.items {
            user_content.push_str(&format!(
                "- [{} | domain={} | owner={} | published={}] {}\n  Excerpt: {}\n",
                item.source_name,
                item.domain,
                item.owner_group,
                item.published_at.to_rfc3339(),
                item.title,
                item.excerpt
            ));
        }
        if !ctx.markets.is_empty() {
            user_content.push_str("\nRelated Prediction Markets (Polymarket):\n");
            for market in &ctx.markets {
                user_content.push_str(&format!(
                    "- \"{}\" ({}): probability={:.1}%, 1h_change={:?}, 1d_change={:?}, 24h_volume=${:.0}, liquidity=${:.0}\n",
                    market.question,
                    market.outcome,
                    market.probability * 100.0,
                    market.one_hour_change,
                    market.one_day_change,
                    market.volume_24h_usd,
                    market.liquidity_usd
                ));
            }
        }

        let content = self.send_chat(SYNC_SYSTEM_PROMPT, user_content).await?;
        parse_json_object(&content)
    }

    pub async fn run(
        self,
        mut rx: mpsc::Receiver<AlertMessage>,
        tx: mpsc::Sender<AlertMessage>,
        health: Arc<HealthRegistry>,
        cancel: CancellationToken,
    ) {
        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    info!("Stage 3 LLM triage task shutting down");
                    break;
                }
                maybe_alert = rx.recv() => {
                    let Some(alert) = maybe_alert else {
                        break;
                    };
                    match self.triage(alert).await {
                        Some(approved) => {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                res = tx.send(approved) => {
                                    if res.is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                        None => {
                            health.inc_alerts_suppressed();
                        }
                    }
                }
            }
        }
    }
}

fn compact_field(raw: &str, max_chars: usize) -> String {
    let collapsed = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut chars = collapsed.chars();
    let head: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{}…", head.trim_end())
    } else {
        head
    }
}

fn strip_think_blocks(raw: &str) -> String {
    let mut result = raw.to_string();
    while let Some(start) = result.find("<think>") {
        if let Some(rel_end) = result[start..].find("</think>") {
            let end = start + rel_end + "</think>".len();
            result.replace_range(start..end, "");
        } else {
            break;
        }
    }
    result
}

fn parse_json_object<T: serde::de::DeserializeOwned>(raw: &str) -> Result<T> {
    let cleaned = strip_think_blocks(raw);
    let trimmed = cleaned.trim();
    let stripped = trimmed
        .strip_prefix("```json")
        .or_else(|| trimmed.strip_prefix("```"))
        .map(|s| s.trim().strip_suffix("```").unwrap_or(s).trim())
        .unwrap_or(trimmed);

    if let Ok(parsed) = serde_json::from_str::<T>(stripped) {
        return Ok(parsed);
    }

    // Fallback: extract outermost JSON object if the model added prose before/after JSON
    if let (Some(start), Some(end)) = (stripped.find('{'), stripped.rfind('}')) {
        if start < end {
            return serde_json::from_str::<T>(&stripped[start..=end])
                .with_context(|| format!("invalid LLM JSON response: {stripped}"));
        }
    }

    serde_json::from_str::<T>(stripped)
        .with_context(|| format!("invalid LLM JSON response: {stripped}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{AlertTier, SourceKind, SyncClassification, SyncClusterItem};
    use axum::Router;
    use axum::routing::post;
    use chrono::Utc;
    use tokio::net::TcpListener;

    fn sample_alert() -> AlertMessage {
        AlertMessage {
            dedup_key: "dk1".into(),
            rule_id: "topic:rust-sec".into(),
            tier: AlertTier::High,
            title: "Critical RustSec Advisory".into(),
            summary: "Original summary".into(),
            url: "https://rustsec.org/1".into(),
            source_name: "RustSec".into(),
            source_kind: SourceKind::Rss,
            created_at: Utc::now(),
            bypass_quiet_hours: false,
            related_urls: vec![],
            is_health_alert: false,
            sync_context: None,
        }
    }

    fn sample_sync_alert() -> AlertMessage {
        let mut alert = sample_alert();
        alert.rule_id = "sync:embargo:sweeping-digital-currency".into();
        alert.summary = "Deterministic fallback summary (no LLM)".into();
        alert.sync_context = Some(SyncClusterContext {
            trigger_phrase: "sweeping digital currency".into(),
            classification: SyncClassification::EmbargoOrPrDrop,
            spread_secs: 45,
            boundary_aligned: true,
            has_wire_attribution: false,
            has_organic_trigger: false,
            owner_groups: vec!["abc_public".into(), "bbc_public".into()],
            countries: vec!["AU".into(), "UK".into()],
            items: vec![SyncClusterItem {
                source_name: "BBC".into(),
                domain: "bbc.co.uk".into(),
                owner_group: "bbc_public".into(),
                country: Some("UK".into()),
                title: "Central bank unveils sweeping digital currency framework".into(),
                excerpt: "Strict rules proposed.".into(),
                url: "https://bbc.co.uk/1".into(),
                published_at: Utc::now(),
            }],
            covered_domains: vec!["abc.net.au".into(), "bbc.co.uk".into()],
            silent_wire_domains: vec!["aljazeera.com".into()],
            markets: vec![crate::models::MarketQuote {
                market_id: "42".into(),
                question: "Will the US pass stablecoin rules by June?".into(),
                slug: "will-the-us-pass-stablecoin-rules-by-june".into(),
                event_slug: Some("us-stablecoin-rules-by-june".into()),
                url: "https://polymarket.com/event/us-stablecoin-rules-by-june".into(),
                outcome: "Yes".into(),
                probability: 0.41,
                one_hour_change: Some(0.17),
                one_day_change: None,
                one_week_change: None,
                volume_24h_usd: 380_000.0,
                liquidity_usd: 50_000.0,
                spread: Some(0.02),
                end_date: None,
                updated_at: None,
                match_text: String::new(),
            }],
        });
        alert
    }

    #[tokio::test]
    async fn llm_gate_fails_open_when_endpoint_hangs() {
        let app = Router::new().route(
            "/v1/chat/completions",
            post(|| async {
                tokio::time::sleep(Duration::from_secs(10)).await;
                "{}"
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cfg = LlmConfig {
            enabled: true,
            endpoint: format!("http://{addr}/v1/chat/completions"),
            model: "qwen2.5:3b".into(),
            api_key: None,
            api_key_env: None,
            timeout_secs: 1,
            min_severity_to_alert: 7,
            use_json_response_format: true,
        };
        let gate = LlmTriageGate::new(cfg, "KlaxonTest/0.1").unwrap();

        let original = sample_alert();
        let res = gate
            .triage(original.clone())
            .await
            .expect("hanging LLM must fail open and return the alert");
        assert_eq!(res.title, original.title);
        assert_eq!(res.tier, original.tier);
        assert_eq!(res.summary, "Original summary");

        // Sync alert also falls back cleanly to its deterministic summary when LLM hangs
        let sync_res = gate
            .triage(sample_sync_alert())
            .await
            .expect("hanging LLM must preserve deterministic sync summary");
        assert_eq!(sync_res.summary, "Deterministic fallback summary (no LLM)");

        server.abort();
    }

    #[tokio::test]
    async fn llm_gate_enriches_sync_alert_and_falls_back_when_disabled() {
        let app = Router::new().route(
            "/sync",
            post(|| async {
                r#"{"choices":[{"message":{"content":"{\"relevant\":true,\"severity\":8,\"shared_framing\":\"Coordinated launch of digital currency safeguards\",\"likely_origin\":\"Embargoed central-bank press briefing\",\"omissions_or_counter_framing\":\"Consumer privacy concerns omitted\",\"potential_repercussions\":\"Tighter stablecoin compliance rules ahead\",\"reason\":\"High policy impact\"}"}}]}"#
            }),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        // Disabled LLM -> passes deterministic fallback untouched
        let disabled_gate = LlmTriageGate::new(LlmConfig::default(), "KlaxonTest/0.1").unwrap();
        let fallback = disabled_gate.triage(sample_sync_alert()).await.unwrap();
        assert_eq!(fallback.summary, "Deterministic fallback summary (no LLM)");

        // Enabled LLM -> replaces summary with structured framing & repercussions synthesis
        let enabled_gate = LlmTriageGate::new(
            LlmConfig {
                enabled: true,
                endpoint: format!("http://{addr}/sync"),
                model: "qwen2.5:3b".into(),
                timeout_secs: 5,
                min_severity_to_alert: 7,
                ..LlmConfig::default()
            },
            "KlaxonTest/0.1",
        )
        .unwrap();

        let enriched = enabled_gate.triage(sample_sync_alert()).await.unwrap();
        assert!(enriched.summary.contains("**Framing:**"));
        assert!(
            enriched
                .summary
                .contains("Embargoed central-bank press briefing")
        );
        assert!(
            enriched
                .summary
                .contains("**Impact:** Tighter stablecoin compliance rules ahead")
        );
        assert!(enriched.summary.contains("**Market:**"));
        assert!(enriched.summary.len() < 750);

        server.abort();
    }

    #[tokio::test]
    async fn llm_gate_enriches_relevant_and_suppresses_low_severity() {
        let app = Router::new()
            .route(
                "/approve",
                post(|| async {
                    r#"{"choices":[{"message":{"content":"{\"relevant\":true,\"severity\":9,\"summary\":\"Confirmed critical vulnerability in cargo crate.\",\"reason\":\"High impact\"}"}}]}"#
                }),
            )
            .route(
                "/suppress",
                post(|| async {
                    r#"{"choices":[{"message":{"content":"{\"relevant\":false,\"severity\":2,\"summary\":\"Promotional blog post.\",\"reason\":\"Not urgent\"}"}}]}"#
                }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let gate_approve = LlmTriageGate::new(
            LlmConfig {
                enabled: true,
                endpoint: format!("http://{addr}/approve"),
                model: "test".into(),
                timeout_secs: 5,
                min_severity_to_alert: 7,
                ..LlmConfig::default()
            },
            "KlaxonTest/0.1",
        )
        .unwrap();

        let approved = gate_approve.triage(sample_alert()).await.unwrap();
        assert_eq!(
            approved.summary,
            "Confirmed critical vulnerability in cargo crate."
        );

        let gate_suppress = LlmTriageGate::new(
            LlmConfig {
                enabled: true,
                endpoint: format!("http://{addr}/suppress"),
                model: "test".into(),
                timeout_secs: 5,
                min_severity_to_alert: 7,
                ..LlmConfig::default()
            },
            "KlaxonTest/0.1",
        )
        .unwrap();

        assert!(gate_suppress.triage(sample_alert()).await.is_none());
        server.abort();
    }

    #[tokio::test]
    async fn llm_gate_strips_think_blocks_and_retries_without_response_format_on_400() {
        use axum::http::StatusCode;
        use axum::response::IntoResponse;

        let app = Router::new().route(
            "/v1/chat/completions",
            post(|body: String| async move {
                if body.contains("response_format") {
                    return (
                        StatusCode::BAD_REQUEST,
                        r#"{"error":"response_format not supported by upstream provider"}"#,
                    )
                        .into_response();
                }
                (
                    StatusCode::OK,
                    r#"{"choices":[{"message":{"content":"<think>Analyzing framing across outlets...</think>\n```json\n{\"relevant\":true,\"severity\":8,\"shared_framing\":\"Synchronized policy framing\",\"likely_origin\":\"Embargoed briefing\",\"omissions_or_counter_framing\":\"Independent critics omitted\",\"potential_repercussions\":\"Likely regulatory bill next week\",\"reason\":\"High signal\"}\n```"}}]}"#,
                )
                    .into_response()
            }),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let gate = LlmTriageGate::new(
            LlmConfig {
                enabled: true,
                endpoint: format!("http://{addr}/v1/chat/completions"),
                model: "deepseek/deepseek-v4.1-flash:free".into(),
                timeout_secs: 5,
                min_severity_to_alert: 5,
                use_json_response_format: true,
                ..LlmConfig::default()
            },
            "KlaxonTest/0.1",
        )
        .unwrap();

        let enriched = gate.triage(sample_sync_alert()).await.unwrap();
        assert!(enriched.summary.contains("Synchronized policy framing"));
        assert!(
            enriched
                .summary
                .contains("Likely regulatory bill next week")
        );
        server.abort();
    }
}
