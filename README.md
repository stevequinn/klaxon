# Klaxon

A lightweight, self-hosted Rust daemon for real-time event monitoring, world-news corroboration, and synchronized narrative detection — built to run 24/7 on low-power hardware at **$0 recurring cost**.

## Features

* **Zero-Cost Ingestion:**
  * Conditional RSS / Atom / JSON Feed polling (`ETag` / `Last-Modified` / `304 Not Modified`)
  * Bluesky Jetstream v2 (`xrpc.v1.json`) with cursor resume (`curated_dids` or `full_stream` modes)
  * Wikimedia EventStreams SSE edit-burst seismograph (human main-namespace edits)
  * USGS Earthquake GeoJSON hard-event feeds (global magnitude/significance + regional radius triggers)
  * Polymarket Gamma API prediction-market context (liquid non-sports markets, read-only, no API key)
* **Filtering & Detection:**
  * URL canonicalization, SHA-256 exact dedup (SQLite WAL), and 24-hour SimHash/Jaccard near-dedup
  * Case-insensitive `aho-corasick` personal topic rules (`any`, `must`, `exclude`, `title_only`, per-topic cooldowns, multi-topic coalescing)
  * Cross-source world-event corroboration (≥3 distinct domains within sliding window)
  * **Narrative Synchronization & Framing Detector** (tracks verbatim framing phrases, publish timing spread, clock-boundary alignment, ownership blocs, and silent wire outlets), enriched with matched Polymarket odds, recent repricing, and 24h volume
  * Optional OpenAI-compatible Stage 3 LLM triage & synthesis (e.g., Ollama, Groq, OpenRouter) with automatic fail-open deterministic fallback
* **Delivery & Operations:**
  * `ntfy` (Markdown + tappable `X-Actions` links), `Telegram`, and `stdout` (`--dry-run`) notifiers
  * Local timezone quiet hours, dual-bucket rate limiter, and dead-man's-switch watchdog
  * Built-in HTTP server: `/healthz`, `/metrics`, and `/events` (live SSE)

## How Alert Decisions Work

Every incoming item passes through a bounded, four-stage pipeline before a push notification is ever sent:

```mermaid
flowchart TD
    subgraph Ingest["1. Ingestion (Zero-Cost Public Streams)"]
        RSS["RSS / Atom Feeds\n(ETag / 304 conditional)"]
        BSKY["Bluesky Jetstream v2\n(Curated DIDs or keyword filter)"]
        USGS["USGS Earthquakes\n(M6.5+ / sig 600+ / regional)"]
        WIKI["Wikimedia SSE\n(Human main-article edits only)"]
        PM["Polymarket Gamma API\n(Top liquid non-sports markets)"]
    end

    subgraph Stage1["2. Stage 1 - Normalization & Deduplication"]
        NORM["Canonicalize URL & strip tracking params\nStrip HTML, extract entities"]
        EXACT{"Already seen in\nSQLite seen_events?"}
        DROP_EXACT["Drop exact duplicate"]
        NEAR{"Near-duplicate headline\nin last 24h?\n(SimHash <= 4 / Jaccard >= 0.72)"}
    end

    subgraph Stage2["3. Stage 2 - Detection Branches"]
        HARD{"Hard Event?\n(e.g. USGS quake)"}
        TOPIC["Branch A: Personal Topics\n(Skipped for near-duplicates)\nAho-Corasick any/must/exclude\n+ per-topic cooldown\n+ coalesce multi-topic matches"]
        WORLD["Branch B1: World-Event Corroboration\n(world_wire feeds)\n>= 3 distinct domains on same entity\nwithin window + cluster cooldown"]
        SYNC["Branch B2: Narrative Synchronization\nFresh publish window + 3/4-gram framing\n>= 3 distinct owner groups + story coherence\n+ matched Polymarket odds / repricing context\nClassify: Embargo / Framing / Network / Wire"]
        SEISMO["Branch B3: Wikipedia Seismograph\n>= 6 unique editors + recent wire match -> Urgent\n>= 14 unique editors standalone -> High"]
    end

    subgraph Stage3["4. Stage 3 - Optional LLM Gate (Fail-Open)"]
        LLM_ON{"LLM enabled?"}
        LLM_CALL["Call OpenAI-compatible API\n(Ollama / Groq / OpenRouter)\nStrict timeout"]
        LLM_OK{"Valid JSON &\nrelevant &\nseverity >= threshold?"}
        LLM_DROP["Suppress low-signal alert"]
        LLM_FALLBACK["Timeout / Error ->\nKeep deterministic Stage 2 brief"]
    end

    subgraph Dispatch["5. Dispatch & Safety Guardrails"]
        QUIET["Quiet Hours Policy\nDowngrade Normal -> Low\n(Urgent / bypass_quiet_hours fire immediately)"]
        RATE{"Within dual-bucket\nrate limit?\n(10 normal / 5 urgent per 10m)"}
        DROP_RATE["Suppress (circuit breaker)"]
        SEND["Deliver via ntfy / Telegram / stdout\nSave audit row to SQLite alerts_sent\nBroadcast to /events SSE"]
    end

    RSS --> NORM
    BSKY --> NORM
    USGS --> NORM
    WIKI --> SEISMO
    PM -. "matches related markets\n(odds, 1h/1d change, volume)" .-> SYNC

    NORM --> EXACT
    EXACT -- Yes --> DROP_EXACT
    EXACT -- No --> NEAR

    NEAR -- Unique --> HARD
    NEAR -- Near-dup --> WORLD
    NEAR -- Near-dup --> SYNC

    HARD -- Yes --> LLM_ON
    HARD -- No --> TOPIC
    HARD -- No --> WORLD
    HARD -- No --> SYNC

    TOPIC -- Match --> LLM_ON
    WORLD -- Corroborated --> LLM_ON
    SYNC -- "Matched (wire & single-owner suppressed by default)" --> LLM_ON
    SEISMO -- Burst --> LLM_ON

    LLM_ON -- No --> QUIET
    LLM_ON -- Yes --> LLM_CALL
    LLM_CALL -- Error / Timeout --> LLM_FALLBACK --> QUIET
    LLM_CALL -- Response --> LLM_OK
    LLM_OK -- No --> LLM_DROP
    LLM_OK -- Yes --> QUIET

    QUIET --> RATE
    RATE -- No --> DROP_RATE
    RATE -- Yes --> SEND
```

### Decision Summary

1. **Exact & Near Deduplication:** Tracking parameters (`utm_*`, `fbclid`, `traffic_source`, `ns_*`, etc.) are stripped before SHA-256 hashing. Exact URL duplicates are dropped immediately. Near-duplicate headlines (via 64-bit SimHash / token Jaccard over a 24-hour rolling cache) skip personal topic alerts so syndicated copies never double-ping you, while still feeding cross-source corroboration and narrative-sync detection.
2. **Independent Detection Rules:** Any enabled branch can produce a candidate alert:
   * **Personal Topics:** Matches your `[[topics]]` keyword rules with per-topic cooldowns, coalescing an article that hits multiple topics into a single alert.
   * **World-Event Corroboration:** Fires an `Urgent` alert when ≥3 distinct wire domains report on the same entity within the corroboration window.
   * **Narrative Synchronization:** Watches fresh articles (rejecting stale RSS backfill) for shared non-boilerplate 3–4 word framing phrases across **≥3 distinct `owner_group`s** with minimum story coherence — filtering out routine wire syndication and single-owner CMS cross-posting by default. When `[ingesters.polymarket] enabled = true`, related liquid prediction markets are matched by token overlap (with direction-conflict rejection) and a compact odds/repricing line is attached to the alert and LLM prompt, plus a tappable Polymarket action button.
   * **Wikipedia Seismograph & USGS:** Fires on human Wikipedia edit surges or major earthquakes.
3. **Optional LLM Triage (Fail-Open):** If `[llm] enabled = true`, Stage 2 survivors are scored for relevance/severity and synthesized into a compact mobile brief. If the LLM times out, is rate-limited, or errors, Klaxon automatically falls back to the deterministic Stage 2 summary.
4. **Quiet Hours & Rate Limiting:** During local quiet hours, `Normal` alerts downgrade to silent `Low` while `Urgent` (or `bypass_quiet_hours = true`) alerts pass through. A dual-bucket circuit breaker caps outbound bursts before delivery to `ntfy`, `Telegram`, `stdout`, SQLite `alerts_sent`, and `/events` SSE.

## Quick Start

Requires Rust **1.85+** (Edition 2024).

```bash
# 1. Build release binary
cargo build --release

# 2. Copy and edit configuration
cp config.example.toml config.toml
# Set your ntfy topic, user_agent, feeds, and optional LLM settings

# 3. Validate config
./target/release/klaxon validate --config config.toml

# 4. Test notifications (and optional LLM)
./target/release/klaxon test-notify --config config.toml --tier normal
./target/release/klaxon test-llm --config config.toml

# 5. Run (use --dry-run to print alerts to stdout)
./target/release/klaxon run --config config.toml --dry-run
./target/release/klaxon run --config config.toml
```

## Ops Endpoints

When `[server] enabled = true` (default `127.0.0.1:8080`):

```bash
curl http://127.0.0.1:8080/healthz   # DB health + per-source heartbeats & error counts
curl http://127.0.0.1:8080/metrics   # Counters + bounded channel depths
curl -N http://127.0.0.1:8080/events # Live SSE stream of dispatched alerts
```

## Docker

Update `config.toml` with `general.db_path = "/data/klaxon.db"` and `server.bind = "0.0.0.0:8080"`, then:

```bash
# Klaxon only
docker compose up -d --build

# Klaxon + self-hosted ntfy on http://127.0.0.1:8090
docker compose --profile self-hosted-ntfy up -d --build
```

## Development

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```
