# Klaxon — Zero-Cost Real-Time Event & World News Alerting Engine

## 1. Objective & Hard Constraints

Build **Klaxon**, a lightweight, self-hosted Rust daemon that ingests real-time public streams and feeds, filters out noise and syndication duplicates, detects both **user-defined topic matches** and **corroborated major world events**, and dispatches near-instant push notifications.

### Non-Negotiable Constraints

* **$0 Recurring Cost:** Every default ingester, storage layer, filter, and notifier must operate on free, unauthenticated (or free-tier personal) public endpoints and open-source infrastructure. No paid news APIs or paid LLM APIs required.
* **Single Binary + Minimal Footprint:** Target a single Rust binary backed by embedded SQLite (WAL mode), capable of running 24/7 on a low-power host (Raspberry Pi, home server, or small container) using `<100 MB` RAM.
* **Backpressure & Resilience:** All internal pipeline stages must communicate over **bounded** `tokio::sync::mpsc` channels. No unbounded queues, no `.unwrap()` / `.expect()` on runtime network or parsing paths, and graceful shutdown via cancellation tokens on `SIGINT`/`SIGTERM`.
* **Signal Over Noise:** Never trust a publisher's "BREAKING" tag. Urgent global alerts must require multi-source corroboration, a verified physical-event feed, or a human Wikipedia edit-burst anomaly.

---

## 2. High-Level Architecture

```text
┌─────────────────────────── INGESTERS (Async Tasks) ───────────────────────────┐
│  [RSS/Atom Poller]  [Bluesky Jetstream v2]  [Wikimedia SSE]  [USGS GeoJSON]   │
└──────────────┬─────────────────┬───────────────────┬────────────────┬─────────┘
               └─────────────────┴─────────┬─────────┴────────────────┘
                                           ▼  bounded mpsc (cap: 1024)
┌────────────────────────────── PIPELINE STAGE 1 ───────────────────────────────┐
│  Normalize URL/Text ──► Exact Dedup (SQLite) ──► Near-Dedup (SimHash/Jaccard) │
└──────────────────────────────────────────┬────────────────────────────────────┘
                                           ▼  bounded mpsc (cap: 512)
┌────────────────────────────── PIPELINE STAGE 2 ───────────────────────────────┐
│  Branch A: Personal Topic Matcher (aho-corasick + blocklists + cooldowns)     │
│  Branch B: World Event Engine (Cross-Source Corroboration + Wiki Seismograph) │
│  Branch C: Hard-Event Rules (e.g., USGS M6.5+ / Significant Quakes)           │
└──────────────────────────────────────────┬────────────────────────────────────┘
                                           ▼  bounded mpsc (cap: 128)
┌──────────────────── PIPELINE STAGE 3 (Optional, Pluggable) ───────────────────┐
│  Local/Free LLM Triage Gate (OpenAI-compatible endpoint, e.g., Ollama)        │
│  Strict timeout (8s) + deterministic fallback on error/timeout                │
└──────────────────────────────────────────┬────────────────────────────────────┘
                                           ▼  bounded mpsc (cap: 128)
┌─────────────────────────── DISPATCH & OPS LAYER ──────────────────────────────┐
│  Quiet-Hours & Rate Limiter ──► Notifiers (ntfy / Telegram / Stdout)          │
│  Watchdog (Dead-Man's Switch)   Axum HTTP (/healthz, /metrics, /events SSE)   │
└───────────────────────────────────────────────────────────────────────────────┘

```

---

## 3. Tech Stack & Crate Selection

* **Language:** Rust (Edition 2024, MSRV 1.85+ to support modern async crates such as `tokio-tungstenite` 0.30+).
* **Async Runtime:** `tokio` (`full` or selective features: `rt-multi-thread`, `macros`, `sync`, `time`, `signal`) + `tokio-util` (`CancellationToken`, `TaskTracker`).
* **HTTP & Streaming:**
* `reqwest` (with `rustls-tls`, `json`, `gzip`, `brotli`).
* `tokio-tungstenite` (with `rustls-tls-webpki-roots` or `rustls-tls-native-roots` for `wss://`).
* `reqwest-eventsource` (wraps `eventsource-stream` with automatic SSE retry handling).
* `feed-rs` for unified RSS 1.0/2.0, Atom, and JSON Feed parsing.


* **Matching & Text Processing:** `aho-corasick`, `regex`, `url`, `sha2`, `unicode-normalization`.
* **Storage:** `sqlx` with `sqlite` (WAL mode, embedded compile-time or runtime migrations).
* **Ops, CLI & Config:** `clap` (derive), `serde`, `serde_json`, `toml`, `chrono`, `tracing`, `tracing-subscriber`, `axum` (optional lightweight status/SSE UI).

---

## 4. Zero-Cost Ingestion Specifications

Each ingester runs as an independent supervised `tokio` task with exponential backoff + jitter on disconnect/failure and updates a shared per-source `last_seen_at` heartbeat timestamp.

### 4.1 Conditional RSS / Atom Poller (`ingest::rss`)

* **Purpose:** Primary backbone for personal interests (blogs, security advisories, regulatory feeds, niche news) and primary wire/broadcaster headlines (e.g., BBC, ABC, Al Jazeera, Reuters/AP syndications, GDACS).
* **Behavior:**
* Poll each feed on its configured `interval_secs` (default `60s`, randomized startup jitter `0..15s`).
* Persist `etag` and `last_modified` per feed URL in SQLite (`feed_state`); send `If-None-Match` and `If-Modified-Since` headers on every request and short-circuit on `304 Not Modified`.
* Respect `Retry-After` on `429`/`503`. Apply per-feed exponential backoff (cap at `15 min`) on consecutive errors.
* Tag each feed with `role = "interest" | "world_wire"` and `domain` (extracted host) for corroboration scoring.



### 4.2 Bluesky Jetstream v2 (`ingest::jetstream`)

* **Purpose:** Sub-second public social stream for breaking reports from curated journalists/accounts or keyword matching, completely free with no authentication required for the live tail.
* **Endpoint (Jetstream v2):**
`wss://jetstream.us-east.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents` (fallback: `wss://jetstream.us-west.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents`).
* **Protocol Details:**
* Negotiate WebSocket subprotocol `xrpc.v1.json`.
* Query parameters: `collections=app.bsky.feed.post&kinds=commit` plus optional `dids=<did>` parameters (enforce client-side cap of `<= 100` collections and `<= 10,000` DIDs to avoid upgrade rejection).
* **Resume & Idempotency:** Persist the latest processed `seq` integer in SQLite (`stream_cursors`) every 5 seconds or 500 events. On reconnect, pass `?cursor=<last_seq>`. Because cursor replay is inclusive and at-least-once, key deduplication on each post's `at://` URI.
* Only process `create` operations on `app.bsky.feed.post`; ignore deletes/updates unless needed.
* Support two operating modes in config:
1. `curated_dids` (recommended default — low bandwidth, high signal).
2. `full_stream` (no `dids` filter — runs local `aho-corasick` matching directly in the ingester before pushing matches to Stage 1 to avoid saturating downstream channels).





### 4.3 Wikimedia EventStreams SSE (`ingest::wikimedia`)

* **Purpose:** Real-time global "seismograph" detecting breaking world events via sudden surges of unique human Wikipedia editors.
* **Endpoint:** `[https://stream.wikimedia.org/v2/stream/recentchange](https://stream.wikimedia.org/v2/stream/recentchange)`.
* **Mandatory Policy Compliance:** Must send a descriptive `User-Agent` header containing app name, version, and contact URL/email (e.g., `Klaxon/0.1 ([https://example.local/klaxon](https://example.local/klaxon); contact@example.com)`), otherwise Wikimedia may return HTTP 403 or block the client.
* **Pre-Filter (in ingester):** Drop any event where:
* `wiki != "enwiki"` (configurable list)
* `type != "edit"`
* `bot == true`
* `namespace != 0` (main article namespace only)
* `title` matches a configurable `ignored_titles` regex list (e.g., `^Deaths in \d{4}$`, `^Portal:Current events`).


* Emit lightweight `WikiEditEvent { title, user, timestamp, comment, revision_url }` directly to the Wikipedia Seismograph module.

### 4.4 Structured Hard-Event Feeds (`ingest::usgs`)

* **Purpose:** High-precision alerts for major physical disasters with near-zero false positives.
* **Endpoints (updated every minute, GeoJSON):**
* `[https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/significant_hour.geojson](https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/significant_hour.geojson)`
* `[https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/4.5_hour.geojson](https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/4.5_hour.geojson)`


* **Behavior:** Poll every `60s` with conditional headers. Emit alerts when `mag >= min_magnitude` (default `6.5` globally, or lower within an optional configurable lat/lon bounding box/radius) or when `sig >= min_significance` (default `600`).

---

## 5. Core Data Model & SQLite Schema

### 5.1 Canonical Rust Types

```rust
pub enum SourceKind {
    Rss,
    Jetstream,
    WikimediaBurst,
    Usgs,
}

pub enum AlertTier {
    /// Quiet / low-priority digest item (ntfy priority 2)
    Low = 2,
    /// Confirmed personal interest match (ntfy priority 3)
    Normal = 3,
    /// High-priority topic or developing event (ntfy priority 4)
    High = 4,
    /// Corroborated major world event or severe hazard (ntfy priority 5)
    Urgent = 5,
}

pub struct NormalizedEvent {
    pub dedup_key: String,         // SHA-256 of canonical URL or at:// URI
    pub source_kind: SourceKind,
    pub source_name: String,       // e.g. "BBC World", "bsky:did:plc:..."
    pub source_domain: String,     // e.g. "bbc.co.uk" (used for corroboration)
    pub is_world_wire: bool,
    pub title: String,
    pub body: String,              // Plain text excerpt, HTML stripped, max 1000 chars
    pub url: String,
    pub published_at: DateTime<Utc>,
    pub ingested_at: DateTime<Utc>,
    pub simhash: u64,              // 64-bit SimHash of normalized title
    pub entities: Vec<String>,     // Extracted proper-noun / keyphrase tokens
}

```

### 5.2 SQLite Schema (`migrations/0001_init.sql`)

Configure SQLite on startup with `PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA busy_timeout = 5000;`.

```sql
CREATE TABLE IF NOT EXISTS seen_events (
    dedup_key     TEXT PRIMARY KEY,
    simhash       INTEGER NOT NULL,
    source_domain TEXT NOT NULL,
    title         TEXT NOT NULL,
    first_seen_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_seen_first_seen ON seen_events(first_seen_at);

CREATE TABLE IF NOT EXISTS feed_state (
    feed_url       TEXT PRIMARY KEY,
    etag           TEXT,
    last_modified  TEXT,
    last_ok_at     INTEGER,
    error_count    INTEGER NOT NULL DEFAULT 0,
    next_poll_at   INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS stream_cursors (
    stream_name TEXT PRIMARY KEY,
    cursor_val  TEXT NOT NULL,
    updated_at  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS alerts_sent (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    dedup_key     TEXT NOT NULL,
    rule_id       TEXT NOT NULL,
    tier          INTEGER NOT NULL,
    title         TEXT NOT NULL,
    summary       TEXT NOT NULL,
    url           TEXT NOT NULL,
    sent_at       INTEGER NOT NULL,
    delivery_ok   INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_alerts_rule_sent ON alerts_sent(rule_id, sent_at);

```

* **Retention Job:** Run a background cleanup task every 6 hours deleting `seen_events` older than 7 days and `alerts_sent` older than 90 days.

---

## 6. Filtering, Deduplication & Detection Engine

### 6.1 Stage 1 — Canonicalization & Deduplication

1. **URL Normalization:** Parse with `url::Url`, lowercase host, strip tracking query params (`utm_*`, `fbclid`, `gclid`, `ref`, `mc_*`), strip URL fragment, remove trailing slash. Hash with SHA-256 -> `dedup_key`.
2. **Exact Check:** If `dedup_key` exists in `seen_events`, drop immediately.
3. **Near-Duplicate Check (Anti-Syndication):**
* Normalize title (lowercase, strip punctuation and leading prefixes like `BREAKING:`, `LIVE:`, `UPDATE:`).
* Compute a 64-bit **SimHash** over word 2-grams (or token Jaccard similarity as fallback for short titles `<6` words).
* Compare against an in-memory rolling ring buffer of the last 24 hours of titles (rehydrated from `seen_events` on startup).
* If Hamming distance `<= 4` (or Jaccard `>= 0.72`):
* **Do not** trigger a duplicate personal-topic alert.
* **Do** still pass `(source_domain, entities, published_at)` to the World-Event Corroboration Tracker so syndicated/independent reporting from distinct domains still counts toward corroboration.





### 6.2 Stage 2A — Personal Interest Matcher

* Compile all topic rules on startup into case-insensitive `aho-corasick::AhoCorasick` automatons.
* Each `[[topics]]` rule supports:
* `id`: unique slug
* `any_keywords`: match if any phrase appears in `title` or `body`
* `must_keywords`: optional list; all must appear (useful for disambiguating common words)
* `exclude_keywords`: drop if any phrase appears
* `title_only`: `bool` (default `false`; set `true` for noisy keywords)
* `sources`: optional allowlist of source names
* `tier`: `Low | Normal | High | Urgent`
* `cooldown_secs`: minimum seconds between alerts for the same topic (default `300`)



### 6.3 Stage 2B — World-Event Anomaly & Corroboration Engine

Two complementary, zero-cost signals run continuously in memory:

1. **Cross-Source Wire Corroboration:**
* Applies to items with `is_world_wire == true` (configured major news RSS feeds + curated journalist Bluesky DIDs).
* Extract lightweight entity tokens from `title` (capitalized word sequences and uppercase acronyms `>= 2` chars, excluding sentence-initial stopwords and outlet names).
* Maintain a sliding window (`corroboration_window_secs`, default `900s` / 15 min) mapping `entity_token -> HashSet<source_domain>` plus recent matching items.
* When an entity cluster hits `>= min_distinct_domains` (default `3`), emit a **World Event Candidate** (`tier = Urgent`), attaching links from the corroborating sources, and set a `cluster_cooldown_secs` (default `3600s`) so the same developing story doesn't spam every minute unless a major escalation occurs.


2. **Wikipedia Edit-Burst Seismograph:**
* Maintain a sliding window (`wiki_window_secs`, default `300s` / 5 min) per article `title -> HashSet<username>`.
* **Trigger thresholds:**
* *Corroborated Burst:* `>= 6` unique non-bot editors in 5 minutes **AND** article title tokens match at least 1 recent wire/social item in the last 30 minutes -> emit `tier = Urgent`.
* *Standalone Extreme Burst:* `>= 14` unique non-bot editors in 5 minutes -> emit `tier = High` (or `Urgent` if configured) with direct link to `[https://en.wikipedia.org/wiki/](https://en.wikipedia.org/wiki/)<Title>` and recent edit summaries.


* Apply a per-article cooldown of `3600s` after firing.



### 6.4 Stage 3 — Optional Free/Local LLM Triage Gate

* Disabled by default (`llm.enabled = false`) so the core binary works with zero external AI dependencies.
* When enabled, accepts any OpenAI-compatible chat completions URL (e.g., local Ollama `[http://127.0.0.1:11434/v1/chat/completions](http://127.0.0.1:11434/v1/chat/completions)` or `llama-server`).
* Only invoked on Stage 2 **survivors** (typically `<50` items/day).
* Enforces a strict `8s` timeout and requests structured JSON:
```json
{
  "relevant": true,
  "severity": 8,
  "summary": "One concise factual sentence explaining what happened.",
  "reason": "Short justification for the score."
}

```


* **Fail-Open Safety:** If the local LLM times out, is offline, or returns invalid JSON, log a warning and pass the event through using its deterministic Stage 2 tier so critical alerts are never silently swallowed.

---

## 7. Alert Delivery, Quiet Hours & Watchdog

### 7.1 Notifier Trait (`notify::Notifier`)

```rust
#[async_trait]
pub trait Notifier: Send + Sync {
    fn name(&self) -> &'static str;
    async fn send(&self, alert: &AlertMessage) -> anyhow::Result<()>;
}

```

* **`ntfy` Notifier (Primary, Free):**
* Works with public `[https://ntfy.sh/](https://ntfy.sh/)<hard-to-guess-topic>` or a self-hosted `ntfy` container.
* Sends HTTP `POST` to `{base_url}/{topic}` with optional `Authorization: Bearer <token>` header.
* Maps `AlertTier` directly to `X-Priority` (`2`–`5` / `urgent`), sets `X-Title` (UTF-8 safe / sanitized), `X-Tags` (e.g. `rotating_light,earth_americas` for Urgent, `newspaper` for Normal), and `X-Click` to the primary article URL.


* **`Telegram` Notifier (Optional, Free):**
* Calls `[https://api.telegram.org/bot](https://api.telegram.org/bot)<token>/sendMessage` with `parse_mode = "HTML"` and `disable_notification = (tier == Low)`.


* **`Stdout` Notifier:** Prints formatted alerts to stdout for `--dry-run` and local development.

### 7.2 Quiet Hours & Global Rate Limiting

* Configurable local timezone + quiet window (e.g., `23:00`–`07:00`).
* During quiet hours, `Low` and `Normal` alerts are downgraded to `Low` (silent) or deferred, while `Urgent` alerts (and topics with `bypass_quiet_hours = true`) fire immediately.
* Global circuit breaker: cap outbound alerts to e.g. `10` per `10 minutes` (except `Urgent`, which gets its own bucket of `5` per `10 minutes`) to protect against misconfigured regexes or sudden feed floods.

### 7.3 Dead-Man's-Switch Watchdog & Ops HTTP

* Every `60s`, a watchdog task checks `last_seen_at` for each enabled ingester. If a streaming source (Jetstream / Wikimedia) emits zero events for `> 15 min`, or all RSS polls fail for `> 30 min`, send a single `Low`-priority health alert (with a `6h` cooldown) so silent failures are caught.
* Optional lightweight `axum` server bound to `127.0.0.1:8080` (configurable):
* `GET /healthz` — JSON status of DB + each ingester's `last_seen_at` and error count.
* `GET /metrics` — JSON counters (`events_ingested`, `events_deduped`, `alerts_sent`, channel depths).
* `GET /events` — Live SSE stream of matched alerts for a browser tab or terminal tail.



---

## 8. Configuration Schema (`config.toml`)

```toml
[general]
db_path = "./data/klaxon.db"
timezone = "Australia/Melbourne"
quiet_hours_start = "23:00"
quiet_hours_end = "07:00"
user_agent = "Klaxon/0.1 (https://github.com/yourname/klaxon; you@example.com)"

[server]
enabled = true
bind = "127.0.0.1:8080"

[notifiers.ntfy]
enabled = true
base_url = "https://ntfy.sh"
topic = "klaxon-replace-with-random-secret-topic"
# token = "tk_optional_for_self_hosted"

[notifiers.telegram]
enabled = false
bot_token_env = "KLAXON_TELEGRAM_TOKEN"
chat_id = ""

[ingesters.jetstream]
enabled = true
endpoint = "wss://jetstream.us-east.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents"
mode = "curated_dids" # or "full_stream"
dids = [
  # Add journalist / official account DIDs (did:plc:...)
]

[ingesters.wikimedia]
enabled = true
endpoint = "https://stream.wikimedia.org/v2/stream/recentchange"
wikis = ["enwiki"]
window_secs = 300
corroborated_unique_editors = 6
standalone_unique_editors = 14
ignored_title_patterns = ["^Deaths in \\d{4}$", "^Portal:", "^List of "]

[ingesters.usgs]
enabled = true
interval_secs = 60
min_magnitude = 6.5
min_significance = 600

[world_events]
corroboration_window_secs = 900
min_distinct_domains = 3
cluster_cooldown_secs = 3600

[llm]
enabled = false
endpoint = "http://127.0.0.1:11434/v1/chat/completions"
model = "qwen2.5:3b"
timeout_secs = 8
min_severity_to_alert = 7

[[feeds]]
name = "BBC World"
url = "https://feeds.bbci.co.uk/news/world/rss.xml"
interval_secs = 60
role = "world_wire"

[[feeds]]
name = "Al Jazeera"
url = "https://www.aljazeera.com/xml/rss/all.xml"
interval_secs = 60
role = "world_wire"

[[feeds]]
name = "ABC News Top Stories"
url = "https://www.abc.net.au/news/feed/2942460/rss.xml"
interval_secs = 60
role = "world_wire"

[[topics]]
id = "rust-security"
any_keywords = ["rustsec", "cargo vulnerability", "critical cve rust"]
exclude_keywords = ["hiring", "job"]
tier = "Normal"
cooldown_secs = 600
bypass_quiet_hours = false

```

---

## 9. CLI & Project Structure

### CLI Subcommands (`clap`)

* `klaxon run --config config.toml [--dry-run]` — Run the full daemon (`--dry-run` routes all alerts to stdout instead of external notifiers).
* `klaxon validate --config config.toml` — Parse config, verify regexes/automatons, check DID count limits (`<= 10,000`), and exit non-zero on error.
* `klaxon test-notify --config config.toml --tier normal` — Dispatch a test notification through all enabled notifiers.

### Repository Layout

```text
klaxon/
├── Cargo.toml
├── Dockerfile               # Multi-stage rust builder -> distroless/debian-slim runtime
├── docker-compose.yml       # Klaxon + optional self-hosted ntfy service
├── config.example.toml
├── migrations/
│   └── 0001_init.sql
└── src/
    ├── main.rs
    ├── config.rs
    ├── models.rs
    ├── store.rs             # SQLite WAL pool, migrations, retention
    ├── health.rs            # Heartbeats, watchdog, metrics
    ├── web.rs               # Optional axum /healthz, /metrics, /events SSE
    ├── ingest/
    │   ├── mod.rs
    │   ├── rss.rs
    │   ├── jetstream.rs
    │   ├── wikimedia.rs
    │   └── usgs.rs
    ├── pipeline/
    │   ├── mod.rs
    │   ├── dedup.rs         # URL normalization, SimHash, Jaccard
    │   ├── topics.rs        # aho-corasick matcher + cooldowns
    │   ├── world.rs         # Cross-source corroboration + Wiki seismograph
    │   └── llm.rs           # Optional OpenAI-compatible triage client
    └── notify/
        ├── mod.rs
        ├── ntfy.rs
        ├── telegram.rs
        └── stdout.rs

```

---

## 10. Phased Implementation Plan & Acceptance Criteria

Execute sequentially. After each phase, run `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test`.

### Phase 1 — Foundation, Storage & Delivery

* Scaffold Cargo project, `config.rs`, `models.rs`, `store.rs` (SQLite WAL + migrations), `notify::ntfy`, `notify::stdout`, and CLI (`validate`, `test-notify`, `run`).
* **Acceptance:** `klaxon validate` rejects invalid configs; `klaxon test-notify` sends a verified `ntfy` HTTP POST (tested against a local `wiremock` / `axum` mock server).

### Phase 2 — RSS, USGS & Personal Topic Pipeline

* Implement `ingest::rss` (with `ETag`/`Last-Modified` persistence and `304` handling), `ingest::usgs`, `pipeline::dedup` (URL canonicalizer + SimHash/Jaccard), and `pipeline::topics` (`aho-corasick` + `must`/`exclude` + cooldowns).
* **Acceptance:** Unit tests verify: (a) tracking params are stripped before hashing, (b) near-duplicate syndicated headlines only alert once, (c) topic cooldowns suppress repeated alerts within the window, and (d) `304 Not Modified` updates `last_ok_at` without re-parsing.

### Phase 3 — World-Event Corroboration & Wikimedia Seismograph

* Implement `ingest::wikimedia` (with mandatory `User-Agent`, bot/namespace filtering, reconnect backoff) and `pipeline::world` (entity extractor, cross-source sliding window, Wikipedia unique-editor burst detector).
* **Acceptance:** Replay fixture tests prove: (a) 2 domains mentioning the same entity do *not* trigger an Urgent alert, (b) 3 distinct domains within 15 minutes *do* trigger exactly one Urgent alert, (c) bot edits and duplicate edits by the same user never trigger the Wikimedia burst detector, and (d) `>= 14` distinct human editors within 5 minutes trigger an alert.

### Phase 4 — Bluesky Jetstream v2 Streamer

* Implement `ingest::jetstream` with `xrpc.v1.json` subprotocol, `collections` + `dids` + `kinds=commit` filtering, `seq` cursor persistence in `stream_cursors`, reconnect with `?cursor=`, and `at://` URI idempotency.
* **Acceptance:** Mock WebSocket test verifies clean parsing of v2 commit envelopes, cursor persistence, automatic reconnect with `?cursor=N`, and graceful shutdown without panics.

### Phase 5 — Optional Local LLM Gate, Watchdog, Web Ops & Containerization

* Implement `pipeline::llm` (with strict timeout and fail-open fallback), quiet-hours enforcement, rate limiter, dead-man's-switch watchdog, `axum` `/healthz` + `/metrics` + `/events`, and multi-stage `Dockerfile` + `docker-compose.yml`.
* **Acceptance:** Timeout test verifies alerts still fire when the LLM endpoint hangs; quiet-hours test verifies `Normal` alerts downgrade while `Urgent` alerts bypass; `docker build` succeeds cleanly.

