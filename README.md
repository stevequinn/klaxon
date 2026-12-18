# Klaxon

A lightweight, self-hosted Rust daemon for real-time event monitoring, world-news corroboration, and synchronized narrative detection — built to run 24/7 on low-power hardware at **$0 recurring cost**.

## Features

* **Zero-Cost Ingestion:**
  * Conditional RSS / Atom / JSON Feed polling (`ETag` / `Last-Modified` / `304 Not Modified`)
  * Bluesky Jetstream v2 (`xrpc.v1.json`) with cursor resume (`curated_dids` or `full_stream` modes)
  * Wikimedia EventStreams SSE edit-burst seismograph (human main-namespace edits)
  * USGS Earthquake GeoJSON hard-event feeds (global magnitude/significance + regional radius triggers)
* **Filtering & Detection:**
  * URL canonicalization, SHA-256 exact dedup (SQLite WAL), and 24-hour SimHash/Jaccard near-dedup
  * Case-insensitive `aho-corasick` personal topic rules (`any`, `must`, `exclude`, `title_only`, per-topic cooldowns, multi-topic coalescing)
  * Cross-source world-event corroboration (≥3 distinct domains within sliding window)
  * **Narrative Synchronization & Framing Detector** (tracks verbatim framing phrases, publish timing spread, clock-boundary alignment, ownership blocs, and silent wire outlets)
  * Optional OpenAI-compatible Stage 3 LLM triage & synthesis (e.g., Ollama, Groq, OpenRouter) with automatic fail-open deterministic fallback
* **Delivery & Operations:**
  * `ntfy` (Markdown + tappable `X-Actions` links), `Telegram`, and `stdout` (`--dry-run`) notifiers
  * Local timezone quiet hours, dual-bucket rate limiter, and dead-man's-switch watchdog
  * Built-in HTTP server: `/healthz`, `/metrics`, and `/events` (live SSE)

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
