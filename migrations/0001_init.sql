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
