use crate::models::{AlertMessage, FeedState, SeenEventRow};
use anyhow::{Context, Result};
use chrono::Utc;
use sqlx::Row;
use sqlx::sqlite::{
    SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions, SqliteSynchronous,
};
use std::path::Path;
use std::str::FromStr;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

const SEEN_RETENTION_SECS: i64 = 7 * 24 * 3600;
const ALERTS_RETENTION_SECS: i64 = 90 * 24 * 3600;
const RETENTION_INTERVAL_SECS: u64 = 6 * 3600;

#[derive(Debug, Clone)]
pub struct Store {
    pool: SqlitePool,
}

impl Store {
    pub async fn connect(db_path: &str) -> Result<Self> {
        let is_memory = db_path == ":memory:" || db_path.starts_with("sqlite::memory:");
        if !is_memory {
            let p = Path::new(db_path);
            if let Some(parent) = p.parent() {
                if !parent.as_os_str().is_empty() {
                    tokio::fs::create_dir_all(parent).await.with_context(|| {
                        format!("failed to create database directory {}", parent.display())
                    })?;
                }
            }
        }

        let opts = if is_memory {
            SqliteConnectOptions::from_str("sqlite::memory:")?
        } else {
            SqliteConnectOptions::new()
                .filename(db_path)
                .create_if_missing(true)
        }
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Normal)
        .busy_timeout(Duration::from_millis(5000));

        let max_conns = if is_memory { 1 } else { 8 };
        let pool = SqlitePoolOptions::new()
            .max_connections(max_conns)
            .connect_with(opts)
            .await
            .with_context(|| format!("failed to connect to sqlite at '{db_path}'"))?;

        sqlx::migrate!("./migrations")
            .run(&pool)
            .await
            .context("failed to run SQLite migrations")?;

        Ok(Self { pool })
    }

    pub async fn health_check(&self) -> Result<()> {
        sqlx::query("SELECT 1")
            .execute(&self.pool)
            .await
            .context("database health check failed")?;
        Ok(())
    }

    pub async fn has_seen(&self, dedup_key: &str) -> Result<bool> {
        let row = sqlx::query("SELECT 1 FROM seen_events WHERE dedup_key = ?1 LIMIT 1")
            .bind(dedup_key)
            .fetch_optional(&self.pool)
            .await
            .context("failed to query seen_events")?;
        Ok(row.is_some())
    }

    /// Inserts a seen event if not already present. Returns `true` if inserted (new), `false` if already existed.
    pub async fn insert_seen(
        &self,
        dedup_key: &str,
        simhash: u64,
        source_domain: &str,
        title: &str,
        first_seen_at: i64,
    ) -> Result<bool> {
        let res = sqlx::query(
            "INSERT OR IGNORE INTO seen_events (dedup_key, simhash, source_domain, title, first_seen_at) VALUES (?1, ?2, ?3, ?4, ?5)",
        )
        .bind(dedup_key)
        .bind(simhash as i64)
        .bind(source_domain)
        .bind(title)
        .bind(first_seen_at)
        .execute(&self.pool)
        .await
        .context("failed to insert into seen_events")?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn load_recent_seen(&self, since_epoch: i64) -> Result<Vec<SeenEventRow>> {
        let rows = sqlx::query(
            "SELECT dedup_key, simhash, source_domain, title, first_seen_at FROM seen_events WHERE first_seen_at >= ?1 ORDER BY first_seen_at ASC",
        )
        .bind(since_epoch)
        .fetch_all(&self.pool)
        .await
        .context("failed to load recent seen_events")?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let simhash_i64: i64 = row.try_get("simhash")?;
            out.push(SeenEventRow {
                dedup_key: row.try_get("dedup_key")?,
                simhash: simhash_i64 as u64,
                source_domain: row.try_get("source_domain")?,
                title: row.try_get("title")?,
                first_seen_at: row.try_get("first_seen_at")?,
            });
        }
        Ok(out)
    }

    pub async fn get_feed_state(&self, feed_url: &str) -> Result<Option<FeedState>> {
        let row = sqlx::query(
            "SELECT feed_url, etag, last_modified, last_ok_at, error_count, next_poll_at FROM feed_state WHERE feed_url = ?1",
        )
        .bind(feed_url)
        .fetch_optional(&self.pool)
        .await
        .context("failed to query feed_state")?;

        match row {
            Some(r) => Ok(Some(FeedState {
                feed_url: r.try_get("feed_url")?,
                etag: r.try_get("etag")?,
                last_modified: r.try_get("last_modified")?,
                last_ok_at: r.try_get("last_ok_at")?,
                error_count: r.try_get("error_count")?,
                next_poll_at: r.try_get("next_poll_at")?,
            })),
            None => Ok(None),
        }
    }

    pub async fn upsert_feed_state(&self, state: &FeedState) -> Result<()> {
        sqlx::query(
            "INSERT INTO feed_state (feed_url, etag, last_modified, last_ok_at, error_count, next_poll_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(feed_url) DO UPDATE SET
               etag = excluded.etag,
               last_modified = excluded.last_modified,
               last_ok_at = excluded.last_ok_at,
               error_count = excluded.error_count,
               next_poll_at = excluded.next_poll_at",
        )
        .bind(&state.feed_url)
        .bind(&state.etag)
        .bind(&state.last_modified)
        .bind(state.last_ok_at)
        .bind(state.error_count)
        .bind(state.next_poll_at)
        .execute(&self.pool)
        .await
        .context("failed to upsert feed_state")?;
        Ok(())
    }

    pub async fn get_cursor(&self, stream_name: &str) -> Result<Option<String>> {
        let row = sqlx::query("SELECT cursor_val FROM stream_cursors WHERE stream_name = ?1")
            .bind(stream_name)
            .fetch_optional(&self.pool)
            .await
            .context("failed to query stream_cursors")?;
        match row {
            Some(r) => Ok(Some(r.try_get("cursor_val")?)),
            None => Ok(None),
        }
    }

    pub async fn set_cursor(
        &self,
        stream_name: &str,
        cursor_val: &str,
        updated_at: i64,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO stream_cursors (stream_name, cursor_val, updated_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(stream_name) DO UPDATE SET
               cursor_val = excluded.cursor_val,
               updated_at = excluded.updated_at",
        )
        .bind(stream_name)
        .bind(cursor_val)
        .bind(updated_at)
        .execute(&self.pool)
        .await
        .context("failed to upsert stream_cursors")?;
        Ok(())
    }

    pub async fn record_alert(&self, alert: &AlertMessage, delivery_ok: bool) -> Result<()> {
        sqlx::query(
            "INSERT INTO alerts_sent (dedup_key, rule_id, tier, title, summary, url, sent_at, delivery_ok)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        )
        .bind(&alert.dedup_key)
        .bind(&alert.rule_id)
        .bind(alert.tier.as_i64())
        .bind(&alert.title)
        .bind(&alert.summary)
        .bind(&alert.url)
        .bind(Utc::now().timestamp())
        .bind(if delivery_ok { 1_i64 } else { 0_i64 })
        .execute(&self.pool)
        .await
        .context("failed to record alert in alerts_sent")?;
        Ok(())
    }

    pub async fn count_alerts_sent(&self) -> Result<i64> {
        let row = sqlx::query("SELECT COUNT(*) as cnt FROM alerts_sent")
            .fetch_one(&self.pool)
            .await
            .context("failed to count alerts_sent")?;
        Ok(row.try_get("cnt")?)
    }

    pub async fn run_retention_cleanup(&self, now_epoch: i64) -> Result<(u64, u64)> {
        let seen_cutoff = now_epoch - SEEN_RETENTION_SECS;
        let alerts_cutoff = now_epoch - ALERTS_RETENTION_SECS;

        let seen_deleted = sqlx::query("DELETE FROM seen_events WHERE first_seen_at < ?1")
            .bind(seen_cutoff)
            .execute(&self.pool)
            .await
            .context("failed to prune seen_events")?
            .rows_affected();

        let alerts_deleted = sqlx::query("DELETE FROM alerts_sent WHERE sent_at < ?1")
            .bind(alerts_cutoff)
            .execute(&self.pool)
            .await
            .context("failed to prune alerts_sent")?
            .rows_affected();

        Ok((seen_deleted, alerts_deleted))
    }

    pub async fn spawn_retention_loop(self, cancel: CancellationToken) {
        let mut interval = tokio::time::interval(Duration::from_secs(RETENTION_INTERVAL_SECS));
        // First tick runs immediately; skip it so startup isn't cluttered, or run it gently.
        interval.tick().await;
        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    info!("retention cleanup task shutting down");
                    break;
                }
                _ = interval.tick() => {
                    let now = Utc::now().timestamp();
                    match self.run_retention_cleanup(now).await {
                        Ok((seen, alerts)) => {
                            info!(seen_deleted = seen, alerts_deleted = alerts, "completed SQLite retention cleanup");
                        }
                        Err(err) => {
                            error!(error = %err, "SQLite retention cleanup failed");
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
    use crate::models::{AlertTier, SourceKind};

    #[tokio::test]
    async fn sqlite_store_crud_and_retention() {
        let store = Store::connect(":memory:").await.unwrap();
        store.health_check().await.unwrap();

        let now = Utc::now().timestamp();
        let inserted = store
            .insert_seen("key1", 0xCAFE_BABE_DEAD_BEEF, "bbc.co.uk", "Headline", now)
            .await
            .unwrap();
        assert!(inserted);
        let duplicate = store
            .insert_seen("key1", 0xCAFE_BABE_DEAD_BEEF, "bbc.co.uk", "Headline", now)
            .await
            .unwrap();
        assert!(!duplicate);
        assert!(store.has_seen("key1").await.unwrap());

        let recent = store.load_recent_seen(now - 60).await.unwrap();
        assert_eq!(recent.len(), 1);
        assert_eq!(recent[0].simhash, 0xCAFE_BABE_DEAD_BEEF);

        store
            .upsert_feed_state(&FeedState {
                feed_url: "https://example.com/rss".into(),
                etag: Some("\"abc\"".into()),
                last_modified: Some("Wed, 21 Oct 2015 07:28:00 GMT".into()),
                last_ok_at: Some(now),
                error_count: 0,
                next_poll_at: now + 60,
            })
            .await
            .unwrap();
        let fs = store
            .get_feed_state("https://example.com/rss")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fs.etag.as_deref(), Some("\"abc\""));

        store.set_cursor("jetstream", "12345", now).await.unwrap();
        assert_eq!(
            store.get_cursor("jetstream").await.unwrap().as_deref(),
            Some("12345")
        );

        let alert = AlertMessage {
            dedup_key: "key1".into(),
            rule_id: "rust".into(),
            tier: AlertTier::Normal,
            title: "Test".into(),
            summary: "Summary".into(),
            url: "https://example.com".into(),
            source_name: "BBC".into(),
            source_kind: SourceKind::Rss,
            created_at: Utc::now(),
            bypass_quiet_hours: false,
            related_urls: vec![],
            is_health_alert: false,
            sync_context: None,
        };
        store.record_alert(&alert, true).await.unwrap();
        assert_eq!(store.count_alerts_sent().await.unwrap(), 1);

        // Insert an old seen event and verify retention prunes it
        store
            .insert_seen(
                "old_key",
                1,
                "old.com",
                "Old",
                now - SEEN_RETENTION_SECS - 10,
            )
            .await
            .unwrap();
        let (seen_del, alerts_del) = store.run_retention_cleanup(now).await.unwrap();
        assert_eq!(seen_del, 1);
        assert_eq!(alerts_del, 0);
        assert!(!store.has_seen("old_key").await.unwrap());
        assert!(store.has_seen("key1").await.unwrap());
    }
}
