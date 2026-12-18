use crate::config::{UsgsConfig, UsgsRegionConfig};
use crate::health::{HealthRegistry, IngesterCategory};
use crate::ingest::rss::{compute_backoff_secs, parse_retry_after};
use crate::models::{AlertTier, FeedState, HardEventMeta, RawEvent, SourceKind};
use crate::store::Store;
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use reqwest::header::{ETAG, IF_MODIFIED_SINCE, IF_NONE_MATCH, LAST_MODIFIED, RETRY_AFTER};
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

const EARTH_RADIUS_KM: f64 = 6371.0;

#[derive(Debug, Deserialize)]
struct UsgsCollection {
    #[serde(default)]
    features: Vec<UsgsFeature>,
}

#[derive(Debug, Deserialize)]
struct UsgsFeature {
    id: String,
    properties: UsgsProperties,
    geometry: Option<UsgsGeometry>,
}

#[derive(Debug, Deserialize)]
struct UsgsProperties {
    mag: Option<f64>,
    place: Option<String>,
    time: Option<i64>,
    url: Option<String>,
    sig: Option<i64>,
    tsunami: Option<i64>,
    title: Option<String>,
}

#[derive(Debug, Deserialize)]
struct UsgsGeometry {
    #[serde(default)]
    coordinates: Vec<f64>,
}

pub fn haversine_km(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let dlat = (lat2 - lat1).to_radians();
    let dlon = (lon2 - lon1).to_radians();
    let a = (dlat / 2.0).sin().powi(2)
        + lat1.to_radians().cos() * lat2.to_radians().cos() * (dlon / 2.0).sin().powi(2);
    let c = 2.0 * a.sqrt().atan2((1.0 - a).sqrt());
    EARTH_RADIUS_KM * c
}

fn matches_threshold(
    mag: f64,
    sig: i64,
    coords: Option<(f64, f64)>,
    cfg: &UsgsConfig,
) -> Option<String> {
    if mag >= cfg.min_magnitude {
        return Some(format!("magnitude M{mag:.1} >= {:.1}", cfg.min_magnitude));
    }
    if sig >= cfg.min_significance {
        return Some(format!("significance {sig} >= {}", cfg.min_significance));
    }
    if let Some((lat, lon)) = coords {
        for region in &cfg.regions {
            if matches_region(lat, lon, mag, region) {
                return Some(format!(
                    "regional M{mag:.1} within {} km of {}",
                    region.radius_km, region.name
                ));
            }
        }
    }
    None
}

fn matches_region(lat: f64, lon: f64, mag: f64, region: &UsgsRegionConfig) -> bool {
    mag >= region.min_magnitude
        && haversine_km(lat, lon, region.lat, region.lon) <= region.radius_km
}

pub async fn poll_usgs_endpoint_once(
    client: &Client,
    endpoint: &str,
    cfg: &UsgsConfig,
    store: &Store,
    health: &HealthRegistry,
    tx: &mpsc::Sender<RawEvent>,
    cancel: &CancellationToken,
) -> Result<usize> {
    let health_key = "usgs";
    let now = Utc::now().timestamp();
    let existing = store.get_feed_state(endpoint).await?;

    let mut req = client.get(endpoint);
    if let Some(state) = &existing {
        if let Some(etag) = &state.etag {
            req = req.header(IF_NONE_MATCH, etag);
        }
        if let Some(lm) = &state.last_modified {
            req = req.header(IF_MODIFIED_SINCE, lm);
        }
    }

    let resp = match req.send().await {
        Ok(r) => r,
        Err(err) => {
            let err_count = existing.as_ref().map_or(1, |s| s.error_count + 1);
            let backoff = compute_backoff_secs(cfg.interval_secs, err_count);
            let _ = store
                .upsert_feed_state(&FeedState {
                    feed_url: endpoint.to_string(),
                    etag: existing.as_ref().and_then(|s| s.etag.clone()),
                    last_modified: existing.as_ref().and_then(|s| s.last_modified.clone()),
                    last_ok_at: existing.as_ref().and_then(|s| s.last_ok_at),
                    error_count: err_count,
                    next_poll_at: now + backoff as i64,
                })
                .await;
            health.record_error(health_key, err.to_string()).await;
            warn!(endpoint = %endpoint, error = %err, "USGS poll error");
            return Ok(0);
        }
    };

    let status = resp.status();
    if status == StatusCode::NOT_MODIFIED {
        store
            .upsert_feed_state(&FeedState {
                feed_url: endpoint.to_string(),
                etag: existing.as_ref().and_then(|s| s.etag.clone()),
                last_modified: existing.as_ref().and_then(|s| s.last_modified.clone()),
                last_ok_at: Some(now),
                error_count: 0,
                next_poll_at: now + cfg.interval_secs as i64,
            })
            .await?;
        health.record_poll_ok(health_key).await;
        return Ok(0);
    }

    if !status.is_success() {
        let err_count = existing.as_ref().map_or(1, |s| s.error_count + 1);
        let delay = resp
            .headers()
            .get(RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_retry_after)
            .unwrap_or_else(|| compute_backoff_secs(cfg.interval_secs, err_count));
        store
            .upsert_feed_state(&FeedState {
                feed_url: endpoint.to_string(),
                etag: existing.as_ref().and_then(|s| s.etag.clone()),
                last_modified: existing.as_ref().and_then(|s| s.last_modified.clone()),
                last_ok_at: existing.as_ref().and_then(|s| s.last_ok_at),
                error_count: err_count,
                next_poll_at: now + delay as i64,
            })
            .await?;
        health
            .record_error(health_key, format!("HTTP {status}"))
            .await;
        warn!(endpoint = %endpoint, status = %status, "USGS endpoint HTTP error");
        return Ok(0);
    }

    let etag = resp
        .headers()
        .get(ETAG)
        .and_then(|v| v.to_str().ok())
        .map(String::from);
    let last_modified = resp
        .headers()
        .get(LAST_MODIFIED)
        .and_then(|v| v.to_str().ok())
        .map(String::from);

    let collection: UsgsCollection = match resp.json().await {
        Ok(c) => c,
        Err(err) => {
            health
                .record_error(health_key, format!("json parse error: {err}"))
                .await;
            warn!(endpoint = %endpoint, error = %err, "failed to parse USGS GeoJSON");
            return Ok(0);
        }
    };

    let ingested_at = Utc::now();
    let mut emitted = 0_usize;

    for feat in collection.features {
        let mag = feat.properties.mag.unwrap_or(0.0);
        let sig = feat.properties.sig.unwrap_or(0);
        let coords = feat.geometry.as_ref().and_then(|g| {
            if g.coordinates.len() >= 2 {
                // GeoJSON order is [lon, lat, depth]
                Some((g.coordinates[1], g.coordinates[0]))
            } else {
                None
            }
        });
        let depth_km = feat
            .geometry
            .as_ref()
            .and_then(|g| g.coordinates.get(2).copied());

        let Some(reason) = matches_threshold(mag, sig, coords, cfg) else {
            continue;
        };

        let place = feat
            .properties
            .place
            .clone()
            .unwrap_or_else(|| "Unknown location".to_string());
        let title = feat
            .properties
            .title
            .clone()
            .unwrap_or_else(|| format!("M {mag:.1} Earthquake - {place}"));
        let url = feat.properties.url.clone().unwrap_or_else(|| {
            format!(
                "https://earthquake.usgs.gov/earthquakes/eventpage/{}",
                feat.id
            )
        });

        let published_at = feat
            .properties
            .time
            .and_then(DateTime::<Utc>::from_timestamp_millis)
            .unwrap_or(ingested_at);

        let tsunami_note = if feat.properties.tsunami.unwrap_or(0) > 0 {
            " | Tsunami warning flag set"
        } else {
            ""
        };
        let depth_note = depth_km
            .map(|d| format!(" | Depth: {d:.1} km"))
            .unwrap_or_default();

        let body = format!(
            "USGS Earthquake Alert: M{mag:.1} near {place} (sig {sig}; trigger: {reason}){depth_note}{tsunami_note}"
        );

        let raw = RawEvent {
            canonical_id: Some(format!("usgs:{}", feat.id)),
            source_kind: SourceKind::Usgs,
            source_name: "USGS Earthquakes".to_string(),
            source_domain: "earthquake.usgs.gov".to_string(),
            owner_group: Some("usgs_gov".to_string()),
            country: Some("US".to_string()),
            is_world_wire: true,
            title,
            body,
            url,
            published_at,
            ingested_at,
            hard_event: Some(HardEventMeta {
                rule_id: "hard:usgs".to_string(),
                tier: AlertTier::Urgent,
                bypass_quiet_hours: true,
            }),
        };

        tokio::select! {
            _ = cancel.cancelled() => break,
            res = tx.send(raw) => {
                if res.is_err() {
                    break;
                }
                emitted += 1;
            }
        }
    }

    store
        .upsert_feed_state(&FeedState {
            feed_url: endpoint.to_string(),
            etag: etag.or_else(|| existing.as_ref().and_then(|s| s.etag.clone())),
            last_modified: last_modified
                .or_else(|| existing.as_ref().and_then(|s| s.last_modified.clone())),
            last_ok_at: Some(now),
            error_count: 0,
            next_poll_at: now + cfg.interval_secs as i64,
        })
        .await?;

    if emitted > 0 {
        health.record_seen(health_key).await;
    } else {
        health.record_poll_ok(health_key).await;
    }

    debug!(endpoint = %endpoint, alerts = emitted, "USGS poll completed");
    Ok(emitted)
}

pub async fn run_usgs_poller(
    cfg: UsgsConfig,
    user_agent: String,
    store: Store,
    health: Arc<HealthRegistry>,
    tx: mpsc::Sender<RawEvent>,
    cancel: CancellationToken,
) {
    health
        .register_source("usgs", IngesterCategory::Polling)
        .await;

    let client = match Client::builder()
        .user_agent(&user_agent)
        .timeout(Duration::from_secs(20))
        .build()
        .context("failed to build USGS HTTP client")
    {
        Ok(c) => c,
        Err(err) => {
            health.record_error("usgs", err.to_string()).await;
            return;
        }
    };

    info!(
        interval_secs = cfg.interval_secs,
        endpoints = cfg.endpoints.len(),
        "starting USGS earthquake poller"
    );

    loop {
        if cancel.is_cancelled() {
            break;
        }
        for ep in &cfg.endpoints {
            if cancel.is_cancelled() {
                break;
            }
            if let Err(err) =
                poll_usgs_endpoint_once(&client, ep, &cfg, &store, &health, &tx, &cancel).await
            {
                health.record_error("usgs", err.to_string()).await;
                warn!(endpoint = %ep, error = %err, "USGS poller error");
            }
        }

        tokio::select! {
            _ = cancel.cancelled() => {
                info!("USGS poller shutting down");
                break;
            }
            _ = tokio::time::sleep(Duration::from_secs(cfg.interval_secs)) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::routing::get;
    use tokio::net::TcpListener;

    const SAMPLE_USGS_JSON: &str = r#"{
      "type": "FeatureCollection",
      "features": [
        {
          "id": "us7000small",
          "properties": {
            "mag": 4.8,
            "place": "Remote Pacific",
            "time": 1734500000000,
            "url": "https://earthquake.usgs.gov/earthquakes/eventpage/us7000small",
            "sig": 350,
            "tsunami": 0,
            "title": "M 4.8 - Remote Pacific"
          },
          "geometry": { "type": "Point", "coordinates": [170.0, -20.0, 10.0] }
        },
        {
          "id": "us7000major",
          "properties": {
            "mag": 7.1,
            "place": "Near Coast of Honshu, Japan",
            "time": 1734500100000,
            "url": "https://earthquake.usgs.gov/earthquakes/eventpage/us7000major",
            "sig": 820,
            "tsunami": 1,
            "title": "M 7.1 - Near Coast of Honshu, Japan"
          },
          "geometry": { "type": "Point", "coordinates": [141.5, 38.2, 24.0] }
        }
      ]
    }"#;

    #[tokio::test]
    async fn usgs_poller_filters_by_magnitude_and_emits_hard_event() {
        let app = Router::new().route("/quakes.geojson", get(|| async { SAMPLE_USGS_JSON }));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let store = Store::connect(":memory:").await.unwrap();
        let health = HealthRegistry::new();
        health
            .register_source("usgs", IngesterCategory::Polling)
            .await;

        let cfg = UsgsConfig {
            enabled: true,
            interval_secs: 60,
            min_magnitude: 6.5,
            min_significance: 600,
            endpoints: vec![format!("http://{addr}/quakes.geojson")],
            regions: vec![],
        };

        let client = Client::new();
        let (tx, mut rx) = mpsc::channel(16);
        let cancel = CancellationToken::new();

        let count = poll_usgs_endpoint_once(
            &client,
            &cfg.endpoints[0],
            &cfg,
            &store,
            &health,
            &tx,
            &cancel,
        )
        .await
        .unwrap();

        assert_eq!(count, 1);
        let ev = rx.recv().await.unwrap();
        assert_eq!(ev.canonical_id.as_deref(), Some("usgs:us7000major"));
        assert_eq!(ev.hard_event.as_ref().unwrap().tier, AlertTier::Urgent);
        assert!(ev.body.contains("Tsunami warning flag set"));

        server.abort();
    }
}
