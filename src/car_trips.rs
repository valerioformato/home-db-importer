use crate::influx_client::DataPoint;
use chrono::{DateTime, Utc};
use reqwest::Client;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::error::Error;

/// One vehicle trip as reported by a Home Assistant trips sensor
/// (Toyota EU integration style `recent_trips` attributes).
#[derive(Debug, Clone, PartialEq)]
pub struct CarTrip {
    pub id: String,
    pub source: String,
    pub activity_type: String,
    pub start_ts: DateTime<Utc>,
    pub end_ts: Option<DateTime<Utc>>,
    pub start_lat: Option<f64>,
    pub start_lon: Option<f64>,
    pub end_lat: Option<f64>,
    pub end_lon: Option<f64>,
    pub distance_m: Option<f64>,
    pub duration_s: Option<f64>,
    pub average_speed_kmh: Option<f64>,
    pub fuel_consumption_ml: Option<f64>,
    pub ev_time_s: Option<f64>,
    pub ev_distance_m: Option<f64>,
    pub score_global: Option<f64>,
    pub score_acceleration: Option<f64>,
    pub score_braking: Option<f64>,
    pub score_constant_speed: Option<f64>,
}

impl CarTrip {
    /// Fuel consumed per 100 km (L/100km).
    /// `None` when the distance is missing or not positive (consumption undefined).
    pub fn l_per_100km(&self) -> Option<f64> {
        let distance_m = self.distance_m?;
        if distance_m <= 0.0 {
            return None;
        }
        let fuel_ml = self.fuel_consumption_ml.unwrap_or(0.0);
        Some(fuel_ml / distance_m * 100.0)
    }
}

fn get_str(v: &Value, key: &str) -> Option<String> {
    v.get(key)?.as_str().map(|s| s.to_string())
}

fn parse_ts(v: &Value, key: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(v.get(key)?.as_str()?)
        .ok()
        .map(|dt| dt.with_timezone(&Utc))
}

/// Parse the `trips` array out of a sensor's attributes object.
/// Malformed entries (no id or unparseable start timestamp) are skipped.
pub fn parse_trips(attributes: &Value) -> Vec<CarTrip> {
    let mut trips = Vec::new();
    let Some(arr) = attributes.get("trips").and_then(|t| t.as_array()) else {
        return trips;
    };
    for t in arr {
        let Some(id) = get_str(t, "id") else {
            continue;
        };
        let Some(start_ts) = parse_ts(t, "start_ts") else {
            continue;
        };
        let end_ts = parse_ts(t, "end_ts");

        let coords = |obj: &str, lat_key: &str, lon_key: &str| -> (Option<f64>, Option<f64>) {
            let o = t.get(obj);
            (
                o.and_then(|o| o.get(lat_key)).and_then(|x| x.as_f64()),
                o.and_then(|o| o.get(lon_key)).and_then(|x| x.as_f64()),
            )
        };
        let (start_lat, start_lon) = coords("start", "lat", "lon");
        let (end_lat, end_lon) = coords("end", "lat", "lon");

        let stat = |key: &str| {
            t.get("stats")
                .and_then(|s| s.get(key))
                .and_then(|x| x.as_f64())
        };
        let score = |key: &str| {
            t.get("scores")
                .and_then(|s| s.get(key))
                .and_then(|x| x.as_f64())
        };

        trips.push(CarTrip {
            id,
            source: get_str(t, "source").unwrap_or_default(),
            activity_type: get_str(t, "activity_type").unwrap_or_default(),
            start_ts,
            end_ts,
            start_lat,
            start_lon,
            end_lat,
            end_lon,
            distance_m: stat("distance_m"),
            duration_s: stat("duration_s"),
            average_speed_kmh: stat("average_speed_kmh"),
            fuel_consumption_ml: stat("fuel_consumption_ml"),
            ev_time_s: stat("ev_time_s"),
            ev_distance_m: stat("ev_distance_m"),
            score_global: score("global"),
            score_acceleration: score("acceleration"),
            score_braking: score("braking"),
            score_constant_speed: score("constantSpeed"),
        });
    }
    trips
}

/// Deduplicate trips by id, keeping the first occurrence and the input order.
/// Needed when merging snapshots from HA recorder history with the live state.
pub fn dedupe_trips(trips: Vec<CarTrip>) -> Vec<CarTrip> {
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(trips.len());
    for trip in trips {
        if seen.insert(trip.id.clone()) {
            out.push(trip);
        }
    }
    out
}

/// Extract trips from a full HA state object (GET /api/states response).
pub fn trips_from_state_object(state: &Value) -> Vec<CarTrip> {
    match state.get("attributes") {
        Some(attrs) => parse_trips(attrs),
        None => Vec::new(),
    }
}

/// Extract trips from HA history snapshots (GET /api/history/period response),
/// e.g. older attribute snapshots recorded while the poller was not running.
pub fn parse_trips_from_snapshots(snapshots: &[Value]) -> Vec<CarTrip> {
    let mut trips = Vec::new();
    for snapshot in snapshots {
        if let Some(attrs) = snapshot.get("attributes") {
            trips.extend(parse_trips(attrs));
        }
    }
    trips
}

/// Convert parsed trips into InfluxDB data points (one point per trip,
/// timestamped at trip start). The primary `value` field is L/100km;
/// distance, fuel, EV share, duration, speed and eco scores go into extra
/// fields; trip id, activity type and source become tags.
/// Trips without a usable distance are skipped (L/100km undefined).
pub fn trips_to_points(trips: &[CarTrip], measurement: &str) -> Vec<DataPoint> {
    let mut points = Vec::new();
    for trip in trips {
        let Some(l_per_100) = trip.l_per_100km() else {
            continue;
        };

        let mut tags = HashMap::new();
        tags.insert("trip_id".to_string(), trip.id.clone());
        if !trip.activity_type.is_empty() {
            tags.insert("activity_type".to_string(), trip.activity_type.clone());
        }
        if !trip.source.is_empty() {
            tags.insert("source".to_string(), trip.source.clone());
        }

        let mut extra_fields: HashMap<String, f64> = HashMap::new();
        if let Some(d) = trip.distance_m {
            extra_fields.insert("distance_km".to_string(), d / 1000.0);
        }
        if let Some(f) = trip.fuel_consumption_ml {
            extra_fields.insert("fuel_l".to_string(), f / 1000.0);
        }
        if let Some(ev_m) = trip.ev_distance_m {
            extra_fields.insert("ev_distance_km".to_string(), ev_m / 1000.0);
            if let Some(d) = trip.distance_m {
                if d > 0.0 {
                    extra_fields.insert("ev_share".to_string(), ev_m / d);
                }
            }
        }
        if let Some(d) = trip.duration_s {
            extra_fields.insert("duration_min".to_string(), d / 60.0);
        }
        if let Some(ev_s) = trip.ev_time_s {
            extra_fields.insert("ev_time_min".to_string(), ev_s / 60.0);
        }
        if let Some(s) = trip.average_speed_kmh {
            extra_fields.insert("avg_speed_kmh".to_string(), s);
        }
        for (name, value) in [
            ("score_global", trip.score_global),
            ("score_acceleration", trip.score_acceleration),
            ("score_braking", trip.score_braking),
            ("score_constant_speed", trip.score_constant_speed),
        ] {
            if let Some(v) = value {
                extra_fields.insert(name.to_string(), v);
            }
        }
        for (name, value) in [
            ("start_lat", trip.start_lat),
            ("start_lon", trip.start_lon),
            ("end_lat", trip.end_lat),
            ("end_lon", trip.end_lon),
        ] {
            if let Some(v) = value {
                extra_fields.insert(name.to_string(), v);
            }
        }

        points.push(DataPoint {
            measurement: measurement.to_string(),
            time: trip.start_ts,
            tags,
            field_value: l_per_100,
            extra_fields,
        });
    }
    points
}

/// Minimal Home Assistant REST client (entity states + recorded history).
/// Authentication uses a long-lived access token (Bearer).
pub struct HaClient {
    http: Client,
    base_url: String,
    token: String,
}

impl HaClient {
    pub fn new(base_url: &str, token: &str) -> Result<Self, Box<dyn Error>> {
        let http = Client::builder().build()?;
        Ok(HaClient {
            http,
            base_url: base_url.trim_end_matches('/').to_string(),
            token: token.to_string(),
        })
    }

    /// GET /api/states/<entity_id> — current state including attributes.
    pub async fn get_state(&self, entity_id: &str) -> Result<Value, Box<dyn Error>> {
        let url = format!("{}/api/states/{}", self.base_url, entity_id);
        let resp = self.http.get(&url).bearer_auth(&self.token).send().await?;
        if !resp.status().is_success() {
            return Err(format!("HA API returned {} for {}", resp.status(), entity_id).into());
        }
        Ok(resp.json().await?)
    }

    /// GET /api/history/period — recorded state snapshots (attributes included)
    /// between `start` and now for one entity. Each returned Value is a state
    /// snapshot object. Empty when the recorder has no data for the window;
    /// the window itself is bounded by HA's recorder retention policy.
    pub async fn get_history(
        &self,
        entity_id: &str,
        start: DateTime<Utc>,
    ) -> Result<Vec<Value>, Box<dyn Error>> {
        let now = Utc::now();
        let url = format!("{}/api/history/period/{}", self.base_url, now.to_rfc3339());
        let resp = self
            .http
            .get(&url)
            .query(&[
                ("filter_entity_id", entity_id),
                ("start_time", &start.to_rfc3339()),
                ("end_time", &now.to_rfc3339()),
            ])
            .bearer_auth(&self.token)
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(format!(
                "HA API returned {} for history of {}",
                resp.status(),
                entity_id
            )
            .into());
        }
        // Response shape: [ [ <state objects> ] ] — one inner array per entity.
        let value: Value = resp.json().await?;
        let mut snapshots = Vec::new();
        if let Some(groups) = value.as_array() {
            for group in groups {
                if let Some(states) = group.as_array() {
                    snapshots.extend(states.iter().cloned());
                }
            }
        }
        Ok(snapshots)
    }
}
