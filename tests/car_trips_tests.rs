use home_db_importer::car_trips::{
    dedupe_trips, parse_trips, parse_trips_from_snapshots, trips_from_state_object,
    trips_to_points, CarTrip,
};
use serde_json::json;

fn sample_trip_json() -> serde_json::Value {
    // Shape mirrors the Toyota EU integration `recent_trips` sensor attributes
    json!({
        "trips": [
            {
                "id": "3ed726c3-09bf-4429-9470-7d5c32752ed7",
                "source": "berta jr",
                "activity_type": "drive",
                "start_ts": "2026-12-08T10:52:41+00:00",
                "end_ts": "2026-12-08T11:40:06+00:00",
                "start": {"lat": 41.9261, "lon": 12.5228},
                "end": {"lat": 41.7221, "lon": 12.6673},
                "stats": {
                    "distance_m": 36692,
                    "duration_s": 2845,
                    "average_speed_kmh": 46.43,
                    "fuel_consumption_ml": 2005.0,
                    "ev_time_s": 1526,
                    "ev_distance_m": 13013
                },
                "scores": {
                    "global": 82,
                    "acceleration": 87,
                    "braking": 77,
                    "advice": null,
                    "constantSpeed": 76
                },
                "behaviours": [],
                "route_point_count": 0
            }
        ]
    })
}

#[test]
fn test_parse_trip_fields() {
    let trips = parse_trips(&sample_trip_json());
    assert_eq!(trips.len(), 1);
    let t = &trips[0];
    assert_eq!(t.id, "3ed726c3-09bf-4429-9470-7d5c32752ed7");
    assert_eq!(t.source, "berta jr");
    assert_eq!(t.activity_type, "drive");
    assert_eq!(t.start_ts.to_rfc3339(), "2026-12-08T10:52:41+00:00");
    assert_eq!(t.end_ts.unwrap().to_rfc3339(), "2026-12-08T11:40:06+00:00");
    assert_eq!(t.distance_m, Some(36692.0));
    assert_eq!(t.fuel_consumption_ml, Some(2005.0));
    assert_eq!(t.ev_distance_m, Some(13013.0));
    assert_eq!(t.score_global, Some(82.0));
    assert_eq!(t.score_constant_speed, Some(76.0));
    assert_eq!(t.start_lat, Some(41.9261));
    assert_eq!(t.end_lon, Some(12.6673));
}

#[test]
fn test_l_per_100km_calculation() {
    let trips = parse_trips(&sample_trip_json());
    let l = trips[0].l_per_100km().unwrap();
    // 2005 ml over 36692 m -> 5.464... L/100km
    assert!((l - 5.4645).abs() < 0.001, "got {}", l);
}

#[test]
fn test_ev_only_trip_has_zero_consumption() {
    let attrs = json!({
        "trips": [{
            "id": "ev-trip",
            "activity_type": "drive",
            "start_ts": "2026-12-08T10:00:00+00:00",
            "stats": {"distance_m": 10000, "fuel_consumption_ml": 0.0, "ev_distance_m": 10000}
        }]
    });
    let trips = parse_trips(&attrs);
    assert_eq!(trips[0].l_per_100km(), Some(0.0));
}

#[test]
fn test_trip_without_distance_is_skipped() {
    let attrs = json!({
        "trips": [
            {"id": "no-dist", "start_ts": "2026-12-08T10:00:00+00:00", "stats": {"fuel_consumption_ml": 100.0}},
            {"id": "ok", "start_ts": "2026-12-08T11:00:00+00:00", "stats": {"distance_m": 5000, "fuel_consumption_ml": 300.0}}
        ]
    });
    let trips = parse_trips(&attrs);
    assert_eq!(trips.len(), 2);
    assert_eq!(trips[0].l_per_100km(), None);

    let points = trips_to_points(&trips, "car_trips");
    assert_eq!(points.len(), 1);
    assert_eq!(points[0].tags.get("trip_id").unwrap(), "ok");
    assert!((points[0].field_value - 6.0).abs() < 0.0001);
}

#[test]
fn test_zero_distance_has_no_consumption() {
    let attrs = json!({
        "trips": [{"id": "parked", "start_ts": "2026-12-08T10:00:00+00:00", "stats": {"distance_m": 0, "fuel_consumption_ml": 0.0}}]
    });
    let trips = parse_trips(&attrs);
    assert_eq!(trips[0].l_per_100km(), None);
}

#[test]
fn test_malformed_entries_are_skipped() {
    let attrs = json!({
        "trips": [
            {"activity_type": "drive"},                                  // no id
            {"id": "no-start", "stats": {"distance_m": 1000}},           // no start_ts
            {"id": "bad-ts", "start_ts": "not-a-date"},                  // unparseable
            {"id": "ok", "start_ts": "2026-12-08T10:00:00+02:00", "stats": {"distance_m": 2000, "fuel_consumption_ml": 100.0}}
        ]
    });
    let trips = parse_trips(&attrs);
    assert_eq!(trips.len(), 1);
    // +02:00 offset converted to UTC
    assert_eq!(trips[0].start_ts.to_rfc3339(), "2026-12-08T08:00:00+00:00");
}

#[test]
fn test_missing_attributes_container() {
    assert!(parse_trips(&json!({})).is_empty());
    assert!(parse_trips(&json!({"trips": "not-an-array"})).is_empty());
    assert!(parse_trips(&json!({"trips": null})).is_empty());
}

#[test]
fn test_dedupe_keeps_first_occurrence() {
    let attrs1 = json!({"trips": [
        {"id": "a", "start_ts": "2026-12-08T10:00:00+00:00", "stats": {"distance_m": 1000}},
        {"id": "b", "start_ts": "2026-12-08T11:00:00+00:00", "stats": {"distance_m": 2000}}
    ]});
    let attrs2 = json!({"trips": [
        {"id": "b", "start_ts": "2026-12-08T11:00:00+00:00", "stats": {"distance_m": 2000}},
        {"id": "c", "start_ts": "2026-12-08T12:00:00+00:00", "stats": {"distance_m": 3000}}
    ]});
    let mut all = parse_trips(&attrs1);
    all.extend(parse_trips(&attrs2));
    assert_eq!(all.len(), 4); // a, b, b, c — 'b' appears in both snapshots
    let deduped = dedupe_trips(all);
    assert_eq!(deduped.len(), 3); // a, b, c — duplicate 'b' collapsed
    assert_eq!(deduped[0].id, "a");
    assert_eq!(deduped[1].id, "b");
    assert_eq!(deduped[2].id, "c");
}

#[test]
fn test_points_carry_tags_and_extra_fields() {
    let trips = parse_trips(&sample_trip_json());
    let points = trips_to_points(&trips, "car_trips");
    assert_eq!(points.len(), 1);
    let p = &points[0];
    assert_eq!(p.measurement, "car_trips");
    assert_eq!(
        p.tags.get("trip_id").unwrap(),
        "3ed726c3-09bf-4429-9470-7d5c32752ed7"
    );
    assert_eq!(p.tags.get("activity_type").unwrap(), "drive");
    assert_eq!(p.tags.get("source").unwrap(), "berta jr");
    let ef = &p.extra_fields;
    assert!((ef["distance_km"] - 36.692).abs() < 0.0001);
    assert!((ef["fuel_l"] - 2.005).abs() < 0.0001);
    assert!((ef["ev_distance_km"] - 13.013).abs() < 0.0001);
    assert!((ef["ev_share"] - 13013.0 / 36692.0).abs() < 0.0001);
    assert!((ef["duration_min"] - 2845.0 / 60.0).abs() < 0.0001);
    assert_eq!(ef["score_global"], 82.0);
    assert_eq!(ef["score_constant_speed"], 76.0);
    assert_eq!(ef["start_lat"], 41.9261);
}

#[test]
fn test_state_object_and_snapshot_helpers() {
    let state = json!({"entity_id": "sensor.x", "state": "1", "attributes": sample_trip_json()});
    assert_eq!(trips_from_state_object(&state).len(), 1);

    let snapshots = vec![
        json!({"attributes": sample_trip_json()}),
        json!({"state": "2"}),
        json!({"attributes": {"trips": []}}),
    ];
    assert_eq!(parse_trips_from_snapshots(&snapshots).len(), 1);

    let no_attrs = json!({"entity_id": "sensor.x"});
    assert!(trips_from_state_object(&no_attrs).is_empty());
}

#[test]
fn test_car_trip_struct_directly() {
    // Smoke test that CarTrip is constructible/usable outside JSON parsing
    let trip = CarTrip {
        id: "x".into(),
        source: String::new(),
        activity_type: String::new(),
        start_ts: chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00+00:00")
            .unwrap()
            .into(),
        end_ts: None,
        start_lat: None,
        start_lon: None,
        end_lat: None,
        end_lon: None,
        distance_m: Some(10_000.0),
        duration_s: None,
        average_speed_kmh: None,
        fuel_consumption_ml: None, // missing fuel -> treated as 0 L
        ev_time_s: None,
        ev_distance_m: None,
        score_global: None,
        score_acceleration: None,
        score_braking: None,
        score_constant_speed: None,
    };
    assert_eq!(trip.l_per_100km(), Some(0.0));
}
