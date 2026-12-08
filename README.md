# Home DB Importer

[![Rust CI](https://github.com/yourusername/home-db-importer/actions/workflows/rust.yml/badge.svg)](https://github.com/yourusername/home-db-importer/actions/workflows/rust.yml)
[![Security Audit](https://github.com/yourusername/home-db-importer/actions/workflows/security-audit.yml/badge.svg)](https://github.com/yourusername/home-db-importer/actions/workflows/security-audit.yml)

A tool to import home data into InfluxDB from CSV files and health data from Health Connect SQLite exports.

## Features

- Parse CSV files with single or multi-row headers
- Import health data from Health Connect SQLite exports (heart rate, steps, sleep, weight)
- Import vehicle trip data (L/100km, EV share, eco scores) from Home Assistant sensor attributes
- Validate CSV files before importing
- Import data into InfluxDB with efficient batch processing
- Configure via command line or configuration file
- Track import state to avoid reimporting the same data
- Dry-run mode for testing without writing to InfluxDB

## Installation

```bash
cargo install --git https://github.com/valerioformato/home-db-importer
```

## Usage

### Importing Financial Data

```bash
# Import financial data from CSV
home-db-importer import-funds --source data.csv --url http://localhost:8086 --org myorg --bucket mybucket --token mytoken --measurement home_data
```

### Importing Health Data

```bash
# Import health data from Health Connect SQLite export
home-db-importer import-health-data --source health_connect_export.db --url http://localhost:8086 --bucket health_data --token your_token --state-file health_import_state.json

# Test import in dry-run mode without writing to InfluxDB
home-db-importer import-health-data --source health_connect_export.db --url http://localhost:8086 --bucket health_data --token your_token --dry-run
```

### Importing Car Trip Data (Home Assistant)

```bash
# Import per-trip fuel consumption from a Home Assistant vehicle trips sensor
# (trip details live in sensor attributes, which the HA InfluxDB export does not write)
home-db-importer import-car-trips --ha-url http://homeassistant.local:8123 --ha-token <long_lived_access_token> --entity-id sensor.garage_berta_jr_recent_trips --url http://localhost:8086 --org myorg --bucket homeassistant --token <influx_token> --measurement car_trips

# Also mine HA recorder history to recover trips missed while the poller was down
home-db-importer import-car-trips --ha-url http://homeassistant.local:8123 --ha-token <token> --url http://localhost:8086 --org myorg --bucket homeassistant --token <influx_token> --backfill-days 7
```

The sensor must expose a `trips` array in its attributes (Toyota EU integration style: each trip has `id`, `start_ts`, `stats.distance_m`, `stats.fuel_consumption_ml`, `stats.ev_distance_m`, `scores.*`). Each trip becomes one data point whose `value` is L/100km, with distance/fuel/EV-share/duration/speed/eco-scores as extra fields and `trip_id`/`activity_type`/`source` as tags.

Notes:

- Run every 15-30 minutes (e.g. cron): the trips sensor only keeps the latest trip(s), so frequent polling is what makes imports complete. Trips are deduplicated by id and Influx writes are idempotent, so re-runs are safe.
- `--backfill-days N` additionally mines HA recorder history (older attribute snapshots) to recover trips missed while the poller was down; bounded by HA's recorder retention.
- `--ha-token` can also be provided via the `HA_TOKEN` environment variable.

### Validating CSV Files

```bash
# Validate a CSV file
home-db-importer validate-csv --source data.csv --details
```

## Supported Health Data Types

The following Health Connect data types are supported:

- Heart Rate
- Resting Heart Rate
- Heart Rate Variability (RMSSD)
- Steps
- Distance
- Speed
- Activity Intensity
- Sleep (with stage detection: AWAKE, LIGHT, DEEP, REM)
- Weight
- Active Calories Burned
- Total Calories Burned
- Basal Metabolic Rate
- Body Fat Percentage
- Exercise Sessions (duration in minutes; `calories` field in kcal when a reliable source exists — Strava 1:1 record match or an exact start+end timestamp match)
- Skin Temperature (delta from baseline)
- Nutrition (energy, macronutrients, micronutrients)

## License

MIT
