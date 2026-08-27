use chrono::{DateTime, TimeZone, Utc};
use rusqlite::{Connection, Result as SqliteResult, Row};
use std::collections::HashMap;
use std::error::Error;
use std::path::Path;

/// Represents a client for reading Health Connect data from SQLite
pub struct HealthDataReader {
    db_path: String,
}

/// Represents a health data record extracted from SQLite
#[derive(Debug, Clone)]
pub struct HealthRecord {
    #[allow(dead_code)] // Used by InfluxClient when converting to data points
    pub record_type: String, // Type of health record (e.g., "HeartRate", "Steps")
    pub timestamp: DateTime<Utc>, // When the measurement was taken
    pub value: f64,               // The measurement value
    /// Additional numeric fields written alongside `value` (e.g. workout calories)
    pub extra_fields: HashMap<String, f64>,
    pub metadata: HashMap<String, String>, // Additional data like device info, etc.
}

impl HealthDataReader {
    /// Creates a new HealthDataReader
    pub fn new(db_path: &str) -> Self {
        HealthDataReader {
            db_path: db_path.to_string(),
        }
    }

    /// Checks if the database file exists
    pub fn db_exists(&self) -> bool {
        Path::new(&self.db_path).exists()
    }

    /// Opens a connection to the database
    pub fn open_connection(&self) -> SqliteResult<Connection> {
        Connection::open(&self.db_path)
    }

    /// Validates the database structure
    pub fn validate_db(&self) -> Result<String, Box<dyn Error>> {
        if !self.db_exists() {
            return Err(format!("Database file does not exist: {}", self.db_path).into());
        }

        let conn = self.open_connection()?;

        // Get a list of tables in the database
        let mut stmt = conn.prepare("SELECT name FROM sqlite_master WHERE type='table'")?;
        let tables: Vec<String> = stmt
            .query_map([], |row| row.get(0))?
            .collect::<SqliteResult<Vec<String>>>()?;

        let mut output = String::new();
        output.push_str(&format!("Database: {}\n", self.db_path));
        output.push_str(&format!("Found {} tables:\n", tables.len()));

        // Check for specific tables and their record counts
        let tables_to_check = [
            "heart_rate_record_table",
            "resting_heart_rate_record_table",
            "heart_rate_variability_rmssd_record_table",
            "steps_record_table",
            "distance_record_table",
            "speed_record_table",
            "activity_intensity_record_table",
            "sleep_session_record_table",
            "weight_record_table",
            "active_calories_burned_record_table",
            "total_calories_burned_record_table",
            "basal_metabolic_rate_record_table",
            "body_fat_record_table",
            "exercise_session_record_table",
            "skin_temperature_record_table",
            "nutrition_record_table",
            "hydration_record_table",
        ];

        for table in &tables_to_check {
            output.push_str(&format!("  - {}\n", table));

            // Get sample record count
            if let Ok(mut count_stmt) = conn.prepare(&format!("SELECT COUNT(*) FROM {}", table)) {
                if let Ok(count) = count_stmt.query_row([], |row| row.get::<_, i64>(0)) {
                    output.push_str(&format!("      Records: {}\n", count));
                }
            } else {
                output.push_str("      Table does not exist or cannot be accessed\n");
            }
        }

        Ok(output)
    }

    /// Retrieves heart rate data after a specific timestamp
    pub fn get_heart_rate_since(
        &self,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<HealthRecord>, Box<dyn Error>> {
        if !self.db_exists() {
            return Err(format!("Database file does not exist: {}", self.db_path).into());
        }

        let conn = self.open_connection()?;
        let mut records = Vec::new();

        // Updated query based on the actual schema (heart_rate_record_table and heart_rate_record_series_table)
        let query = match since {
            Some(timestamp) => {
                let _unix_timestamp = timestamp.timestamp_millis();
                "SELECT hrs.epoch_millis, hrs.beats_per_minute, ai.app_name 
                 FROM heart_rate_record_series_table hrs
                 JOIN heart_rate_record_table hr ON hrs.parent_key = hr.row_id
                 LEFT JOIN application_info_table ai ON hr.app_info_id = ai.row_id
                 WHERE hrs.epoch_millis > ? 
                 ORDER BY hrs.epoch_millis ASC"
                    .to_string()
            }
            None => "SELECT hrs.epoch_millis, hrs.beats_per_minute, ai.app_name
                 FROM heart_rate_record_series_table hrs
                 JOIN heart_rate_record_table hr ON hrs.parent_key = hr.row_id
                 LEFT JOIN application_info_table ai ON hr.app_info_id = ai.row_id
                 ORDER BY hrs.epoch_millis ASC"
                .to_string(),
        };

        let mut stmt = match conn.prepare(&query) {
            Ok(stmt) => stmt,
            Err(e) => {
                // If the table doesn''t exist yet, return empty results
                if e.to_string().contains("no such table") {
                    return Ok(Vec::new());
                }
                return Err(Box::new(e));
            }
        };

        let mut rows = match since {
            Some(timestamp) => {
                let unix_timestamp = timestamp.timestamp_millis();
                stmt.query([unix_timestamp])?
            }
            None => stmt.query([])?,
        };

        while let Some(row_result) = rows.next()? {
            match self.map_heart_rate_row(row_result) {
                Ok(record) => records.push(record),
                Err(e) => eprintln!("Error reading heart rate record: {}", e),
            }
        }

        Ok(records)
    }

    /// Maps a database row to a HeartRate HealthRecord
    fn map_heart_rate_row(&self, row: &Row) -> SqliteResult<HealthRecord> {
        let time_millis: i64 = row.get(0)?;
        let value: i64 = row.get(1)?; // beats_per_minute is an INTEGER in the schema
        let app_name: String = row.get(2).unwrap_or_else(|_| "unknown".to_string());

        let timestamp = Utc
            .timestamp_millis_opt(time_millis)
            .single()
            .unwrap_or_else(Utc::now);

        let mut metadata = HashMap::new();
        metadata.insert("app_name".to_string(), app_name);

        Ok(HealthRecord {
            record_type: "HeartRate".to_string(),
            timestamp,
            value: value as f64, // Convert INTEGER to f64
            extra_fields: HashMap::new(),
            metadata,
        })
    }

    /// Retrieves step count data after a specific timestamp
    pub fn get_steps_since(
        &self,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<HealthRecord>, Box<dyn Error>> {
        if !self.db_exists() {
            return Err(format!("Database file does not exist: {}", self.db_path).into());
        }

        let conn = self.open_connection()?;
        let mut records = Vec::new();

        // Updated query based on the actual schema (steps_record_table)
        let query = match since {
            Some(timestamp) => {
                let _unix_timestamp = timestamp.timestamp_millis();
                "SELECT start_time, count, ai.app_name
                 FROM steps_record_table sr
                 LEFT JOIN application_info_table ai ON sr.app_info_id = ai.row_id
                 WHERE start_time > ? 
                 ORDER BY start_time ASC"
                    .to_string()
            }
            None => "SELECT start_time, count, ai.app_name
                 FROM steps_record_table sr
                 LEFT JOIN application_info_table ai ON sr.app_info_id = ai.row_id
                 ORDER BY start_time ASC"
                .to_string(),
        };

        let mut stmt = match conn.prepare(&query) {
            Ok(stmt) => stmt,
            Err(e) => {
                // If the table doesn''t exist yet, return empty results
                if e.to_string().contains("no such table") {
                    return Ok(Vec::new());
                }
                return Err(Box::new(e));
            }
        };

        let mut rows = match since {
            Some(timestamp) => {
                let unix_timestamp = timestamp.timestamp_millis();
                stmt.query([unix_timestamp])?
            }
            None => stmt.query([])?,
        };

        while let Some(row_result) = rows.next()? {
            match self.map_steps_row(row_result) {
                Ok(record) => records.push(record),
                Err(e) => eprintln!("Error reading steps record: {}", e),
            }
        }

        Ok(records)
    }

    /// Maps a database row to a Steps HealthRecord
    fn map_steps_row(&self, row: &Row) -> SqliteResult<HealthRecord> {
        let time_millis: i64 = row.get(0)?;
        let value: i64 = row.get(1)?; // count is an INTEGER in the schema
        let app_name: String = row.get(2).unwrap_or_else(|_| "unknown".to_string());

        let timestamp = Utc
            .timestamp_millis_opt(time_millis)
            .single()
            .unwrap_or_else(Utc::now);

        let mut metadata = HashMap::new();
        metadata.insert("app_name".to_string(), app_name);

        Ok(HealthRecord {
            record_type: "Steps".to_string(),
            timestamp,
            value: value as f64, // Convert INTEGER to f64
            extra_fields: HashMap::new(),
            metadata,
        })
    }

    /// Retrieves sleep data after a specific timestamp
    pub fn get_sleep_since(
        &self,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<HealthRecord>, Box<dyn Error>> {
        if !self.db_exists() {
            return Err(format!("Database file does not exist: {}", self.db_path).into());
        }

        let conn = self.open_connection()?;
        let mut records = Vec::new();

        // Query for sleep records based on sleep_session_record_table and sleep_stages_table
        let query = match since {
            Some(timestamp) => {
                let _unix_timestamp = timestamp.timestamp_millis();
                "SELECT ss.start_time, ss.end_time, st.stage_type, ai.app_name
                 FROM sleep_session_record_table ss
                 JOIN sleep_stages_table st ON st.parent_key = ss.row_id
                 LEFT JOIN application_info_table ai ON ss.app_info_id = ai.row_id
                 WHERE ss.start_time > ? 
                 ORDER BY ss.start_time ASC, st.stage_start_time ASC"
                    .to_string()
            }
            None => "SELECT ss.start_time, ss.end_time, st.stage_type, ai.app_name
                 FROM sleep_session_record_table ss
                 JOIN sleep_stages_table st ON st.parent_key = ss.row_id
                 LEFT JOIN application_info_table ai ON ss.app_info_id = ai.row_id
                 ORDER BY ss.start_time ASC, st.stage_start_time ASC"
                .to_string(),
        };

        let mut stmt = match conn.prepare(&query) {
            Ok(stmt) => stmt,
            Err(e) => {
                // If the table doesn't exist yet, return empty results
                if e.to_string().contains("no such table") {
                    return Ok(Vec::new());
                }
                return Err(Box::new(e));
            }
        };

        let mut rows = match since {
            Some(timestamp) => {
                let unix_timestamp = timestamp.timestamp_millis();
                stmt.query([unix_timestamp])?
            }
            None => stmt.query([])?,
        };

        while let Some(row_result) = rows.next()? {
            match self.map_sleep_row(row_result) {
                Ok(stage_records) => {
                    // Extend the records vec with all the records for this sleep stage
                    records.extend(stage_records);
                }
                Err(e) => eprintln!("Error reading sleep record: {}", e),
            }
        }

        Ok(records)
    }

    /// Maps a database row to multiple Sleep HealthRecords (start and end points)
    fn map_sleep_row(&self, row: &Row) -> SqliteResult<Vec<HealthRecord>> {
        let start_time_millis: i64 = row.get(0)?;
        let end_time_millis: i64 = row.get(1)?;
        let stage_type: i64 = row.get(2)?;
        let app_name: String = row.get(3).unwrap_or_else(|_| "unknown".to_string());

        let start_timestamp = Utc
            .timestamp_millis_opt(start_time_millis)
            .single()
            .unwrap_or_else(Utc::now);

        let end_timestamp = Utc
            .timestamp_millis_opt(end_time_millis)
            .single()
            .unwrap_or_else(Utc::now);

        // Calculate duration in minutes as the value
        let duration_millis = end_time_millis - start_time_millis;
        let duration_minutes = duration_millis as f64 / (1000.0 * 60.0);

        // Convert stage type integer to descriptive string
        let stage_description = match stage_type {
            1 => "AWAKE",
            2 => "SLEEPING",
            3 => "OUT_OF_BED",
            4 => "LIGHT",
            5 => "DEEP",
            6 => "REM",
            _ => "UNKNOWN",
        };

        // Numeric value for the sleep stage (useful for visualization in Grafana)
        let stage_value = match stage_type {
            1 => 0.0,  // AWAKE
            2 => 1.0,  // SLEEPING (generic)
            3 => 0.0,  // OUT_OF_BED
            4 => 2.0,  // LIGHT
            5 => 3.0,  // DEEP
            6 => 4.0,  // REM
            _ => -1.0, // UNKNOWN
        };

        let mut results = Vec::new();

        // Create metadata for the start point
        let mut start_metadata = HashMap::new();
        start_metadata.insert("app_name".to_string(), app_name.clone());
        start_metadata.insert("stage".to_string(), stage_description.to_string());
        start_metadata.insert("stage_type".to_string(), stage_type.to_string());
        start_metadata.insert("event_type".to_string(), "start".to_string());
        start_metadata.insert("duration_minutes".to_string(), duration_minutes.to_string());

        // Start point - Main data point with stage value
        results.push(HealthRecord {
            record_type: "Sleep".to_string(),
            timestamp: start_timestamp,
            value: stage_value, // Use stage value for visualization
            extra_fields: HashMap::new(),
            metadata: start_metadata,
        });

        // Create metadata for the end point
        let mut end_metadata = HashMap::new();
        end_metadata.insert("app_name".to_string(), app_name.clone());
        end_metadata.insert("stage".to_string(), stage_description.to_string());
        end_metadata.insert("stage_type".to_string(), stage_type.to_string());
        end_metadata.insert("event_type".to_string(), "end".to_string());
        end_metadata.insert("duration_minutes".to_string(), duration_minutes.to_string());

        // End point
        results.push(HealthRecord {
            record_type: "Sleep".to_string(),
            timestamp: end_timestamp,
            value: 0.0, // End of this sleep stage
            extra_fields: HashMap::new(),
            metadata: end_metadata,
        });

        // Add a sleep session record with duration for Grafana
        let mut duration_metadata = HashMap::new();
        duration_metadata.insert("app_name".to_string(), app_name.clone());
        duration_metadata.insert("stage".to_string(), stage_description.to_string());
        duration_metadata.insert("stage_type".to_string(), stage_type.to_string());
        duration_metadata.insert("record_subtype".to_string(), "duration".to_string());

        // Additional point for duration - can be used with Grafana Bar Gauge
        results.push(HealthRecord {
            record_type: "SleepDuration".to_string(),
            timestamp: start_timestamp,
            value: duration_minutes, // Duration in minutes for bar charts
            extra_fields: HashMap::new(),
            metadata: duration_metadata,
        });

        // Add a sleep state point for continuous state visualization
        let mut state_metadata = HashMap::new();
        state_metadata.insert("app_name".to_string(), app_name);
        state_metadata.insert("stage".to_string(), stage_description.to_string());
        state_metadata.insert("stage_type".to_string(), stage_type.to_string());

        // State point for Grafana State Timeline visualization
        results.push(HealthRecord {
            record_type: "SleepState".to_string(),
            timestamp: start_timestamp,
            value: stage_value, // Numeric value representing the sleep stage
            extra_fields: HashMap::new(),
            metadata: state_metadata,
        });

        Ok(results)
    }

    /// Retrieves weight data after a specific timestamp
    pub fn get_weight_since(
        &self,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<HealthRecord>, Box<dyn Error>> {
        if !self.db_exists() {
            return Err(format!("Database file does not exist: {}", self.db_path).into());
        }

        let conn = self.open_connection()?;
        let mut records = Vec::new();

        // Query for weight records
        let query = match since {
            Some(timestamp) => {
                let _unix_timestamp = timestamp.timestamp_millis();
                "SELECT wr.time, wr.weight, ai.app_name
                 FROM weight_record_table wr
                 LEFT JOIN application_info_table ai ON wr.app_info_id = ai.row_id
                 WHERE wr.time > ? 
                 ORDER BY wr.time ASC"
                    .to_string()
            }
            None => "SELECT wr.time, wr.weight, ai.app_name
                 FROM weight_record_table wr
                 LEFT JOIN application_info_table ai ON wr.app_info_id = ai.row_id
                 ORDER BY wr.time ASC"
                .to_string(),
        };

        let mut stmt = match conn.prepare(&query) {
            Ok(stmt) => stmt,
            Err(e) => {
                // If the table doesn't exist yet, return empty results
                if e.to_string().contains("no such table") {
                    return Ok(Vec::new());
                }
                return Err(Box::new(e));
            }
        };

        let mut rows = match since {
            Some(timestamp) => {
                let unix_timestamp = timestamp.timestamp_millis();
                stmt.query([unix_timestamp])?
            }
            None => stmt.query([])?,
        };

        while let Some(row_result) = rows.next()? {
            match self.map_weight_row(row_result) {
                Ok(record) => records.push(record),
                Err(e) => eprintln!("Error reading weight record: {}", e),
            }
        }

        Ok(records)
    }

    /// Maps a database row to a Weight HealthRecord
    fn map_weight_row(&self, row: &Row) -> SqliteResult<HealthRecord> {
        let time_millis: i64 = row.get(0)?;
        let weight_value: f64 = row.get(1)?;
        let app_name: String = row.get(2).unwrap_or_else(|_| "unknown".to_string());

        let timestamp = Utc
            .timestamp_millis_opt(time_millis)
            .single()
            .unwrap_or_else(Utc::now);

        let mut metadata = HashMap::new();
        metadata.insert("app_name".to_string(), app_name);
        metadata.insert("unit".to_string(), "g".to_string());

        Ok(HealthRecord {
            record_type: "Weight".to_string(),
            timestamp,
            value: weight_value,
            extra_fields: HashMap::new(),
            metadata,
        })
    }

    /// Retrieves active calories data after a specific timestamp
    pub fn get_active_calories_since(
        &self,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<HealthRecord>, Box<dyn Error>> {
        if !self.db_exists() {
            return Err(format!("Database file does not exist: {}", self.db_path).into());
        }

        let conn = self.open_connection()?;
        let mut records = Vec::new();

        // Query for active calories records
        let query = match since {
            Some(timestamp) => {
                let _unix_timestamp = timestamp.timestamp_millis();
                "SELECT acb.start_time, acb.end_time, acb.energy, ai.app_name
                 FROM active_calories_burned_record_table acb
                 LEFT JOIN application_info_table ai ON acb.app_info_id = ai.row_id
                 WHERE acb.start_time > ? 
                 ORDER BY acb.start_time ASC"
                    .to_string()
            }
            None => "SELECT acb.start_time, acb.end_time, acb.energy, ai.app_name
                 FROM active_calories_burned_record_table acb
                 LEFT JOIN application_info_table ai ON acb.app_info_id = ai.row_id
                 ORDER BY acb.start_time ASC"
                .to_string(),
        };

        let mut stmt = match conn.prepare(&query) {
            Ok(stmt) => stmt,
            Err(e) => {
                // If the table doesn't exist yet, return empty results
                if e.to_string().contains("no such table") {
                    return Ok(Vec::new());
                }
                return Err(Box::new(e));
            }
        };

        let mut rows = match since {
            Some(timestamp) => {
                let unix_timestamp = timestamp.timestamp_millis();
                stmt.query([unix_timestamp])?
            }
            None => stmt.query([])?,
        };

        while let Some(row_result) = rows.next()? {
            match self.map_active_calories_row(row_result) {
                Ok(record) => records.push(record),
                Err(e) => eprintln!("Error reading active calories record: {}", e),
            }
        }

        Ok(records)
    }

    /// Maps a database row to an ActiveCalories HealthRecord
    fn map_active_calories_row(&self, row: &Row) -> SqliteResult<HealthRecord> {
        let start_time_millis: i64 = row.get(0)?;
        let end_time_millis: i64 = row.get(1)?;
        let energy_value: f64 = row.get(2)?;
        let app_name: String = row.get(3).unwrap_or_else(|_| "unknown".to_string());

        let timestamp = Utc
            .timestamp_millis_opt(start_time_millis)
            .single()
            .unwrap_or_else(Utc::now);

        // Calculate duration in minutes
        let duration_millis = end_time_millis - start_time_millis;
        let duration_minutes = duration_millis as f64 / (1000.0 * 60.0);

        let mut metadata = HashMap::new();
        metadata.insert("app_name".to_string(), app_name);
        metadata.insert("unit".to_string(), "kcal".to_string());
        metadata.insert("duration_minutes".to_string(), duration_minutes.to_string());
        metadata.insert(
            "end_time".to_string(),
            Utc.timestamp_millis_opt(end_time_millis)
                .single()
                .unwrap_or_else(Utc::now)
                .to_rfc3339(),
        );

        Ok(HealthRecord {
            record_type: "ActiveCalories".to_string(),
            timestamp,
            value: energy_value,
            extra_fields: HashMap::new(),
            metadata,
        })
    }

    /// Retrieves total calories burned data after a specific timestamp
    pub fn get_total_calories_since(
        &self,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<HealthRecord>, Box<dyn Error>> {
        if !self.db_exists() {
            return Err(format!("Database file does not exist: {}", self.db_path).into());
        }

        let conn = self.open_connection()?;
        let mut records = Vec::new();

        // Query for total calories records
        let query = match since {
            Some(timestamp) => {
                let _unix_timestamp = timestamp.timestamp_millis();
                "SELECT tcb.start_time, tcb.end_time, tcb.energy, ai.app_name
                 FROM total_calories_burned_record_table tcb
                 LEFT JOIN application_info_table ai ON tcb.app_info_id = ai.row_id
                 WHERE tcb.start_time > ? 
                 ORDER BY tcb.start_time ASC"
                    .to_string()
            }
            None => "SELECT tcb.start_time, tcb.end_time, tcb.energy, ai.app_name
                 FROM total_calories_burned_record_table tcb
                 LEFT JOIN application_info_table ai ON tcb.app_info_id = ai.row_id
                 ORDER BY tcb.start_time ASC"
                .to_string(),
        };

        let mut stmt = match conn.prepare(&query) {
            Ok(stmt) => stmt,
            Err(e) => {
                // If the table doesn't exist yet, return empty results
                if e.to_string().contains("no such table") {
                    return Ok(Vec::new());
                }
                return Err(Box::new(e));
            }
        };

        let mut rows = match since {
            Some(timestamp) => {
                let unix_timestamp = timestamp.timestamp_millis();
                stmt.query([unix_timestamp])?
            }
            None => stmt.query([])?,
        };

        while let Some(row_result) = rows.next()? {
            match self.map_total_calories_row(row_result) {
                Ok(record) => records.push(record),
                Err(e) => eprintln!("Error reading total calories record: {}", e),
            }
        }

        Ok(records)
    }

    /// Maps a database row to a TotalCalories HealthRecord
    fn map_total_calories_row(&self, row: &Row) -> SqliteResult<HealthRecord> {
        let start_time_millis: i64 = row.get(0)?;
        let end_time_millis: i64 = row.get(1)?;
        let energy_value: f64 = row.get(2)?;
        let app_name: String = row.get(3).unwrap_or_else(|_| "unknown".to_string());

        let start_timestamp = Utc
            .timestamp_millis_opt(start_time_millis)
            .single()
            .unwrap_or_else(Utc::now);

        // Calculate duration in hours for metadata
        let duration_millis = end_time_millis - start_time_millis;
        let duration_hours = duration_millis as f64 / (1000.0 * 60.0 * 60.0);

        let mut metadata = HashMap::new();
        metadata.insert("app_name".to_string(), app_name);
        metadata.insert("unit".to_string(), "calories".to_string());
        metadata.insert("duration_hours".to_string(), duration_hours.to_string());
        metadata.insert(
            "start_time_millis".to_string(),
            start_time_millis.to_string(),
        );
        metadata.insert("end_time_millis".to_string(), end_time_millis.to_string());

        Ok(HealthRecord {
            record_type: "TotalCalories".to_string(),
            timestamp: start_timestamp,
            value: energy_value,
            extra_fields: HashMap::new(),
            metadata,
        })
    }

    /// Retrieves basal metabolic rate data after a specific timestamp
    pub fn get_basal_metabolic_rate_since(
        &self,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<HealthRecord>, Box<dyn Error>> {
        if !self.db_exists() {
            return Err(format!("Database file does not exist: {}", self.db_path).into());
        }

        let conn = self.open_connection()?;
        let mut records = Vec::new();

        // Query for basal metabolic rate records
        let query = match since {
            Some(timestamp) => {
                let _unix_timestamp = timestamp.timestamp_millis();
                "SELECT bmr.time, bmr.basal_metabolic_rate, ai.app_name
                 FROM basal_metabolic_rate_record_table bmr
                 LEFT JOIN application_info_table ai ON bmr.app_info_id = ai.row_id
                 WHERE bmr.time > ? 
                 ORDER BY bmr.time ASC"
                    .to_string()
            }
            None => "SELECT bmr.time, bmr.basal_metabolic_rate, ai.app_name
                 FROM basal_metabolic_rate_record_table bmr
                 LEFT JOIN application_info_table ai ON bmr.app_info_id = ai.row_id
                 ORDER BY bmr.time ASC"
                .to_string(),
        };

        let mut stmt = match conn.prepare(&query) {
            Ok(stmt) => stmt,
            Err(e) => {
                // If the table doesn't exist yet, return empty results
                if e.to_string().contains("no such table") {
                    return Ok(Vec::new());
                }
                return Err(Box::new(e));
            }
        };

        let mut rows = match since {
            Some(timestamp) => {
                let unix_timestamp = timestamp.timestamp_millis();
                stmt.query([unix_timestamp])?
            }
            None => stmt.query([])?,
        };

        while let Some(row_result) = rows.next()? {
            match self.map_basal_metabolic_rate_row(row_result) {
                Ok(record) => records.push(record),
                Err(e) => eprintln!("Error reading basal metabolic rate record: {}", e),
            }
        }

        Ok(records)
    }

    /// Maps a database row to a BasalMetabolicRate HealthRecord
    fn map_basal_metabolic_rate_row(&self, row: &Row) -> SqliteResult<HealthRecord> {
        let time_millis: i64 = row.get(0)?;
        let bmr_value: f64 = row.get(1)?;
        let app_name: String = row.get(2).unwrap_or_else(|_| "unknown".to_string());

        let timestamp = Utc
            .timestamp_millis_opt(time_millis)
            .single()
            .unwrap_or_else(Utc::now);

        let mut metadata = HashMap::new();
        metadata.insert("app_name".to_string(), app_name);
        metadata.insert("unit".to_string(), "calories_per_day".to_string());

        Ok(HealthRecord {
            record_type: "BasalMetabolicRate".to_string(),
            timestamp,
            value: bmr_value,
            extra_fields: HashMap::new(),
            metadata,
        })
    }

    /// Retrieves body fat percentage data after a specific timestamp
    pub fn get_body_fat_since(
        &self,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<HealthRecord>, Box<dyn Error>> {
        if !self.db_exists() {
            return Err(format!("Database file does not exist: {}", self.db_path).into());
        }

        let conn = self.open_connection()?;
        let mut records = Vec::new();

        // Query for body fat records
        let query = match since {
            Some(timestamp) => {
                let _unix_timestamp = timestamp.timestamp_millis();
                "SELECT bf.time, bf.percentage, ai.app_name
                 FROM body_fat_record_table bf
                 LEFT JOIN application_info_table ai ON bf.app_info_id = ai.row_id
                 WHERE bf.time > ? 
                 ORDER BY bf.time ASC"
                    .to_string()
            }
            None => "SELECT bf.time, bf.percentage, ai.app_name
                 FROM body_fat_record_table bf
                 LEFT JOIN application_info_table ai ON bf.app_info_id = ai.row_id
                 ORDER BY bf.time ASC"
                .to_string(),
        };

        let mut stmt = match conn.prepare(&query) {
            Ok(stmt) => stmt,
            Err(e) => {
                // If the table doesn't exist yet, return empty results
                if e.to_string().contains("no such table") {
                    return Ok(Vec::new());
                }
                return Err(Box::new(e));
            }
        };

        let mut rows = match since {
            Some(timestamp) => {
                let unix_timestamp = timestamp.timestamp_millis();
                stmt.query([unix_timestamp])?
            }
            None => stmt.query([])?,
        };

        while let Some(row_result) = rows.next()? {
            match self.map_body_fat_row(row_result) {
                Ok(record) => records.push(record),
                Err(e) => eprintln!("Error reading body fat record: {}", e),
            }
        }

        Ok(records)
    }

    /// Maps a database row to a BodyFat HealthRecord
    fn map_body_fat_row(&self, row: &Row) -> SqliteResult<HealthRecord> {
        let time_millis: i64 = row.get(0)?;
        let percentage_value: f64 = row.get(1)?;
        let app_name: String = row.get(2).unwrap_or_else(|_| "unknown".to_string());

        let timestamp = Utc
            .timestamp_millis_opt(time_millis)
            .single()
            .unwrap_or_else(Utc::now);

        let mut metadata = HashMap::new();
        metadata.insert("app_name".to_string(), app_name);
        metadata.insert("unit".to_string(), "percentage".to_string());

        Ok(HealthRecord {
            record_type: "BodyFat".to_string(),
            timestamp,
            value: percentage_value,
            extra_fields: HashMap::new(),
            metadata,
        })
    }

    /// Retrieves exercise session data after a specific timestamp
    pub fn get_exercise_sessions_since(
        &self,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<HealthRecord>, Box<dyn Error>> {
        if !self.db_exists() {
            return Err(format!("Database file does not exist: {}", self.db_path).into());
        }

        let conn = self.open_connection()?;
        let mut records = Vec::new();

        // Query for exercise session records.
        //
        // The calorie subquery only returns a value when there is a *reliable*
        // per-workout calorie figure:
        //   * Strava rows, matched 1:1 by their client_record_id
        //     ("strava-exercise-N" -> "strava-calories-N"), or
        //   * any other app whose calorie row has the exact same start and end
        //     timestamps as the session.
        // Google Fit / Health write coarse overlapping streams (and 15-min BMR
        // buckets) rather than per-workout values, so they deliberately do not
        // produce a figure here. `energy` is stored in joules.
        let calorie_subquery = "
              (SELECT t.energy
                 FROM total_calories_burned_record_table t
                WHERE (
                        (es.client_record_id LIKE 'strava-exercise-%'
                         AND t.client_record_id = 'strava-calories-'
                                || substr(es.client_record_id, length('strava-exercise-') + 1))
                        OR
                        ((es.client_record_id IS NULL
                          OR es.client_record_id NOT LIKE 'strava-%')
                         AND t.start_time = es.start_time
                         AND t.end_time = es.end_time)
                      )
                LIMIT 1)";

        let query = match since {
            Some(timestamp) => {
                let _unix_timestamp = timestamp.timestamp_millis();
                format!(
                    "SELECT es.start_time, es.end_time, es.exercise_type, es.title, ai.app_name, {calorie_subquery}
                     FROM exercise_session_record_table es
                     LEFT JOIN application_info_table ai ON es.app_info_id = ai.row_id
                     WHERE es.start_time > ?
                     ORDER BY es.start_time ASC"
                )
            }
            None => format!(
                "SELECT es.start_time, es.end_time, es.exercise_type, es.title, ai.app_name, {calorie_subquery}
                 FROM exercise_session_record_table es
                 LEFT JOIN application_info_table ai ON es.app_info_id = ai.row_id
                 ORDER BY es.start_time ASC"
            ),
        };

        let mut stmt = match conn.prepare(&query) {
            Ok(stmt) => stmt,
            Err(e) => {
                // If the table doesn't exist yet, return empty results
                if e.to_string().contains("no such table") {
                    return Ok(Vec::new());
                }
                return Err(Box::new(e));
            }
        };

        let mut rows = match since {
            Some(timestamp) => {
                let unix_timestamp = timestamp.timestamp_millis();
                stmt.query([unix_timestamp])?
            }
            None => stmt.query([])?,
        };

        while let Some(row_result) = rows.next()? {
            match self.map_exercise_session_row(row_result) {
                Ok(record) => records.push(record),
                Err(e) => eprintln!("Error reading exercise session record: {}", e),
            }
        }

        Ok(records)
    }

    /// Maps a database row to an ExerciseSession HealthRecord
    fn map_exercise_session_row(&self, row: &Row) -> SqliteResult<HealthRecord> {
        let start_time_millis: i64 = row.get(0)?;
        let end_time_millis: i64 = row.get(1)?;
        let exercise_type: i64 = row.get(2)?;
        let title: String = row.get(3).unwrap_or_else(|_| "Unknown".to_string());
        let app_name: String = row.get(4).unwrap_or_else(|_| "unknown".to_string());
        let calorie_energy: Option<f64> = row.get(5).ok();

        let start_timestamp = Utc
            .timestamp_millis_opt(start_time_millis)
            .single()
            .unwrap_or_else(Utc::now);

        // Calculate duration in minutes
        let duration_millis = end_time_millis - start_time_millis;
        let duration_minutes = duration_millis as f64 / (1000.0 * 60.0);

        // Per-workout calories in kcal. Only present when a reliable source
        // exists (see the calorie subquery in get_exercise_sessions_since).
        let mut extra_fields = HashMap::new();
        if let Some(energy_joules) = calorie_energy {
            extra_fields.insert("calories".to_string(), energy_joules / 4184.0);
        }

        let mut metadata = HashMap::new();
        metadata.insert("app_name".to_string(), app_name);
        metadata.insert("exercise_type".to_string(), exercise_type.to_string());
        metadata.insert("title".to_string(), title);
        metadata.insert("duration_minutes".to_string(), duration_minutes.to_string());
        metadata.insert(
            "start_time_millis".to_string(),
            start_time_millis.to_string(),
        );
        metadata.insert("end_time_millis".to_string(), end_time_millis.to_string());
        metadata.insert("unit".to_string(), "minutes".to_string());

        Ok(HealthRecord {
            record_type: "ExerciseSession".to_string(),
            timestamp: start_timestamp,
            value: duration_minutes, // Use duration as the value for visualization
            extra_fields,
            metadata,
        })
    }

    /// Retrieves resting heart rate data after a specific timestamp
    pub fn get_resting_heart_rate_since(
        &self,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<HealthRecord>, Box<dyn Error>> {
        if !self.db_exists() {
            return Err(format!("Database file does not exist: {}", self.db_path).into());
        }

        let conn = self.open_connection()?;
        let mut records = Vec::new();

        // Query for resting heart rate records
        let query = match since {
            Some(_timestamp) => "SELECT rhr.time, rhr.beats_per_minute, ai.app_name
                  FROM resting_heart_rate_record_table rhr
                  LEFT JOIN application_info_table ai ON rhr.app_info_id = ai.row_id
                  WHERE rhr.time > ?
                  ORDER BY rhr.time ASC"
                .to_string(),
            None => "SELECT rhr.time, rhr.beats_per_minute, ai.app_name
                  FROM resting_heart_rate_record_table rhr
                  LEFT JOIN application_info_table ai ON rhr.app_info_id = ai.row_id
                  ORDER BY rhr.time ASC"
                .to_string(),
        };

        let mut stmt = match conn.prepare(&query) {
            Ok(stmt) => stmt,
            Err(e) => {
                // If the table doesn't exist yet, return empty results
                if e.to_string().contains("no such table") {
                    return Ok(Vec::new());
                }
                return Err(Box::new(e));
            }
        };

        let mut rows = match since {
            Some(timestamp) => {
                let unix_timestamp = timestamp.timestamp_millis();
                stmt.query([unix_timestamp])?
            }
            None => stmt.query([])?,
        };

        while let Some(row_result) = rows.next()? {
            match self.map_resting_heart_rate_row(row_result) {
                Ok(record) => records.push(record),
                Err(e) => eprintln!("Error reading resting heart rate record: {}", e),
            }
        }

        Ok(records)
    }

    /// Maps a database row to a RestingHeartRate HealthRecord
    fn map_resting_heart_rate_row(&self, row: &Row) -> SqliteResult<HealthRecord> {
        let time_millis: i64 = row.get(0)?;
        let value: i64 = row.get(1)?; // beats_per_minute is an INTEGER in the schema
        let app_name: String = row.get(2).unwrap_or_else(|_| "unknown".to_string());

        let timestamp = Utc
            .timestamp_millis_opt(time_millis)
            .single()
            .unwrap_or_else(Utc::now);

        let mut metadata = HashMap::new();
        metadata.insert("app_name".to_string(), app_name);
        metadata.insert("unit".to_string(), "bpm".to_string());

        Ok(HealthRecord {
            record_type: "RestingHeartRate".to_string(),
            timestamp,
            value: value as f64, // Convert INTEGER to f64
            extra_fields: HashMap::new(),
            metadata,
        })
    }

    /// Retrieves heart rate variability (RMSSD) data after a specific timestamp
    pub fn get_heart_rate_variability_since(
        &self,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<HealthRecord>, Box<dyn Error>> {
        if !self.db_exists() {
            return Err(format!("Database file does not exist: {}", self.db_path).into());
        }

        let conn = self.open_connection()?;
        let mut records = Vec::new();

        // Query for heart rate variability (RMSSD) records
        let query = match since {
            Some(_timestamp) => "SELECT hrv.time, hrv.heart_rate_variability_millis, ai.app_name
                  FROM heart_rate_variability_rmssd_record_table hrv
                  LEFT JOIN application_info_table ai ON hrv.app_info_id = ai.row_id
                  WHERE hrv.time > ?
                  ORDER BY hrv.time ASC"
                .to_string(),
            None => "SELECT hrv.time, hrv.heart_rate_variability_millis, ai.app_name
                  FROM heart_rate_variability_rmssd_record_table hrv
                  LEFT JOIN application_info_table ai ON hrv.app_info_id = ai.row_id
                  ORDER BY hrv.time ASC"
                .to_string(),
        };

        let mut stmt = match conn.prepare(&query) {
            Ok(stmt) => stmt,
            Err(e) => {
                // If the table doesn't exist yet, return empty results
                if e.to_string().contains("no such table") {
                    return Ok(Vec::new());
                }
                return Err(Box::new(e));
            }
        };

        let mut rows = match since {
            Some(timestamp) => {
                let unix_timestamp = timestamp.timestamp_millis();
                stmt.query([unix_timestamp])?
            }
            None => stmt.query([])?,
        };

        while let Some(row_result) = rows.next()? {
            match self.map_heart_rate_variability_row(row_result) {
                Ok(record) => records.push(record),
                Err(e) => eprintln!("Error reading heart rate variability record: {}", e),
            }
        }

        Ok(records)
    }

    /// Maps a database row to a HeartRateVariability HealthRecord
    fn map_heart_rate_variability_row(&self, row: &Row) -> SqliteResult<HealthRecord> {
        let time_millis: i64 = row.get(0)?;
        let rmssd: Option<f64> = row.get(1).ok();
        let app_name: String = row.get(2).unwrap_or_else(|_| "unknown".to_string());

        let timestamp = Utc
            .timestamp_millis_opt(time_millis)
            .single()
            .unwrap_or_else(Utc::now);

        let mut metadata = HashMap::new();
        metadata.insert("app_name".to_string(), app_name);
        metadata.insert("unit".to_string(), "ms".to_string());
        metadata.insert("measure".to_string(), "rmssd".to_string());

        Ok(HealthRecord {
            record_type: "HeartRateVariability".to_string(),
            timestamp,
            value: rmssd.unwrap_or(0.0),
            extra_fields: HashMap::new(),
            metadata,
        })
    }

    /// Retrieves distance data after a specific timestamp
    pub fn get_distance_since(
        &self,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<HealthRecord>, Box<dyn Error>> {
        if !self.db_exists() {
            return Err(format!("Database file does not exist: {}", self.db_path).into());
        }

        let conn = self.open_connection()?;
        let mut records = Vec::new();

        // Query for distance records
        let query = match since {
            Some(_timestamp) => "SELECT d.start_time, d.end_time, d.distance, ai.app_name
                  FROM distance_record_table d
                  LEFT JOIN application_info_table ai ON d.app_info_id = ai.row_id
                  WHERE d.start_time > ?
                  ORDER BY d.start_time ASC"
                .to_string(),
            None => "SELECT d.start_time, d.end_time, d.distance, ai.app_name
                  FROM distance_record_table d
                  LEFT JOIN application_info_table ai ON d.app_info_id = ai.row_id
                  ORDER BY d.start_time ASC"
                .to_string(),
        };

        let mut stmt = match conn.prepare(&query) {
            Ok(stmt) => stmt,
            Err(e) => {
                // If the table doesn't exist yet, return empty results
                if e.to_string().contains("no such table") {
                    return Ok(Vec::new());
                }
                return Err(Box::new(e));
            }
        };

        let mut rows = match since {
            Some(timestamp) => {
                let unix_timestamp = timestamp.timestamp_millis();
                stmt.query([unix_timestamp])?
            }
            None => stmt.query([])?,
        };

        while let Some(row_result) = rows.next()? {
            match self.map_distance_row(row_result) {
                Ok(record) => records.push(record),
                Err(e) => eprintln!("Error reading distance record: {}", e),
            }
        }

        Ok(records)
    }

    /// Maps a database row to a Distance HealthRecord
    fn map_distance_row(&self, row: &Row) -> SqliteResult<HealthRecord> {
        let start_time_millis: i64 = row.get(0)?;
        let end_time_millis: i64 = row.get(1)?;
        let distance: Option<f64> = row.get(2).ok();
        let app_name: String = row.get(3).unwrap_or_else(|_| "unknown".to_string());

        let timestamp = Utc
            .timestamp_millis_opt(start_time_millis)
            .single()
            .unwrap_or_else(Utc::now);

        let duration_millis = end_time_millis - start_time_millis;
        let duration_minutes = duration_millis as f64 / (1000.0 * 60.0);

        let mut metadata = HashMap::new();
        metadata.insert("app_name".to_string(), app_name);
        metadata.insert("unit".to_string(), "m".to_string());
        metadata.insert("duration_minutes".to_string(), duration_minutes.to_string());
        metadata.insert(
            "end_time".to_string(),
            Utc.timestamp_millis_opt(end_time_millis)
                .single()
                .unwrap_or_else(Utc::now)
                .to_rfc3339(),
        );

        Ok(HealthRecord {
            record_type: "Distance".to_string(),
            timestamp,
            value: distance.unwrap_or(0.0),
            extra_fields: HashMap::new(),
            metadata,
        })
    }

    /// Retrieves speed data after a specific timestamp
    pub fn get_speed_since(
        &self,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<HealthRecord>, Box<dyn Error>> {
        if !self.db_exists() {
            return Err(format!("Database file does not exist: {}", self.db_path).into());
        }

        let conn = self.open_connection()?;
        let mut records = Vec::new();

        // Query for speed records. The series table is lowercase while the
        // top-level record table uses a capitalized name in the Health Connect
        // export (speed_record_table -> SpeedRecordTable).
        let query = match since {
            Some(_timestamp) => "SELECT s.epoch_millis, s.speed, ai.app_name
                  FROM speed_record_table s
                  LEFT JOIN SpeedRecordTable srt ON s.parent_key = srt.row_id
                  LEFT JOIN application_info_table ai ON srt.app_info_id = ai.row_id
                  WHERE s.epoch_millis > ?
                  ORDER BY s.epoch_millis ASC"
                .to_string(),
            None => "SELECT s.epoch_millis, s.speed, ai.app_name
                  FROM speed_record_table s
                  LEFT JOIN SpeedRecordTable srt ON s.parent_key = srt.row_id
                  LEFT JOIN application_info_table ai ON srt.app_info_id = ai.row_id
                  ORDER BY s.epoch_millis ASC"
                .to_string(),
        };

        let mut stmt = match conn.prepare(&query) {
            Ok(stmt) => stmt,
            Err(e) => {
                // If the table doesn't exist yet, return empty results
                if e.to_string().contains("no such table") {
                    return Ok(Vec::new());
                }
                return Err(Box::new(e));
            }
        };

        let mut rows = match since {
            Some(timestamp) => {
                let unix_timestamp = timestamp.timestamp_millis();
                stmt.query([unix_timestamp])?
            }
            None => stmt.query([])?,
        };

        while let Some(row_result) = rows.next()? {
            match self.map_speed_row(row_result) {
                Ok(record) => records.push(record),
                Err(e) => eprintln!("Error reading speed record: {}", e),
            }
        }

        Ok(records)
    }

    /// Maps a database row to a Speed HealthRecord
    fn map_speed_row(&self, row: &Row) -> SqliteResult<HealthRecord> {
        let time_millis: i64 = row.get(0)?;
        let speed: Option<f64> = row.get(1).ok();
        let app_name: String = row.get(2).unwrap_or_else(|_| "unknown".to_string());

        let timestamp = Utc
            .timestamp_millis_opt(time_millis)
            .single()
            .unwrap_or_else(Utc::now);

        let mut metadata = HashMap::new();
        metadata.insert("app_name".to_string(), app_name);
        metadata.insert("unit".to_string(), "m/s".to_string());

        Ok(HealthRecord {
            record_type: "Speed".to_string(),
            timestamp,
            value: speed.unwrap_or(0.0),
            extra_fields: HashMap::new(),
            metadata,
        })
    }

    /// Retrieves activity intensity data after a specific timestamp
    pub fn get_activity_intensity_since(
        &self,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<HealthRecord>, Box<dyn Error>> {
        if !self.db_exists() {
            return Err(format!("Database file does not exist: {}", self.db_path).into());
        }

        let conn = self.open_connection()?;
        let mut records = Vec::new();

        // Query for activity intensity records
        let query = match since {
            Some(_timestamp) => "SELECT aic.start_time, aic.end_time, aic.type, ai.app_name
                  FROM activity_intensity_record_table aic
                  LEFT JOIN application_info_table ai ON aic.app_info_id = ai.row_id
                  WHERE aic.start_time > ?
                  ORDER BY aic.start_time ASC"
                .to_string(),
            None => "SELECT aic.start_time, aic.end_time, aic.type, ai.app_name
                  FROM activity_intensity_record_table aic
                  LEFT JOIN application_info_table ai ON aic.app_info_id = ai.row_id
                  ORDER BY aic.start_time ASC"
                .to_string(),
        };

        let mut stmt = match conn.prepare(&query) {
            Ok(stmt) => stmt,
            Err(e) => {
                // If the table doesn't exist yet, return empty results
                if e.to_string().contains("no such table") {
                    return Ok(Vec::new());
                }
                return Err(Box::new(e));
            }
        };

        let mut rows = match since {
            Some(timestamp) => {
                let unix_timestamp = timestamp.timestamp_millis();
                stmt.query([unix_timestamp])?
            }
            None => stmt.query([])?,
        };

        while let Some(row_result) = rows.next()? {
            match self.map_activity_intensity_row(row_result) {
                Ok(record) => records.push(record),
                Err(e) => eprintln!("Error reading activity intensity record: {}", e),
            }
        }

        Ok(records)
    }

    /// Maps a database row to an ActivityIntensity HealthRecord
    fn map_activity_intensity_row(&self, row: &Row) -> SqliteResult<HealthRecord> {
        let start_time_millis: i64 = row.get(0)?;
        let end_time_millis: i64 = row.get(1)?;
        let intensity_type: i64 = row.get(2)?;
        let app_name: String = row.get(3).unwrap_or_else(|_| "unknown".to_string());

        let timestamp = Utc
            .timestamp_millis_opt(start_time_millis)
            .single()
            .unwrap_or_else(Utc::now);

        let duration_millis = end_time_millis - start_time_millis;
        let duration_minutes = duration_millis as f64 / (1000.0 * 60.0);

        let mut metadata = HashMap::new();
        metadata.insert("app_name".to_string(), app_name);
        metadata.insert("intensity_type".to_string(), intensity_type.to_string());
        metadata.insert("duration_minutes".to_string(), duration_minutes.to_string());

        Ok(HealthRecord {
            record_type: "ActivityIntensity".to_string(),
            timestamp,
            value: intensity_type as f64,
            extra_fields: HashMap::new(),
            metadata,
        })
    }

    /// Retrieves skin temperature data after a specific timestamp
    pub fn get_skin_temperature_since(
        &self,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<HealthRecord>, Box<dyn Error>> {
        if !self.db_exists() {
            return Err(format!("Database file does not exist: {}", self.db_path).into());
        }

        let conn = self.open_connection()?;
        let mut records = Vec::new();

        // Query for skin temperature records. The baseline value is often not
        // populated in exports, so the delta from baseline (in the child table)
        // is used as the meaningful value.
        let query = match since {
            Some(_timestamp) => {
                "SELECT st.start_time, st.end_time, st.baseline, d.delta, ai.app_name
                  FROM skin_temperature_record_table st
                  LEFT JOIN skin_temperature_delta_table d ON st.row_id = d.parent_key
                  LEFT JOIN application_info_table ai ON st.app_info_id = ai.row_id
                  WHERE st.start_time > ?
                  ORDER BY st.start_time ASC"
                    .to_string()
            }
            None => "SELECT st.start_time, st.end_time, st.baseline, d.delta, ai.app_name
                  FROM skin_temperature_record_table st
                  LEFT JOIN skin_temperature_delta_table d ON st.row_id = d.parent_key
                  LEFT JOIN application_info_table ai ON st.app_info_id = ai.row_id
                  ORDER BY st.start_time ASC"
                .to_string(),
        };

        let mut stmt = match conn.prepare(&query) {
            Ok(stmt) => stmt,
            Err(e) => {
                // If the table doesn't exist yet, return empty results
                if e.to_string().contains("no such table") {
                    return Ok(Vec::new());
                }
                return Err(Box::new(e));
            }
        };

        let mut rows = match since {
            Some(timestamp) => {
                let unix_timestamp = timestamp.timestamp_millis();
                stmt.query([unix_timestamp])?
            }
            None => stmt.query([])?,
        };

        while let Some(row_result) = rows.next()? {
            match self.map_skin_temperature_row(row_result) {
                Ok(record) => records.push(record),
                Err(e) => eprintln!("Error reading skin temperature record: {}", e),
            }
        }

        Ok(records)
    }

    /// Maps a database row to a SkinTemperature HealthRecord
    fn map_skin_temperature_row(&self, row: &Row) -> SqliteResult<HealthRecord> {
        let start_time_millis: i64 = row.get(0)?;
        let end_time_millis: i64 = row.get(1)?;
        let _baseline: Option<f64> = row.get(2).ok();
        let delta: Option<f64> = row.get(3).ok();
        let app_name: String = row.get(4).unwrap_or_else(|_| "unknown".to_string());

        let timestamp = Utc
            .timestamp_millis_opt(start_time_millis)
            .single()
            .unwrap_or_else(Utc::now);

        let duration_millis = end_time_millis - start_time_millis;
        let duration_minutes = duration_millis as f64 / (1000.0 * 60.0);

        let mut metadata = HashMap::new();
        metadata.insert("app_name".to_string(), app_name);
        metadata.insert("unit".to_string(), "delta_celsius".to_string());
        metadata.insert("duration_minutes".to_string(), duration_minutes.to_string());

        Ok(HealthRecord {
            record_type: "SkinTemperature".to_string(),
            timestamp,
            value: delta.unwrap_or(0.0),
            extra_fields: HashMap::new(),
            metadata,
        })
    }

    /// Retrieves nutrition data after a specific timestamp
    pub fn get_nutrition_since(
        &self,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<HealthRecord>, Box<dyn Error>> {
        if !self.db_exists() {
            return Err(format!("Database file does not exist: {}", self.db_path).into());
        }

        let conn = self.open_connection()?;
        let mut records = Vec::new();

        // Query for nutrition records - selecting key nutritional fields
        let query = match since {
            Some(_timestamp) => {
                "SELECT nr.start_time, nr.end_time, nr.energy, nr.total_carbohydrate, 
                        nr.protein, nr.total_fat, nr.saturated_fat, nr.unsaturated_fat,
                        nr.trans_fat, nr.cholesterol, nr.sodium, nr.potassium,
                        nr.total_carbohydrate, nr.dietary_fiber, nr.sugar, nr.calcium,
                        nr.vitamin_c, nr.iron, nr.meal_type, ai.app_name, nr.meal_name
                 FROM nutrition_record_table nr
                 LEFT JOIN application_info_table ai ON nr.app_info_id = ai.row_id
                 WHERE nr.start_time > ? 
                 ORDER BY nr.start_time ASC"
                    .to_string()
            }
            None => "SELECT nr.start_time, nr.end_time, nr.energy, nr.total_carbohydrate, 
                        nr.protein, nr.total_fat, nr.saturated_fat, nr.unsaturated_fat,
                        nr.trans_fat, nr.cholesterol, nr.sodium, nr.potassium,
                        nr.total_carbohydrate, nr.dietary_fiber, nr.sugar, nr.calcium,
                        nr.vitamin_c, nr.iron, nr.meal_type, ai.app_name, nr.meal_name
                 FROM nutrition_record_table nr
                 LEFT JOIN application_info_table ai ON nr.app_info_id = ai.row_id
                 ORDER BY nr.start_time ASC"
                .to_string(),
        };

        let mut stmt = match conn.prepare(&query) {
            Ok(stmt) => stmt,
            Err(e) => {
                // If the table doesn't exist yet, return empty results
                if e.to_string().contains("no such table") {
                    return Ok(Vec::new());
                }
                return Err(Box::new(e));
            }
        };

        let mut rows = match since {
            Some(timestamp) => {
                let unix_timestamp = timestamp.timestamp_millis();
                stmt.query([unix_timestamp])?
            }
            None => stmt.query([])?,
        };

        while let Some(row_result) = rows.next()? {
            match self.map_nutrition_row(row_result) {
                Ok(records_list) => records.extend(records_list),
                Err(e) => eprintln!("Error reading nutrition record: {}", e),
            }
        }

        Ok(records)
    }

    /// Maps a database row to multiple Nutrition HealthRecords (one for each nutrient)
    fn map_nutrition_row(&self, row: &Row) -> SqliteResult<Vec<HealthRecord>> {
        let start_time_millis: i64 = row.get(0)?;
        let _end_time_millis: i64 = row.get(1)?;
        let energy_kcal: Option<f64> = row.get(2).ok();
        let carbohydrate_total_g: Option<f64> = row.get(3).ok();
        let protein_g: Option<f64> = row.get(4).ok();
        let total_fat_g: Option<f64> = row.get(5).ok();
        let saturated_fat_g: Option<f64> = row.get(6).ok();
        let unsaturated_fat_g: Option<f64> = row.get(7).ok();
        let trans_fat_g: Option<f64> = row.get(8).ok();
        let cholesterol_mg: Option<f64> = row.get(9).ok();
        let sodium_mg: Option<f64> = row.get(10).ok();
        let potassium_mg: Option<f64> = row.get(11).ok();
        let total_carbohydrate_g: Option<f64> = row.get(12).ok();
        let dietary_fiber_g: Option<f64> = row.get(13).ok();
        let sugar_g: Option<f64> = row.get(14).ok();
        let calcium_mg: Option<f64> = row.get(15).ok();
        let vitamin_c_mg: Option<f64> = row.get(16).ok();
        let iron_mg: Option<f64> = row.get(17).ok();
        let meal_type: i64 = row.get(18)?;
        let app_name: String = row.get(19).unwrap_or_else(|_| "unknown".to_string());
        let meal_name: String = row.get(20).unwrap_or_else(|_| "unknown".to_string());

        let timestamp = Utc
            .timestamp_millis_opt(start_time_millis)
            .single()
            .unwrap_or_else(Utc::now);

        let mut records = Vec::new();

        // Helper closure to create nutrition records
        let mut create_nutrition_record = |nutrient_name: &str, value: Option<f64>, unit: &str| {
            if let Some(val) = value {
                // Convert from potential large units to standard units
                let converted_value = match unit {
                    "kcal" => {
                        // Energy appears to be in joules (very large numbers), convert to kcal
                        if val > 10000.0 {
                            val / 4184.0 // Convert joules to kcal (1 kcal = 4184 joules)
                        } else {
                            val
                        }
                    }
                    "g" | "mg" => {
                        // For nutrients, values might be in milligrams when they should be in grams
                        // If values are very large (> 1000 for things that should be in grams), convert
                        if unit == "g"
                            && val > 1000.0
                            && (nutrient_name.contains("Fat")
                                || nutrient_name.contains("Protein")
                                || nutrient_name.contains("Carbohydrate"))
                        {
                            val / 1000.0 // Convert mg to g
                        } else {
                            val
                        }
                    }
                    _ => val,
                };

                let mut metadata = HashMap::new();
                metadata.insert("app_name".to_string(), app_name.clone());
                metadata.insert("meal_type".to_string(), meal_type.to_string());
                metadata.insert("food_name".to_string(), meal_name.clone());
                metadata.insert("unit".to_string(), unit.to_string());
                metadata.insert("nutrient".to_string(), nutrient_name.to_string());

                records.push(HealthRecord {
                    record_type: format!("Nutrition_{}", nutrient_name),
                    timestamp,
                    value: converted_value,
                    extra_fields: HashMap::new(),
                    metadata,
                });
            }
        };

        // Create records for each nutrient that has a value
        create_nutrition_record("Energy", energy_kcal, "kcal");
        create_nutrition_record("Carbohydrate", carbohydrate_total_g, "g");
        create_nutrition_record("Protein", protein_g, "g");
        create_nutrition_record("TotalFat", total_fat_g, "g");
        create_nutrition_record("SaturatedFat", saturated_fat_g, "g");
        create_nutrition_record("UnsaturatedFat", unsaturated_fat_g, "g");
        create_nutrition_record("TransFat", trans_fat_g, "g");
        create_nutrition_record("Cholesterol", cholesterol_mg, "mg");
        create_nutrition_record("Sodium", sodium_mg, "mg");
        create_nutrition_record("Potassium", potassium_mg, "mg");
        create_nutrition_record("TotalCarbohydrate", total_carbohydrate_g, "g");
        create_nutrition_record("DietaryFiber", dietary_fiber_g, "g");
        create_nutrition_record("Sugar", sugar_g, "g");
        create_nutrition_record("Calcium", calcium_mg, "mg");
        create_nutrition_record("VitaminC", vitamin_c_mg, "mg");
        create_nutrition_record("Iron", iron_mg, "mg");

        Ok(records)
    }

    /// Retrieves nutrition data with gap-filling for a specified time range
    /// This method checks what data already exists in InfluxDB and only imports missing data points
    pub async fn get_nutrition_with_gap_filling(
        &self,
        influx_client: &crate::influx_client::InfluxClient,
        days_back: i64,
    ) -> Result<Vec<HealthRecord>, Box<dyn Error>> {
        if !self.db_exists() {
            return Err(format!("Database file does not exist: {}", self.db_path).into());
        }

        println!(
            "Starting nutrition gap-filling for the last {} days",
            days_back
        );

        // Get existing timestamps from InfluxDB
        let existing_timestamps = influx_client
            .get_existing_nutrition_timestamps(days_back)
            .await?;

        let conn = self.open_connection()?;
        let mut records = Vec::new();

        // Calculate the time range
        let end_time = Utc::now();
        let start_time = end_time - chrono::Duration::days(days_back);
        let start_timestamp_millis = start_time.timestamp_millis();

        println!();
        println!("📊 Nutrition Gap-Filling Analysis");
        println!("==================================");
        println!(
            "Time range: {} to {} ({} days)",
            start_time.format("%Y-%m-%d %H:%M:%S"),
            end_time.format("%Y-%m-%d %H:%M:%S"),
            days_back
        );
        println!(
            "InfluxDB existing meal timestamps: {}",
            existing_timestamps.len()
        );

        // First, count total nutrition records in the time range to show progress
        let count_query = "SELECT COUNT(*) FROM nutrition_record_table nr
                          WHERE nr.start_time >= ?";

        let total_db_records = match conn.prepare(count_query) {
            Ok(mut stmt) => stmt
                .query_row([start_timestamp_millis], |row| row.get::<_, i64>(0))
                .unwrap_or(0),
            Err(_) => 0,
        };

        println!(
            "SQLite database records (time range):   {}",
            total_db_records
        );
        println!();

        if total_db_records == 0 {
            println!("⚠️  No nutrition data found in SQLite database for the specified time range");
            return Ok(Vec::new());
        }

        println!("🔍 Processing nutrition records and checking for gaps...");

        // Query for nutrition records from the specified time range
        let query = "SELECT nr.start_time, nr.end_time, nr.energy, nr.total_carbohydrate, 
                        nr.protein, nr.total_fat, nr.saturated_fat, nr.unsaturated_fat,
                        nr.trans_fat, nr.cholesterol, nr.sodium, nr.potassium,
                        nr.total_carbohydrate, nr.dietary_fiber, nr.sugar, nr.calcium,
                        nr.vitamin_c, nr.iron, nr.meal_type, ai.app_name, nr.meal_name
                 FROM nutrition_record_table nr
                 LEFT JOIN application_info_table ai ON nr.app_info_id = ai.row_id
                 WHERE nr.start_time >= ?
                 ORDER BY nr.start_time ASC";

        let mut stmt = match conn.prepare(query) {
            Ok(stmt) => stmt,
            Err(e) => {
                // If the table doesn't exist, return empty results
                if e.to_string().contains("no such table") {
                    println!("Nutrition table not found in database");
                    return Ok(Vec::new());
                }
                return Err(Box::new(e));
            }
        };

        let mut rows = stmt.query([start_timestamp_millis])?;
        let mut total_count = 0;
        let mut new_count = 0;
        let mut duplicate_count = 0;
        let progress_interval = std::cmp::max(1, total_db_records / 10); // Show progress every 10%

        while let Some(row_result) = rows.next()? {
            total_count += 1;

            // Show progress every 10% or for smaller datasets, every 100 records
            if total_count % progress_interval == 0 || total_count % 100 == 0 {
                let progress_percent = (total_count as f64 / total_db_records as f64) * 100.0;
                println!(
                    "  Progress: {:.1}% ({}/{} records processed, {} gaps found so far)",
                    progress_percent, total_count, total_db_records, new_count
                );
            }

            // Get the timestamp from the row to check if it already exists
            let time_millis: i64 = row_result.get(0)?;

            // Check if this timestamp already exists in InfluxDB
            if existing_timestamps.contains(&time_millis) {
                duplicate_count += 1;
                continue; // Skip this record as it already exists
            }

            // This is a new record, add all its nutrition records to the import list
            match self.map_nutrition_row(row_result) {
                Ok(nutrition_records) => {
                    let nutrient_count = nutrition_records.len();
                    records.extend(nutrition_records);
                    new_count += nutrient_count;
                }
                Err(e) => eprintln!("Error reading nutrition record: {}", e),
            }
        }

        println!();
        println!("📈 Nutrition Gap-Filling Summary");
        println!("=================================");
        println!(
            "SQLite database meals (last {} days):   {}",
            days_back, total_count
        );
        println!(
            "InfluxDB existing meals:                 {}",
            duplicate_count
        );
        println!(
            "Gap-filled meals to import:              {}",
            (new_count / 16).max(1) // Approximate meals (16 nutrients per meal)
        );
        println!("Gap-filled nutrient records to import:  {}", new_count);
        println!();

        if total_count > 0 {
            let coverage_percent = (duplicate_count as f64 / total_count as f64) * 100.0;
            println!(
                "📊 Data Coverage: {:.1}% ({} of {} meals already in InfluxDB)",
                coverage_percent, duplicate_count, total_count
            );

            if new_count > 0 {
                println!(
                    "🔄 Action: {} new nutrition records will be imported to fill gaps",
                    new_count
                );
            } else {
                println!("✅ Action: No gaps found - all nutrition data is already in InfluxDB");
            }
        } else {
            println!("⚠️  No nutrition data found in SQLite database for the specified time range");
        }

        Ok(records)
    }

    /// Gets all available health data since a specific timestamp
    pub fn get_all_health_data_since(
        &self,
        since: Option<DateTime<Utc>>,
    ) -> Result<HashMap<String, Vec<HealthRecord>>, Box<dyn Error>> {
        let mut all_data = HashMap::new();

        // Get heart rate data
        match self.get_heart_rate_since(since) {
            Ok(records) => {
                if !records.is_empty() {
                    all_data.insert("HeartRate".to_string(), records);
                }
            }
            Err(e) => eprintln!("Error fetching heart rate data: {}", e),
        }

        // Get steps data
        match self.get_steps_since(since) {
            Ok(records) => {
                if !records.is_empty() {
                    all_data.insert("Steps".to_string(), records);
                }
            }
            Err(e) => eprintln!("Error fetching steps data: {}", e),
        }

        // Get sleep data - this now includes multiple record types
        match self.get_sleep_since(since) {
            Ok(records) => {
                if !records.is_empty() {
                    // Split sleep records by record_type
                    let mut sleep_records = Vec::new();
                    let mut sleep_duration_records = Vec::new();
                    let mut sleep_state_records = Vec::new();

                    for record in records {
                        match record.record_type.as_str() {
                            "Sleep" => sleep_records.push(record),
                            "SleepDuration" => sleep_duration_records.push(record),
                            "SleepState" => sleep_state_records.push(record),
                            _ => sleep_records.push(record), // Default case
                        }
                    }

                    // Add each record type to the map
                    if !sleep_records.is_empty() {
                        all_data.insert("Sleep".to_string(), sleep_records);
                    }
                    if !sleep_duration_records.is_empty() {
                        all_data.insert("SleepDuration".to_string(), sleep_duration_records);
                    }
                    if !sleep_state_records.is_empty() {
                        all_data.insert("SleepState".to_string(), sleep_state_records);
                    }
                }
            }
            Err(e) => eprintln!("Error fetching sleep data: {}", e),
        }

        // Get weight data
        match self.get_weight_since(since) {
            Ok(records) => {
                if !records.is_empty() {
                    all_data.insert("Weight".to_string(), records);
                }
            }
            Err(e) => eprintln!("Error fetching weight data: {}", e),
        }

        // Get active calories data
        match self.get_active_calories_since(since) {
            Ok(records) => {
                if !records.is_empty() {
                    all_data.insert("ActiveCalories".to_string(), records);
                }
            }
            Err(e) => eprintln!("Error fetching active calories data: {}", e),
        }

        // Get total calories data
        match self.get_total_calories_since(since) {
            Ok(records) => {
                if !records.is_empty() {
                    all_data.insert("TotalCalories".to_string(), records);
                }
            }
            Err(e) => eprintln!("Error fetching total calories data: {}", e),
        }

        // Get basal metabolic rate data
        match self.get_basal_metabolic_rate_since(since) {
            Ok(records) => {
                if !records.is_empty() {
                    all_data.insert("BasalMetabolicRate".to_string(), records);
                }
            }
            Err(e) => eprintln!("Error fetching basal metabolic rate data: {}", e),
        }

        // Get body fat data
        match self.get_body_fat_since(since) {
            Ok(records) => {
                if !records.is_empty() {
                    all_data.insert("BodyFat".to_string(), records);
                }
            }
            Err(e) => eprintln!("Error fetching body fat data: {}", e),
        }

        // Get exercise session data
        match self.get_exercise_sessions_since(since) {
            Ok(records) => {
                if !records.is_empty() {
                    all_data.insert("ExerciseSession".to_string(), records);
                }
            }
            Err(e) => eprintln!("Error fetching exercise session data: {}", e),
        }

        // Get resting heart rate data
        match self.get_resting_heart_rate_since(since) {
            Ok(records) => {
                if !records.is_empty() {
                    all_data.insert("RestingHeartRate".to_string(), records);
                }
            }
            Err(e) => eprintln!("Error fetching resting heart rate data: {}", e),
        }

        // Get heart rate variability data
        match self.get_heart_rate_variability_since(since) {
            Ok(records) => {
                if !records.is_empty() {
                    all_data.insert("HeartRateVariability".to_string(), records);
                }
            }
            Err(e) => eprintln!("Error fetching heart rate variability data: {}", e),
        }

        // Get distance data
        match self.get_distance_since(since) {
            Ok(records) => {
                if !records.is_empty() {
                    all_data.insert("Distance".to_string(), records);
                }
            }
            Err(e) => eprintln!("Error fetching distance data: {}", e),
        }

        // Get speed data
        match self.get_speed_since(since) {
            Ok(records) => {
                if !records.is_empty() {
                    all_data.insert("Speed".to_string(), records);
                }
            }
            Err(e) => eprintln!("Error fetching speed data: {}", e),
        }

        // Get activity intensity data
        match self.get_activity_intensity_since(since) {
            Ok(records) => {
                if !records.is_empty() {
                    all_data.insert("ActivityIntensity".to_string(), records);
                }
            }
            Err(e) => eprintln!("Error fetching activity intensity data: {}", e),
        }

        // Get skin temperature data
        match self.get_skin_temperature_since(since) {
            Ok(records) => {
                if !records.is_empty() {
                    all_data.insert("SkinTemperature".to_string(), records);
                }
            }
            Err(e) => eprintln!("Error fetching skin temperature data: {}", e),
        }

        // Get nutrition data
        match self.get_nutrition_since(since) {
            Ok(records) => {
                if !records.is_empty() {
                    // Group nutrition records by nutrient type
                    let mut nutrition_groups: HashMap<String, Vec<HealthRecord>> = HashMap::new();

                    for record in records {
                        nutrition_groups
                            .entry(record.record_type.clone())
                            .or_default()
                            .push(record);
                    }

                    // Add each nutrient type as a separate data type
                    for (nutrient_type, nutrient_records) in nutrition_groups {
                        all_data.insert(nutrient_type, nutrient_records);
                    }
                }
            }
            Err(e) => eprintln!("Error fetching nutrition data: {}", e),
        }

        Ok(all_data)
    }

    /// Gets health data for specific data types since a specific timestamp
    /// data_types: List of data types to include (e.g., ["HeartRate", "Steps", "TotalCalories"])
    /// Available types: HeartRate, RestingHeartRate, HeartRateVariability, Steps, Distance, Speed, ActivityIntensity, Sleep, SleepDuration, SleepState, Weight, ActiveCalories, TotalCalories, BasalMetabolicRate, BodyFat, ExerciseSession, SkinTemperature, Nutrition
    pub fn get_filtered_health_data_since(
        &self,
        since: Option<DateTime<Utc>>,
        data_types: &[String],
    ) -> Result<HashMap<String, Vec<HealthRecord>>, Box<dyn Error>> {
        let mut all_data = HashMap::new();

        // Helper function to check if a data type should be included
        let should_include = |data_type: &str| -> bool {
            data_types
                .iter()
                .any(|dt| dt.eq_ignore_ascii_case(data_type))
        };

        // Get heart rate data
        if should_include("HeartRate") {
            match self.get_heart_rate_since(since) {
                Ok(records) => {
                    if !records.is_empty() {
                        all_data.insert("HeartRate".to_string(), records);
                    }
                }
                Err(e) => eprintln!("Error fetching heart rate data: {}", e),
            }
        }

        // Get steps data
        if should_include("Steps") {
            match self.get_steps_since(since) {
                Ok(records) => {
                    if !records.is_empty() {
                        all_data.insert("Steps".to_string(), records);
                    }
                }
                Err(e) => eprintln!("Error fetching steps data: {}", e),
            }
        }

        // Get sleep data - this includes multiple record types
        if should_include("Sleep")
            || should_include("SleepDuration")
            || should_include("SleepState")
        {
            match self.get_sleep_since(since) {
                Ok(records) => {
                    if !records.is_empty() {
                        // Split sleep records by record_type
                        let mut sleep_records = Vec::new();
                        let mut sleep_duration_records = Vec::new();
                        let mut sleep_state_records = Vec::new();

                        for record in records {
                            match record.record_type.as_str() {
                                "Sleep" => sleep_records.push(record),
                                "SleepDuration" => sleep_duration_records.push(record),
                                "SleepState" => sleep_state_records.push(record),
                                _ => sleep_records.push(record), // Default case
                            }
                        }

                        // Add each record type to the map based on what was requested
                        if should_include("Sleep") && !sleep_records.is_empty() {
                            all_data.insert("Sleep".to_string(), sleep_records);
                        }
                        if should_include("SleepDuration") && !sleep_duration_records.is_empty() {
                            all_data.insert("SleepDuration".to_string(), sleep_duration_records);
                        }
                        if should_include("SleepState") && !sleep_state_records.is_empty() {
                            all_data.insert("SleepState".to_string(), sleep_state_records);
                        }
                    }
                }
                Err(e) => eprintln!("Error fetching sleep data: {}", e),
            }
        }

        // Get weight data
        if should_include("Weight") {
            match self.get_weight_since(since) {
                Ok(records) => {
                    if !records.is_empty() {
                        all_data.insert("Weight".to_string(), records);
                    }
                }
                Err(e) => eprintln!("Error fetching weight data: {}", e),
            }
        }

        // Get active calories data
        if should_include("ActiveCalories") {
            match self.get_active_calories_since(since) {
                Ok(records) => {
                    if !records.is_empty() {
                        all_data.insert("ActiveCalories".to_string(), records);
                    }
                }
                Err(e) => eprintln!("Error fetching active calories data: {}", e),
            }
        }

        // Get total calories data
        if should_include("TotalCalories") {
            match self.get_total_calories_since(since) {
                Ok(records) => {
                    if !records.is_empty() {
                        all_data.insert("TotalCalories".to_string(), records);
                    }
                }
                Err(e) => eprintln!("Error fetching total calories data: {}", e),
            }
        }

        // Get basal metabolic rate data
        if should_include("BasalMetabolicRate") {
            match self.get_basal_metabolic_rate_since(since) {
                Ok(records) => {
                    if !records.is_empty() {
                        all_data.insert("BasalMetabolicRate".to_string(), records);
                    }
                }
                Err(e) => eprintln!("Error fetching basal metabolic rate data: {}", e),
            }
        }

        // Get body fat data
        if should_include("BodyFat") {
            match self.get_body_fat_since(since) {
                Ok(records) => {
                    if !records.is_empty() {
                        all_data.insert("BodyFat".to_string(), records);
                    }
                }
                Err(e) => eprintln!("Error fetching body fat data: {}", e),
            }
        }

        // Get exercise session data
        if should_include("ExerciseSession") {
            match self.get_exercise_sessions_since(since) {
                Ok(records) => {
                    if !records.is_empty() {
                        all_data.insert("ExerciseSession".to_string(), records);
                    }
                }
                Err(e) => eprintln!("Error fetching exercise session data: {}", e),
            }
        }

        // Get resting heart rate data
        if should_include("RestingHeartRate") {
            match self.get_resting_heart_rate_since(since) {
                Ok(records) => {
                    if !records.is_empty() {
                        all_data.insert("RestingHeartRate".to_string(), records);
                    }
                }
                Err(e) => eprintln!("Error fetching resting heart rate data: {}", e),
            }
        }

        // Get heart rate variability data
        if should_include("HeartRateVariability") {
            match self.get_heart_rate_variability_since(since) {
                Ok(records) => {
                    if !records.is_empty() {
                        all_data.insert("HeartRateVariability".to_string(), records);
                    }
                }
                Err(e) => eprintln!("Error fetching heart rate variability data: {}", e),
            }
        }

        // Get distance data
        if should_include("Distance") {
            match self.get_distance_since(since) {
                Ok(records) => {
                    if !records.is_empty() {
                        all_data.insert("Distance".to_string(), records);
                    }
                }
                Err(e) => eprintln!("Error fetching distance data: {}", e),
            }
        }

        // Get speed data
        if should_include("Speed") {
            match self.get_speed_since(since) {
                Ok(records) => {
                    if !records.is_empty() {
                        all_data.insert("Speed".to_string(), records);
                    }
                }
                Err(e) => eprintln!("Error fetching speed data: {}", e),
            }
        }

        // Get activity intensity data
        if should_include("ActivityIntensity") {
            match self.get_activity_intensity_since(since) {
                Ok(records) => {
                    if !records.is_empty() {
                        all_data.insert("ActivityIntensity".to_string(), records);
                    }
                }
                Err(e) => eprintln!("Error fetching activity intensity data: {}", e),
            }
        }

        // Get skin temperature data
        if should_include("SkinTemperature") {
            match self.get_skin_temperature_since(since) {
                Ok(records) => {
                    if !records.is_empty() {
                        all_data.insert("SkinTemperature".to_string(), records);
                    }
                }
                Err(e) => eprintln!("Error fetching skin temperature data: {}", e),
            }
        }

        // Get nutrition data
        if should_include("Nutrition") {
            match self.get_nutrition_since(since) {
                Ok(records) => {
                    if !records.is_empty() {
                        // Group nutrition records by nutrient type
                        let mut nutrition_groups: HashMap<String, Vec<HealthRecord>> =
                            HashMap::new();

                        for record in records {
                            nutrition_groups
                                .entry(record.record_type.clone())
                                .or_default()
                                .push(record);
                        }

                        // Add each nutrient type as a separate data type
                        for (nutrient_type, nutrient_records) in nutrition_groups {
                            all_data.insert(nutrient_type, nutrient_records);
                        }
                    }
                }
                Err(e) => eprintln!("Error fetching nutrition data: {}", e),
            }
        }

        Ok(all_data)
    }

    /// Retrieves heart rate data with gap-filling for the last week
    /// This method checks what data already exists in InfluxDB and only imports missing data points
    pub async fn get_heart_rate_with_gap_filling(
        &self,
        influx_client: &crate::influx_client::InfluxClient,
        days_back: i64,
    ) -> Result<Vec<HealthRecord>, Box<dyn Error>> {
        if !self.db_exists() {
            return Err(format!("Database file does not exist: {}", self.db_path).into());
        }

        println!(
            "Starting heart rate gap-filling for the last {} days",
            days_back
        );

        // Get existing timestamps from InfluxDB
        let existing_timestamps = influx_client
            .get_existing_heart_rate_timestamps(days_back)
            .await?;

        let conn = self.open_connection()?;
        let mut records = Vec::new();

        // Calculate the time range for the last week
        let end_time = Utc::now();
        let start_time = end_time - chrono::Duration::days(days_back);
        let start_timestamp_millis = start_time.timestamp_millis();

        println!();
        println!("📊 Heart Rate Gap-Filling Analysis");
        println!("=====================================");
        println!(
            "Time range: {} to {} ({} days)",
            start_time.format("%Y-%m-%d %H:%M:%S"),
            end_time.format("%Y-%m-%d %H:%M:%S"),
            days_back
        );
        println!(
            "InfluxDB existing data points: {}",
            existing_timestamps.len()
        );

        // First, count total records in the time range to show progress
        let count_query = "SELECT COUNT(*) FROM heart_rate_record_series_table hrs
                          WHERE hrs.epoch_millis >= ?";

        let total_db_records = match conn.prepare(count_query) {
            Ok(mut stmt) => stmt
                .query_row([start_timestamp_millis], |row| row.get::<_, i64>(0))
                .unwrap_or(0),
            Err(_) => 0,
        };

        println!(
            "SQLite database records (time range):   {}",
            total_db_records
        );
        println!();

        if total_db_records == 0 {
            println!(
                "⚠️  No heart rate data found in SQLite database for the specified time range"
            );
            return Ok(Vec::new());
        }

        println!("🔍 Processing records and checking for gaps...");

        // Query for heart rate records from the last week
        let query = "SELECT hrs.epoch_millis, hrs.beats_per_minute, ai.app_name
                     FROM heart_rate_record_series_table hrs
                     LEFT JOIN heart_rate_record_table hrr ON hrs.parent_key = hrr.row_id
                     LEFT JOIN application_info_table ai ON hrr.app_info_id = ai.row_id
                     WHERE hrs.epoch_millis >= ?
                     ORDER BY hrs.epoch_millis ASC";

        let mut stmt = match conn.prepare(query) {
            Ok(stmt) => stmt,
            Err(e) => {
                // If the table doesn't exist, return empty results
                if e.to_string().contains("no such table") {
                    println!("Heart rate table not found in database");
                    return Ok(Vec::new());
                }
                return Err(Box::new(e));
            }
        };

        let mut rows = stmt.query([start_timestamp_millis])?;
        let mut total_count = 0;
        let mut new_count = 0;
        let mut duplicate_count = 0;
        let progress_interval = std::cmp::max(1, total_db_records / 10); // Show progress every 10%

        while let Some(row_result) = rows.next()? {
            total_count += 1;

            // Show progress every 10% or for smaller datasets, every 1000 records
            if total_count % progress_interval == 0 || total_count % 1000 == 0 {
                let progress_percent = (total_count as f64 / total_db_records as f64) * 100.0;
                println!(
                    "  Progress: {:.1}% ({}/{} records processed, {} gaps found so far)",
                    progress_percent, total_count, total_db_records, new_count
                );
            }

            // Get the timestamp from the row to check if it already exists
            let time_millis: i64 = row_result.get(0)?;

            // Check if this timestamp already exists in InfluxDB
            if existing_timestamps.contains(&time_millis) {
                duplicate_count += 1;
                continue; // Skip this record as it already exists
            }

            // This is a new record, add it to the import list
            match self.map_heart_rate_row(row_result) {
                Ok(record) => {
                    records.push(record);
                    new_count += 1;
                }
                Err(e) => eprintln!("Error reading heart rate record: {}", e),
            }
        }

        println!();
        println!("📈 Gap-Filling Summary");
        println!("======================");
        println!(
            "SQLite database records (last {} days): {}",
            days_back, total_count
        );
        println!(
            "InfluxDB existing records:               {}",
            duplicate_count
        );
        println!("Gap-filled records to import:            {}", new_count);
        println!();

        if total_count > 0 {
            let coverage_percent = (duplicate_count as f64 / total_count as f64) * 100.0;
            println!(
                "📊 Data Coverage: {:.1}% ({} of {} records already in InfluxDB)",
                coverage_percent, duplicate_count, total_count
            );

            if new_count > 0 {
                println!(
                    "🔄 Action: {} new records will be imported to fill gaps",
                    new_count
                );
            } else {
                println!("✅ Action: No gaps found - all data is already in InfluxDB");
            }
        } else {
            println!(
                "⚠️  No heart rate data found in SQLite database for the specified time range"
            );
        }

        Ok(records)
    }
}
