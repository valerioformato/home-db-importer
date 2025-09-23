use home_db_importer::health_data::HealthDataReader;
use home_db_importer::influx_client::InfluxClient;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Nutrition Gap-Filling Example ===\n");

    // Example database path
    let db_path = "tests/health_connect_export.db";

    // Example InfluxDB configuration
    let influx_url = "http://localhost:8086";
    let bucket = "health";
    let token = "your-token-here";

    // Create reader and client instances
    let reader = HealthDataReader::new(db_path);
    let influx_client = InfluxClient::new_dry_run(influx_url, bucket, token);

    // Check if database exists
    if !reader.db_exists() {
        eprintln!("❌ Database file not found: {}", db_path);
        eprintln!("💡 Please provide a valid Health Connect export database");
        return Ok(());
    }

    println!("📊 Database found: {}", db_path);

    // Example: Get nutrition data for the last 30 days
    let days_back = 30;

    println!(
        "🔍 Running nutrition gap-filling analysis for the last {} days...\n",
        days_back
    );

    match reader
        .get_nutrition_with_gap_filling(&influx_client, days_back)
        .await
    {
        Ok(gap_fill_records) => {
            if gap_fill_records.is_empty() {
                println!("✅ No nutrition gaps found - all data is already synchronized!");
            } else {
                println!("📈 Gap-filling Results:");
                println!("========================");
                println!(
                    "Total nutrition records to sync: {}",
                    gap_fill_records.len()
                );

                // Group by nutrient type for summary
                let mut nutrient_counts = std::collections::HashMap::new();
                for record in &gap_fill_records {
                    let count = nutrient_counts
                        .entry(record.record_type.clone())
                        .or_insert(0);
                    *count += 1;
                }

                println!("\nBreakdown by nutrient type:");
                for (nutrient, count) in &nutrient_counts {
                    println!("  - {}: {} records", nutrient, count);
                }

                // Show sample timestamps
                if !gap_fill_records.is_empty() {
                    let first_timestamp = gap_fill_records.first().unwrap().timestamp;
                    let last_timestamp = gap_fill_records.last().unwrap().timestamp;

                    println!("\nTime range of gap-filled data:");
                    println!("  From: {}", first_timestamp.format("%Y-%m-%d %H:%M:%S"));
                    println!("  To:   {}", last_timestamp.format("%Y-%m-%d %H:%M:%S"));

                    // Show sample record
                    println!("\nSample nutrition record:");
                    let sample = &gap_fill_records[0];
                    println!("  Type: {}", sample.record_type);
                    println!(
                        "  Timestamp: {}",
                        sample.timestamp.format("%Y-%m-%d %H:%M:%S")
                    );
                    println!("  Value: {}", sample.value);
                    if let Some(unit) = sample.metadata.get("unit") {
                        println!("  Unit: {}", unit);
                    }
                    if let Some(app_name) = sample.metadata.get("app_name") {
                        println!("  Source App: {}", app_name);
                    }
                }

                println!("\n💡 To actually import this data, run:");
                println!("cargo run --bin home-db-importer -- import-health-data \\");
                println!("  --source \"{}\" \\", db_path);
                println!(
                    "  --org \"your-org\" --bucket \"{}\" --token \"your-token\" \\",
                    bucket
                );
                println!("  --gap-fill-nutrition {}", days_back);
            }
        }
        Err(e) => {
            eprintln!("❌ Error during nutrition gap-filling: {}", e);
        }
    }

    Ok(())
}
