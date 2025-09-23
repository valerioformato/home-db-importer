use home_db_importer::health_data::HealthDataReader;
use std::collections::HashMap;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize the health data reader
    let reader = HealthDataReader::new("tests/health_connect_export.db");

    // Check if database exists
    if !reader.db_exists() {
        eprintln!("Database file does not exist");
        return Ok(());
    }

    println!("Testing nutrition data import...\n");

    // Test nutrition data retrieval
    match reader.get_nutrition_since(None) {
        Ok(records) => {
            println!("Found {} nutrition records", records.len());

            if !records.is_empty() {
                // Group by nutrient type for summary
                let mut nutrient_counts: HashMap<String, usize> = HashMap::new();
                for record in &records {
                    *nutrient_counts
                        .entry(record.record_type.clone())
                        .or_insert(0) += 1;
                }

                println!("\nNutrient types and counts:");
                for (nutrient_type, count) in &nutrient_counts {
                    println!("  {}: {} records", nutrient_type, count);
                }

                // Show a few example records
                println!("\nFirst 5 nutrition records:");
                for (i, record) in records.iter().take(5).enumerate() {
                    println!("{}. Type: {}", i + 1, record.record_type);
                    println!(
                        "   Timestamp: {}",
                        record.timestamp.format("%Y-%m-%d %H:%M:%S")
                    );
                    println!("   Value: {}", record.value);
                    if let Some(unit) = record.metadata.get("unit") {
                        println!("   Unit: {}", unit);
                    }
                    if let Some(food_name) = record.metadata.get("food_name") {
                        println!("   Food: {}", food_name);
                    }
                    if let Some(meal_type) = record.metadata.get("meal_type") {
                        println!("   Meal Type: {}", meal_type);
                    }
                    println!();
                }
            }
        }
        Err(e) => {
            eprintln!("Error retrieving nutrition data: {}", e);
        }
    }

    // Test filtered nutrition data
    println!("\n--- Testing filtered data import ---");
    let data_types = vec!["Nutrition".to_string()];
    match reader.get_filtered_health_data_since(None, &data_types) {
        Ok(all_data) => {
            println!("Filtered data contains {} data types", all_data.len());
            for (data_type, records) in &all_data {
                println!("  {}: {} records", data_type, records.len());
            }
        }
        Err(e) => {
            eprintln!("Error retrieving filtered nutrition data: {}", e);
        }
    }

    println!("\nNutrition import test completed!");
    Ok(())
}
