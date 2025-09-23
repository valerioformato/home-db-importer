// Examine nutrition record structure more clearly
use rusqlite::Connection;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let conn = Connection::open("tests/health_connect_export.db")?;

    println!("=== Nutrition Record Analysis ===");

    // Get column names for nutrition table
    let mut stmt = conn.prepare("PRAGMA table_info(nutrition_record_table)")?;
    let mut rows = stmt.query([])?;

    let mut columns = Vec::new();
    while let Some(row) = rows.next()? {
        let col_name: String = row.get(1)?;
        let col_type: String = row.get(2)?;
        columns.push((col_name, col_type));
    }

    println!("Total columns: {}", columns.len());
    println!("\n=== Key Nutrition Fields ===");

    // Show only nutrition-relevant columns
    for (col_name, col_type) in &columns {
        if col_name.contains("time")
            || col_name.contains("meal")
            || col_name.contains("energy")
            || col_name.contains("protein")
            || col_name.contains("fat")
            || col_name.contains("carb")
            || col_name.contains("vitamin")
            || col_name.contains("calcium")
            || col_name.contains("iron")
            || col_name.contains("sodium")
            || col_name == "app_info_id"
        {
            println!("  {:30} ({})", col_name, col_type);
        }
    }

    // Check meal types
    println!("\n=== Meal Types in Data ===");
    let mut stmt = conn.prepare("SELECT DISTINCT meal_type, meal_name, COUNT(*) as count FROM nutrition_record_table GROUP BY meal_type, meal_name ORDER BY meal_type")?;
    let mut rows = stmt.query([])?;

    while let Some(row) = rows.next()? {
        let meal_type: Option<i64> = row.get(0).ok();
        let meal_name: Option<String> = row.get(1).ok();
        let count: i64 = row.get(2)?;
        println!(
            "  Type: {:?}, Name: {:?}, Count: {}",
            meal_type, meal_name, count
        );
    }

    // Check which nutrition fields have actual data (non-null values)
    println!("\n=== Non-null Nutrition Values ===");
    let nutrition_fields = [
        "energy",
        "protein",
        "total_fat",
        "total_carbohydrate",
        "dietary_fiber",
        "sugar",
        "sodium",
        "calcium",
        "iron",
        "vitamin_c",
        "vitamin_d",
    ];

    for field in &nutrition_fields {
        let mut stmt = conn.prepare(&format!(
            "SELECT COUNT(*) FROM nutrition_record_table WHERE {} IS NOT NULL",
            field
        ))?;
        let count: i64 = stmt.query_row([], |row| row.get(0))?;
        if count > 0 {
            println!("  {}: {} records with data", field, count);
        }
    }

    // Show a sample record with actual nutrition data
    println!("\n=== Sample Nutrition Record ===");
    let mut stmt = conn.prepare("SELECT start_time, end_time, meal_type, meal_name, energy, protein, total_fat, total_carbohydrate, app_info_id FROM nutrition_record_table WHERE energy IS NOT NULL LIMIT 1")?;
    let mut rows = stmt.query([])?;

    if let Some(row) = rows.next()? {
        let start_time: Option<i64> = row.get(0).ok();
        let end_time: Option<i64> = row.get(1).ok();
        let meal_type: Option<i64> = row.get(2).ok();
        let meal_name: Option<String> = row.get(3).ok();
        let energy: Option<f64> = row.get(4).ok();
        let protein: Option<f64> = row.get(5).ok();
        let total_fat: Option<f64> = row.get(6).ok();
        let total_carb: Option<f64> = row.get(7).ok();
        let app_info_id: Option<i64> = row.get(8).ok();

        println!("  Start time: {:?}", start_time);
        println!("  End time: {:?}", end_time);
        println!("  Meal type: {:?}", meal_type);
        println!("  Meal name: {:?}", meal_name);
        println!("  Energy (calories): {:?}", energy);
        println!("  Protein (g): {:?}", protein);
        println!("  Total fat (g): {:?}", total_fat);
        println!("  Total carbs (g): {:?}", total_carb);
        println!("  App info ID: {:?}", app_info_id);
    }

    Ok(())
}
