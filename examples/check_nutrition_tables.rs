// Simple example to check nutrition-related tables in Health Connect database
use rusqlite::{Connection, Result as SqliteResult};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let conn = Connection::open("tests/health_connect_export.db")?;

    // Get all tables that might be nutrition-related
    println!("=== Searching for nutrition-related tables ===");
    let mut stmt = conn.prepare("SELECT name FROM sqlite_master WHERE type='table' AND (name LIKE '%nutrition%' OR name LIKE '%hydration%' OR name LIKE '%meal%' OR name LIKE '%food%' OR name LIKE '%water%')")?;
    let mut rows = stmt.query([])?;

    let mut nutrition_tables = Vec::new();
    while let Some(row) = rows.next()? {
        let table_name: String = row.get(0)?;
        nutrition_tables.push(table_name);
    }

    if nutrition_tables.is_empty() {
        println!("No obvious nutrition tables found. Checking all tables...");

        // Get all tables and look for any that might contain nutrition data
        let mut stmt = conn.prepare("SELECT name FROM sqlite_master WHERE type='table'")?;
        let mut rows = stmt.query([])?;

        println!("\n=== All tables in database ===");
        while let Some(row) = rows.next()? {
            let table_name: String = row.get(0)?;
            println!("  - {}", table_name);
        }
    } else {
        println!("Found {} nutrition-related tables:", nutrition_tables.len());
        for table in &nutrition_tables {
            println!("  - {}", table);

            // Check the structure of each nutrition table
            println!("    Structure:");
            let mut stmt = conn.prepare(&format!("PRAGMA table_info({})", table))?;
            let mut rows = stmt.query([])?;

            while let Some(row) = rows.next()? {
                let col_name: String = row.get(1)?;
                let col_type: String = row.get(2)?;
                println!("      {} ({})", col_name, col_type);
            }

            // Get record count
            let mut stmt = conn.prepare(&format!("SELECT COUNT(*) FROM {}", table))?;
            let count: i64 = stmt.query_row([], |row| row.get(0))?;
            println!("    Records: {}\n", count);

            // Show a few sample records if any exist
            if count > 0 {
                println!("    Sample records:");
                let mut stmt = conn.prepare(&format!("SELECT * FROM {} LIMIT 3", table))?;
                let mut rows = stmt.query([])?;

                while let Some(row) = rows.next()? {
                    let mut record_values = Vec::new();
                    for i in 0..row.as_ref().column_count() {
                        match row.get::<_, Option<String>>(i) {
                            Ok(Some(value)) => record_values.push(value),
                            Ok(None) => record_values.push("NULL".to_string()),
                            Err(_) => {
                                // Try as integer
                                match row.get::<_, Option<i64>>(i) {
                                    Ok(Some(value)) => record_values.push(value.to_string()),
                                    Ok(None) => record_values.push("NULL".to_string()),
                                    Err(_) => record_values.push("?".to_string()),
                                }
                            }
                        }
                    }
                    println!("      {:?}", record_values);
                }
                println!();
            }
        }
    }

    Ok(())
}
