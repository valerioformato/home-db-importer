# Nutrition Data Gap-Filling Implementation

## Overview

This document describes the implementation of nutrition data gap-filling functionality for the home-db-importer project. The gap-filling feature allows you to identify and import only the nutrition data that is missing from your InfluxDB database, avoiding duplicate imports while ensuring complete data coverage.

## What was Added

### 1. **InfluxDB Query Method**

**File**: `src/influx_client.rs`

Added `get_existing_nutrition_timestamps()` method that:

- Queries InfluxDB for existing nutrition data in a specified time range
- Uses the `Nutrition_Energy` measurement as a representative for meal timestamps
- Returns a HashSet of existing timestamps to enable efficient duplicate detection
- Provides detailed logging and error handling

### 2. **Health Data Gap-Filling Method**

**File**: `src/health_data.rs`

Added `get_nutrition_with_gap_filling()` method that:

- Queries SQLite database for nutrition records in a specified time range
- Cross-references with existing InfluxDB timestamps to identify gaps
- Provides detailed progress reporting and statistics
- Returns only the missing nutrition records for import
- Maintains the same data structure as regular nutrition imports

### 3. **Command Line Interface**

**File**: `src/main.rs`

Added `--gap-fill-nutrition <DAYS>` command line option that:

- Enables nutrition gap-filling mode for the last N days
- Operates independently of normal sync operations
- Does not update the state file (maintenance operation)
- Groups nutrition records by nutrient type for proper InfluxDB storage

## Usage Examples

### Basic Nutrition Gap-Filling

```bash
# Check for missing nutrition data in the last 7 days
cargo run --bin home-db-importer -- import-health-data \
  --source "tests/health_connect_export.db" \
  --org "myorg" --bucket "health" --token "your-token" \
  --gap-fill-nutrition 7
```

### Dry-Run Mode (Recommended First)

```bash
# See what would be imported without actually writing to InfluxDB
cargo run --bin home-db-importer -- import-health-data \
  --source "tests/health_connect_export.db" \
  --org "myorg" --bucket "health" --token "your-token" \
  --gap-fill-nutrition 30 --dry-run
```

### Long-Term Gap-Filling

```bash
# Check for missing nutrition data in the last 90 days
cargo run --bin home-db-importer -- import-health-data \
  --source "tests/health_connect_export.db" \
  --org "myorg" --bucket "health" --token "your-token" \
  --gap-fill-nutrition 90
```

## How It Works

### 1. **Timestamp Detection**

The gap-filling process uses `Nutrition_Energy` as a representative measurement to detect existing meal timestamps in InfluxDB. Since each meal generates multiple nutrition records (one per nutrient), checking for energy data is sufficient to determine if a meal has already been imported.

### 2. **Efficient Comparison**

- Queries InfluxDB once to get all existing nutrition timestamps for the specified time range
- Stores timestamps in a HashSet for O(1) lookup performance
- Compares each SQLite record against the HashSet to determine if it needs to be imported

### 3. **Progress Reporting**

The implementation provides detailed progress information:

- Time range being analyzed
- Number of existing records in InfluxDB
- Number of records in SQLite database
- Real-time progress updates during processing
- Comprehensive summary with coverage statistics

### 4. **Data Integrity**

- Maintains the same data structure and nutrient mapping as regular imports
- Preserves all metadata (app_name, meal_type, food_name, etc.)
- Applies the same unit conversions (joules to kcal, etc.)
- Groups records by nutrient type for proper InfluxDB storage

## Sample Output

```
Nutrition gap-filling enabled for the last 30 days
📋 Gap-filling mode: Only nutrition data will be imported
   (Other data types assumed to be already synced)

Querying existing nutrition data from 2025-08-24 10:30:00 to 2025-09-23 10:30:00 (30 days)
Found 156 existing nutrition data points in InfluxDB

📊 Nutrition Gap-Filling Analysis
==================================
Time range: 2025-08-24 10:30:00 to 2025-09-23 10:30:00 (30 days)
InfluxDB existing meal timestamps: 156
SQLite database records (time range):   43

🔍 Processing nutrition records and checking for gaps...
  Progress: 100.0% (43/43 records processed, 0 gaps found so far)

📈 Nutrition Gap-Filling Summary
=================================
SQLite database meals (last 30 days):   43
InfluxDB existing meals:                 43
Gap-filled meals to import:              1
Gap-filled nutrient records to import:  0

📊 Data Coverage: 100.0% (43 of 43 meals already in InfluxDB)
✅ Action: No gaps found - all nutrition data is already in InfluxDB

No new health records to import
```

## Integration with Existing Features

### Compatible Features

- ✅ **Dry-run mode**: Use `--dry-run` to preview what would be imported
- ✅ **State management**: Gap-filling doesn't affect the state file
- ✅ **Error handling**: Comprehensive error reporting and graceful failures
- ✅ **Progress tracking**: Real-time progress updates for large datasets

### Independent Operation

- Gap-filling operates independently of regular sync operations
- Does not update the import state file (considered a maintenance operation)
- Can be run multiple times safely without creating duplicates
- Should be run after normal sync to fill any missed data

## Best Practices

### 1. **Regular Sync First**

Always run a normal sync operation first to establish the baseline:

```bash
# First, run normal sync
cargo run --bin home-db-importer -- import-health-data \
  --source "your_database.db" \
  --org "myorg" --bucket "health" --token "your-token" \
  --data-types "Nutrition"

# Then, run gap-filling as maintenance
cargo run --bin home-db-importer -- import-health-data \
  --source "your_database.db" \
  --org "myorg" --bucket "health" --token "your-token" \
  --gap-fill-nutrition 30
```

### 2. **Use Dry-Run First**

Always test with `--dry-run` to understand what data would be imported:

```bash
cargo run --bin home-db-importer -- import-health-data \
  --source "your_database.db" \
  --org "myorg" --bucket "health" --token "your-token" \
  --gap-fill-nutrition 7 --dry-run
```

### 3. **Appropriate Time Ranges**

- Start with shorter time ranges (7-30 days) to verify functionality
- Use longer ranges (90+ days) for comprehensive historical gap-filling
- Consider your InfluxDB retention policy when choosing time ranges

### 4. **Monitor Performance**

- For large datasets, gap-filling may take several minutes
- Progress updates help monitor long-running operations
- Consider running during off-peak hours for large historical imports

## Technical Implementation Details

### Database Schema Compatibility

The implementation works with the existing Health Connect SQLite schema:

- `nutrition_record_table`: Main nutrition data table
- `application_info_table`: App metadata (joined for source information)
- All existing columns and data types are supported

### InfluxDB Measurement Structure

Nutrition data is stored in InfluxDB using the same structure as regular imports:

- Measurement names: `Nutrition_Energy`, `Nutrition_Protein`, etc.
- Tags: `record_type`, `unit`, `nutrient`, `app_name`, `meal_type`, `food_name`
- Fields: `value` (numeric nutrition value)
- Time: Original meal timestamp from Health Connect

### Error Handling

- Database connection failures are reported with helpful error messages
- Missing tables result in empty results rather than errors
- InfluxDB query failures fall back to normal import (with duplicate warning)
- Progress tracking continues even if individual records fail

## Example Integration

The implementation includes a complete example in `examples/nutrition_gap_fill.rs` that demonstrates:

- Setting up the gap-filling analysis
- Interpreting the results
- Understanding the data structure
- Command-line usage examples

Run the example with:

```bash
cargo run --example nutrition_gap_fill
```

## Future Enhancements

Potential improvements for future versions:

1. **Multi-nutrient Detection**: Use multiple nutrition measurements for more robust gap detection
2. **Batch Size Configuration**: Allow configuring batch sizes for very large datasets
3. **Time Range Optimization**: Optimize queries for very large time ranges
4. **Parallel Processing**: Process multiple time ranges in parallel for performance
5. **Gap Analysis Reports**: Generate detailed reports about data gaps and coverage

## Conclusion

The nutrition gap-filling implementation provides a robust, efficient, and user-friendly way to ensure complete nutrition data coverage in InfluxDB. It follows the same patterns as the existing heart rate gap-filling feature and integrates seamlessly with the current project architecture.
