# Schedule

---

**Last Updated**: 2026-02-16  
**Component Type**: Application Layer / Automation  
**Scope**: Cron-based scheduling for recurring extraction jobs  
**Dependencies**: cron parser, tokio (async runtime), chrono (time handling)  
**Dependents**: Web UI, Scheduler Service  
**Tags**: #schedule #cron #automation #recurring #jobs  
**Agent Keywords**: schedule store, cron expression, scheduled extraction, recurring jobs, schedules.json, next run time, job scheduler

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Define and persist recurring extraction jobs with cron expressions |
| **Entry Points** | [src/schedule.rs](src/schedule.rs#L14) |
| **Key Classes** | `ScheduleStore`, `Schedule`, `CreateSchedule`, `ScheduleUpdate` |
| **Storage Location** | `{catalog_dir}/schedules.json` |
| **Common Operations** | `create()`, `update()`, `delete()`, `list()`, `mark_run_complete()` |

## Overview

The **Schedule** module provides cron-based task scheduling for recurring extraction jobs. Schedules are persisted to `schedules.json` and define:
- **Cron expression** for timing
- **Table list** for extraction scope
- **Enable/disable** flag for activation control
- **Last run tracking** for execution history

**Use Cases**:
- Nightly full sync of critical tables
- Hourly incremental CDC extraction
- Daily reports and analytics refresh
- Off-peak large table extractions

**Integration**: Schedules are consumed by the scheduler service (via Web UI feature flag) which evaluates cron expressions and triggers extractions.

## Data Model

### Schedule

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Schedule {
    pub id: u64, // Unique identifier
    pub name: String, // Human-readable name
    pub enabled: bool, // Active/inactive toggle
    pub cron_expression: String, // 5-field cron: "min hour dom month dow"
    pub tables: Vec<(String, String)>, // [(schema, table), ...]
    pub created_at: DateTime<Utc>, // Creation timestamp
    pub last_run_at: Option<DateTime<Utc>>, // Last successful run
    pub next_run_at: Option<DateTime<Utc>>, // Next scheduled time (computed)
}
```

### CreateSchedule

Request to create a new schedule:
```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateSchedule {
    pub name: String,
    pub cron_expression: String,
    pub tables: Vec<String>, // "Schema.Table" format
}
```

### ScheduleUpdate

Request to update an existing schedule (all fields optional):
```rust
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ScheduleUpdate {
    pub name: Option<String>,
    pub enabled: Option<bool>,
    pub cron_expression: Option<String>,
    pub tables: Option<Vec<String>>, // "Schema.Table" format
}
```

## ScheduleStore

### Constructor

```rust
impl ScheduleStore {
    // Create new empty store
    pub fn new(path: impl Into<PathBuf>) -> Self
    
    // Load from file or create new
    pub async fn load_from_file(path: impl Into<PathBuf>) -> Self
}
```

### Core Operations

| Method | Return Type | Purpose |
|--------|-------------|---------|
| `save()` | `Result<()>` | Persist schedules to JSON file |
| `create(req)` | `u64` | Create new schedule, return ID |
| `update(id, update)` | `bool` | Update schedule, return success |
| `delete(id)` | `bool` | Delete schedule, return success |
| `list()` | `&[Schedule]` | Get all schedules |
| `get(id)` | `Option<&Schedule>` | Get specific schedule |
| `mark_run_complete(id, timestamp)` | `()` | Update `last_run_at` |
| `update_next_run_time(id, timestamp)` | `bool` | Update `next_run_at` |
| `enabled_schedules()` | `Vec<&Schedule>` | Get all enabled schedules |

### Implementation

```rust
impl ScheduleStore {
    pub async fn save(&self) -> Result<()> {
        // Ensure parent directory exists
        if let Some(parent) = self.file_path.parent() {
            tokio::fs::create_dir_all(parent).await.ok();
        }
        
        let data = SchedulesFile {
            next_id: self.next_id,
            schedules: self.schedules.clone(),
        };
        let json = serde_json::to_string_pretty(&data)?;
        tokio::fs::write(&self.file_path, json).await?;
        
        Ok(())
    }
    
    pub fn create(&mut self, req: CreateSchedule) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        
        // Parse "Schema.Table" format into (schema, table) tuples
        let tables: Vec<(String, String)> = req.tables
            .iter()
            .filter_map(|t| {
                let parts: Vec<&str> = t.split('.').collect();
                if parts.len() == 2 {
                    Some((parts[0].to_string(), parts[1].to_string()))
                } else {
                    None
                }
            })
            .collect();
        
        let schedule = Schedule {
            id,
            name: req.name,
            enabled: true,
            cron_expression: req.cron_expression,
            tables,
            created_at: Utc::now(),
            last_run_at: None,
            next_run_at: None,
        };
        
        self.schedules.push(schedule);
        id
    }
    
    pub fn update(&mut self, id: u64, update: ScheduleUpdate) -> bool {
        if let Some(schedule) = self.schedules.iter_mut().find(|s| s.id == id) {
            if let Some(name) = update.name {
                schedule.name = name;
            }
            if let Some(enabled) = update.enabled {
                schedule.enabled = enabled;
            }
            if let Some(cron) = update.cron_expression {
                schedule.cron_expression = cron;
            }
            if let Some(tables) = update.tables {
                schedule.tables = tables
                    .iter()
                    .filter_map(|t| {
                        let parts: Vec<&str> = t.split('.').collect();
                        if parts.len() == 2 {
                            Some((parts[0].to_string(), parts[1].to_string()))
                        } else {
                            None
                        }
                    })
                    .collect();
            }
            true
        } else {
            false
        }
    }
    
    pub fn delete(&mut self, id: u64) -> bool {
        let original_len = self.schedules.len();
        self.schedules.retain(|s| s.id != id);
        self.schedules.len() < original_len
    }
    
    pub fn list(&self) -> &[Schedule] {
        &self.schedules
    }
    
    pub fn get(&self, id: u64) -> Option<&Schedule> {
        self.schedules.iter().find(|s| s.id == id)
    }
    
    pub fn mark_run_complete(&mut self, id: u64, timestamp: DateTime<Utc>) {
        if let Some(schedule) = self.schedules.iter_mut().find(|s| s.id == id) {
            schedule.last_run_at = Some(timestamp);
        }
    }
    
    pub fn update_next_run_time(&mut self, id: u64, timestamp: DateTime<Utc>) -> bool {
        if let Some(schedule) = self.schedules.iter_mut().find(|s| s.id == id) {
            schedule.next_run_at = Some(timestamp);
            true
        } else {
            false
        }
    }
    
    pub fn enabled_schedules(&self) -> Vec<&Schedule> {
        self.schedules.iter().filter(|s| s.enabled).collect()
    }
}
```

## Cron Expression Format

### 5-Field Cron Syntax

```
â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€ minute (0 - 59)
â”‚ â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€ hour (0 - 23)
â”‚ â”‚ â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€ day of month (1 - 31)
â”‚ â”‚ â”‚ â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€ month (1 - 12)
â”‚ â”‚ â”‚ â”‚ â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€ day of week (0 - 6) (Sunday=0)
â”‚ â”‚ â”‚ â”‚ â”‚
â”‚ â”‚ â”‚ â”‚ â”‚
* * * * *
```

### Examples

| Expression | Description | Next Run (from 2024-01-15 10:00) |
|-----------|-------------|----------------------------------|
| `0 2 * * *` | Daily at 2:00 AM | 2024-01-16 02:00:00 |
| `*/15 * * * *` | Every 15 minutes | 2024-01-15 10:15:00 |
| `0 */6 * * *` | Every 6 hours | 2024-01-15 12:00:00 |
| `30 9 * * 1-5` | 9:30 AM weekdays | 2024-01-16 09:30:00 (Tue) |
| `0 0 1 * *` | First day of month | 2024-02-01 00:00:00 |
| `0 3 * * 0` | Sunday at 3:00 AM | 2024-01-21 03:00:00 |

### Special Characters

| Character | Meaning | Example |
|----------|---------|---------|
| `*` | Any value | `* * * * *` (every minute) |
| `,` | List of values | `0,30 * * * *` (minute 0 and 30) |
| `-` | Range | `0 9-17 * * *` (9 AM to 5 PM) |
| `/` | Step values | `*/10 * * * *` (every 10 minutes) |

## JSON Structure

### Example schedules.json

```json
{
  "next_id": 3,
  "schedules": [
    {
      "id": 1,
      "name": "Nightly Full Sync",
      "enabled": true,
      "cron_expression": "0 2 * * *",
      "tables": [
        ["SalesLT", "Customer"],
        ["SalesLT", "Product"],
        ["SalesLT", "SalesOrderHeader"]
      ],
      "created_at": "2024-01-15T10:00:00Z",
      "last_run_at": "2024-01-15T02:00:00Z",
      "next_run_at": "2024-01-16T02:00:00Z"
    },
    {
      "id": 2,
      "name": "Hourly CDC Sync",
      "enabled": true,
      "cron_expression": "0 * * * *",
      "tables": [
        ["Sales", "Orders"],
        ["Sales", "OrderDetails"]
      ],
      "created_at": "2024-01-15T10:00:00Z",
      "last_run_at": "2024-01-15T09:00:00Z",
      "next_run_at": "2024-01-15T10:00:00Z"
    }
  ]
}
```

## Scheduler Service Integration

### Evaluation Loop (Pseudo-code)

```rust
async fn scheduler_loop(
    store: Arc<RwLock<ScheduleStore>>,
    connector: Arc<dyn Connector>,
    catalog: Arc<RwLock<Catalog>>,
) {
    loop {
        let now = Utc::now();
        
        // Read enabled schedules
        let schedules = {
            let store = store.read().await;
            store.enabled_schedules().cloned().collect::<Vec<_>>()
        };
        
        for schedule in schedules {
            // Parse cron expression
            let cron_schedule = cron::Schedule::from_str(&schedule.cron_expression)?;
            
            // Check if it's time to run
            if let Some(next_run) = schedule.next_run_at {
                if now >= next_run {
                    // Trigger extraction
                    tokio::spawn(async move {
                        execute_schedule(schedule, connector, catalog).await;
                    });
                    
                    // Update next run time
                    let next_occurrence = cron_schedule.upcoming(Utc).next().unwrap();
                    let mut store = store.write().await;
                    store.update_next_run_time(schedule.id, next_occurrence);
                    store.save().await?;
                }
            } else {
                // Initialize next_run_at for new schedules
                let next_occurrence = cron_schedule.upcoming(Utc).next().unwrap();
                let mut store = store.write().await;
                store.update_next_run_time(schedule.id, next_occurrence);
                store.save().await?;
            }
        }
        
        // Sleep 60 seconds before next check
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}

async fn execute_schedule(
    schedule: Schedule,
    connector: Arc<dyn Connector>,
    catalog: Arc<RwLock<Catalog>>,
) {
    tracing::info!("Executing schedule: {}", schedule.name);
    
    let catalog = catalog.read().await;
    let extractor = DataExtractor::new(&*connector, "./output");
    
    for (schema, table) in &schedule.tables {
        if let Some(entry) = catalog.find(schema, table) {
            let options = ExtractionOptions::default();
            match extractor.extract_from_catalog(entry, &options).await {
                Ok(result) => {
                    tracing::info!(
                        "Extracted {}.{}: {} rows",
                        schema, table, result.rows_extracted
                    );
                }
                Err(e) => {
                    tracing::error!(
                        "Failed to extract {}.{}: {}",
                        schema, table, e
                    );
                }
            }
        }
    }
    
    // Mark completion
    let mut store = store.write().await;
    store.mark_run_complete(schedule.id, Utc::now());
    store.save().await.ok();
}
```

## Thread-Safe Shared Store

```rust
pub type SharedScheduleStore = Arc<RwLock<ScheduleStore>>;

// Create shared store
let store = Arc::new(RwLock::new(
    ScheduleStore::load_from_file("./catalog/schedules.json").await
));

// Clone for Web UI handler
let store_for_api = Arc::clone(&store);

// Clone for scheduler service
let store_for_scheduler = Arc::clone(&store);
```

## Usage Examples

### Create Schedule via API

```rust
let mut store = ScheduleStore::load_from_file("./catalog/schedules.json").await;

let create_req = CreateSchedule {
    name: "Hourly Incremental Sync".to_string(),
    cron_expression: "0 * * * *".to_string(), // Every hour
    tables: vec![
        "SalesLT.Customer".to_string(),
        "SalesLT.Product".to_string(),
    ],
};

let schedule_id = store.create(create_req);
store.save().await?;

println!("Created schedule ID: {}", schedule_id);
```

### List All Schedules

```rust
let store = ScheduleStore::load_from_file("./catalog/schedules.json").await;

for schedule in store.list() {
    println!("ID: {}, Name: {}, Enabled: {}, Cron: {}", 
        schedule.id,
        schedule.name,
        schedule.enabled,
        schedule.cron_expression
    );
    println!("  Tables: {:?}", schedule.tables);
    println!("  Last run: {:?}", schedule.last_run_at);
    println!("  Next run: {:?}", schedule.next_run_at);
}
```

### Update Schedule

```rust
let mut store = ScheduleStore::load_from_file("./catalog/schedules.json").await;

let update = ScheduleUpdate {
    enabled: Some(false), // Disable schedule
    ..Default::default()
};

if store.update(1, update) {
    store.save().await?;
    println!("Schedule disabled");
} else {
    println!("Schedule not found");
}
```

### Delete Schedule

```rust
let mut store = ScheduleStore::load_from_file("./catalog/schedules.json").await;

if store.delete(1) {
    store.save().await?;
    println!("Schedule deleted");
} else {
    println!("Schedule not found");
}
```

### Mark Run Complete

```rust
let mut store = ScheduleStore::load_from_file("./catalog/schedules.json").await;

store.mark_run_complete(1, Utc::now());
store.save().await?;
```

## Web UI Integration

### REST API Endpoints

| Method | Endpoint | Purpose |
|--------|----------|---------|
| GET | `/api/schedules` | List all schedules |
| GET | `/api/schedules/:id` | Get single schedule |
| POST | `/api/schedules` | Create schedule (body: `CreateSchedule`) |
| PATCH | `/api/schedules/:id` | Update schedule (body: `ScheduleUpdate`) |
| DELETE | `/api/schedules/:id` | Delete schedule |

**Example Create Request**:
```json
POST /api/schedules
{
  "name": "Daily Snapshot",
  "cron_expression": "0 3 * * *",
  "tables": ["SalesLT.Customer", "SalesLT.Product"]
}
```

**Example Response**:
```json
{
  "id": 3,
  "name": "Daily Snapshot",
  "enabled": true,
  "cron_expression": "0 3 * * *",
  "tables": [["SalesLT", "Customer"], ["SalesLT", "Product"]],
  "created_at": "2024-01-15T10:30:00Z",
  "last_run_at": null,
  "next_run_at": "2024-01-16T03:00:00Z"
}
```

## Cron Expression Validation

```rust
use cron::Schedule as CronSchedule;
use std::str::FromStr;

fn validate_cron_expression(expr: &str) -> Result<()> {
    CronSchedule::from_str(expr)
        .map_err(|e| anyhow::anyhow!("Invalid cron expression: {}", e))?;
    Ok(())
}

// Usage
match validate_cron_expression("0 2 * * *") {
    Ok(_) => println!("Valid cron expression"),
    Err(e) => println!("Error: {}", e),
}
```

## Dependencies

### Direct Dependencies
- **cron** - Cron expression parsing and evaluation
- **tokio** - Async runtime for scheduler service
- **serde/serde_json** - JSON serialization
- **chrono** - Timestamp handling
- **anyhow** - Error handling

### Used By
- **Web UI** - Schedule management REST API
- **Scheduler Service** - Background job execution
- **CLI** (future) - `sql-extractor schedule` commands

## Related Documentation

- [/Components/Components](/Components/Components) - Component overview
- [/Components/Catalog](/Components/Catalog) - Extraction configuration
- [/Components/Data-Extractor](/Components/Data-Extractor) - Executes scheduled extractions
- [/CLI-and-API/Web-UI](/CLI-and-API/Web-UI) - Schedule management UI
- [/CLI-and-API/CLI-and-API](/CLI-and-API/CLI-and-API) - Scheduling commands
