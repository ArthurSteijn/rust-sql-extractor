use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "sql-extractor")]
#[command(version)]
#[command(about = "Extract data from SQL databases to Delta/Parquet", long_about = None)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,

    /// Database connection string (or set MSSQL_CONN / POSTGRES_CONN / MYSQL_CONN / SQLITE_CONN / DATABASE_URL)
    #[arg(long, global = true, env = "MSSQL_CONN", hide_env_values = true)]
    pub connection: Option<String>,

    /// Output directory for extracted data
    #[arg(long, short, global = true, default_value = "./output")]
    pub output: String,

    /// Catalog directory for persistent metadata and state
    #[arg(long, global = true, default_value = "./catalog")]
    pub catalog_dir: PathBuf,

    /// Connector backend: auto, tiberius, postgres, mysql, sqlite, adbc
    #[arg(
        long,
        global = true,
        value_enum,
        default_value_t = crate::connector_factory::ConnectorKind::Auto,
        env = "SQL_EXTRACTOR_CONNECTOR"
    )]
    pub connector: crate::connector_factory::ConnectorKind,

    /// ADBC driver name or shared library path (e.g. "mssql", "postgresql", "/path/to/driver.so")
    #[arg(long, global = true, env = "ADBC_DRIVER")]
    pub adbc_driver: Option<String>,
}

#[derive(Subcommand)]
pub enum Commands {
    /// Extract and display database metadata (schemas, tables, columns, keys, indexes)
    Metadata {
        /// Output format: json, table
        #[arg(long, short, default_value = "table")]
        format: String,
    },

    /// Generate extraction recommendations based on database metadata
    Advise {
        /// Filter tables by pattern (e.g., "SalesLT.%" or "dbo.Orders")
        #[arg(long, short)]
        filter: Option<String>,
    },

    /// Run data extraction to Delta, Parquet, CSV, or JSON Lines
    Extract {
        /// Comma-separated list of tables to extract (e.g., "SalesLT.Customer,SalesLT.Product")
        /// Extracts all enabled tables from catalog if omitted
        #[arg(long, short)]
        tables: Option<String>,

        /// Number of rows per batch
        #[arg(long, short, default_value = "1000")]
        batch_size: usize,

        /// Output format: delta, csv, jsonl
        #[arg(long, short, default_value = "delta")]
        format: String,

        /// Maximum number of tables extracted concurrently (catalog/delta runs)
        #[arg(long, default_value_t = 4, value_parser = clap::value_parser!(u16).range(1..=64))]
        concurrency: u16,

        /// Force a full extract, ignoring saved incremental state (high-water marks, LSNs, versions)
        #[arg(long)]
        force_full: bool,

        /// Track deletions for CDC / Change Tracking extractions
        #[arg(long)]
        track_deletes: bool,

        /// Automatically re-run a full baseline if incremental retention has expired
        #[arg(long)]
        auto_reseed_on_gap: bool,

        /// Only extract catalog tables tagged with this schedule (e.g. "hourly").
        /// Combined with --tables, acts as an intersection.
        #[arg(long, env = "SQL_EXTRACTOR_SCHEDULE")]
        schedule: Option<String>,

        /// Treat the catalog as read-only: don't write extraction state back to
        /// entries.json (state is still committed to the Delta log). Use when the
        /// catalog is mounted read-only, e.g. from a Kubernetes ConfigMap.
        #[arg(long, env = "SQL_EXTRACTOR_NO_CATALOG_SAVE")]
        no_catalog_save: bool,

        /// Target Delta Parquet file size in MB for multi-file rotation (0 disables rotation)
        #[arg(long, env = "SQL_EXTRACTOR_TARGET_FILE_SIZE_MB")]
        target_file_size_mb: Option<u64>,

        /// Number of parallel PK range streams per large table (1 disables intra-table partitioning)
        #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u16).range(1..=32), env = "SQL_EXTRACTOR_PARTITIONS")]
        partitions: u16,
    },

    /// List catalog tables (for orchestrators like Airflow); no DB connection needed
    Tables {
        /// Only list tables tagged with this schedule
        #[arg(long)]
        schedule: Option<String>,

        /// Output format: json, text
        #[arg(long, short, default_value = "json")]
        format: String,

        /// Include disabled tables
        #[arg(long)]
        all: bool,

        /// List distinct schedule tags instead of tables
        #[arg(long)]
        list_schedules: bool,
    },

    /// Start the server (scheduler + web UI)
    #[command(alias = "ui")]
    Start {
        /// Port for the web server
        #[arg(long, short, default_value = "8080")]
        port: u16,

        /// Don't automatically open browser
        #[arg(long)]
        no_open: bool,
    },

    /// Run headless scheduler only (no web UI)
    Schedule {
        /// Expose the REST API (without static UI assets)
        #[arg(long)]
        api: bool,

        /// Port for the API server (only used with --api)
        #[arg(long, short, default_value = "8080")]
        port: u16,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn test_start_and_ui_alias_parse_identically() {
        let start = Cli::try_parse_from(["sql-extractor", "start", "--port", "8080"]).unwrap();
        let ui = Cli::try_parse_from(["sql-extractor", "ui", "--port", "8080"]).unwrap();

        match (start.command, ui.command) {
            (
                Commands::Start {
                    port: p1,
                    no_open: n1,
                },
                Commands::Start {
                    port: p2,
                    no_open: n2,
                },
            ) => {
                assert_eq!(p1, 8080);
                assert_eq!(p2, 8080);
                assert!(!n1);
                assert!(!n2);
            }
            _ => panic!("Expected both `start` and `ui` to parse to Commands::Start"),
        }
    }

    #[test]
    fn test_extract_options_parse() {
        let cli = Cli::try_parse_from([
            "sql-extractor",
            "extract",
            "--concurrency",
            "8",
            "--force-full",
            "--track-deletes",
            "--auto-reseed-on-gap",
        ])
        .unwrap();
        match cli.command {
            Commands::Extract {
                concurrency,
                force_full,
                track_deletes,
                auto_reseed_on_gap,
                batch_size,
                ..
            } => {
                assert_eq!(concurrency, 8);
                assert!(force_full && track_deletes && auto_reseed_on_gap);
                assert_eq!(batch_size, 1000);
            }
            _ => panic!("expected extract"),
        }

        let defaults = Cli::try_parse_from(["sql-extractor", "extract"]).unwrap();
        match defaults.command {
            Commands::Extract {
                concurrency,
                force_full,
                ..
            } => {
                assert_eq!(concurrency, 4);
                assert!(!force_full);
            }
            _ => panic!("expected extract"),
        }

        assert!(Cli::try_parse_from(["sql-extractor", "extract", "--concurrency", "0"]).is_err());
    }

    #[test]
    fn test_extract_schedule_and_catalog_flags() {
        let cli = Cli::try_parse_from([
            "sql-extractor",
            "extract",
            "--tables",
            "SalesLT.Customer",
            "--schedule",
            "hourly",
            "--no-catalog-save",
        ])
        .unwrap();
        match cli.command {
            Commands::Extract {
                tables,
                schedule,
                no_catalog_save,
                ..
            } => {
                assert_eq!(tables.as_deref(), Some("SalesLT.Customer"));
                assert_eq!(schedule.as_deref(), Some("hourly"));
                assert!(no_catalog_save);
            }
            _ => panic!("expected extract"),
        }

        let cli = Cli::try_parse_from(["sql-extractor", "tables", "--schedule", "daily"]).unwrap();
        match cli.command {
            Commands::Tables {
                schedule, format, ..
            } => {
                assert_eq!(schedule.as_deref(), Some("daily"));
                assert_eq!(format, "json");
            }
            _ => panic!("expected tables"),
        }
    }

    #[test]
    fn test_connection_arg_hides_env_values_in_help() {
        let mut cmd = Cli::command();
        let conn_arg = cmd
            .get_arguments()
            .find(|a| a.get_id() == "connection")
            .expect("connection arg must exist");
        assert!(
            conn_arg.is_hide_env_values_set(),
            "MSSQL_CONN secret value must be hidden from --help output"
        );

        let help = cmd.render_help().to_string();
        assert!(!help.contains("Pwd="), "Help must not leak MSSQL password");
        assert!(
            !help.contains("Password="),
            "Help must not leak MSSQL password"
        );
    }

    #[test]
    fn test_extract_target_file_size_mb_flag() {
        let cli = Cli::try_parse_from(["sql-extractor", "extract", "--target-file-size-mb", "256"])
            .unwrap();
        match cli.command {
            Commands::Extract {
                target_file_size_mb,
                ..
            } => {
                assert_eq!(target_file_size_mb, Some(256));
            }
            _ => panic!("expected extract"),
        }
    }

    #[test]
    fn test_extract_partitions_flag() {
        let cli = Cli::try_parse_from(["sql-extractor", "extract", "--partitions", "8"]).unwrap();
        match cli.command {
            Commands::Extract { partitions, .. } => assert_eq!(partitions, 8),
            _ => panic!("expected extract"),
        }
        assert!(Cli::try_parse_from(["sql-extractor", "extract", "--partitions", "0"]).is_err());
        assert!(Cli::try_parse_from(["sql-extractor", "extract", "--partitions", "64"]).is_err());
    }
}
