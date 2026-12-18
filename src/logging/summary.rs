use crate::storage_io::atomic_write_json;
use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Succeeded,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableSummary {
    pub table: String,
    pub strategy: String,
    pub rows_extracted: usize,
    pub duration_ms: u64,
    pub rows_per_sec: u64,
    pub status: RunStatus,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunSummary {
    pub run_id: String,
    pub status: RunStatus,
    pub connector: String,
    pub format: String,
    pub output_dir: String,
    pub started_at: DateTime<Utc>,
    pub completed_at: DateTime<Utc>,
    pub duration_ms: u64,
    pub tables_succeeded: usize,
    pub tables_failed: usize,
    pub total_rows: usize,
    pub rows_per_sec: u64,
    pub tables: Vec<TableSummary>,
}

impl TableSummary {
    pub fn compute_rows_per_sec(rows: usize, duration_ms: u64) -> u64 {
        if duration_ms == 0 {
            0
        } else {
            ((rows as f64) * 1000.0 / (duration_ms as f64)).round() as u64
        }
    }
}

/// Atomically writes a machine-readable `RunSummary` JSON file to `path`.
pub async fn write_run_summary(path: &Path, summary: &RunSummary) -> Result<()> {
    atomic_write_json(path, summary).await
}

/// Uploads a machine-readable `RunSummary` JSON file to an `object_store::ObjectStore`.
///
/// When `append_default_filename` is true or `base_prefix` is the container root,
/// writes `summary-<run_id>.json` under `base_prefix`; otherwise writes directly to `base_prefix`.
#[cfg(feature = "azure-storage-logs")]
pub async fn write_summary_to_store(
    store: &dyn object_store::ObjectStore,
    base_prefix: &object_store::path::Path,
    summary: &RunSummary,
    append_default_filename: bool,
) -> Result<object_store::path::Path> {
    use anyhow::Context;
    use object_store::{ObjectStoreExt, PutPayload};

    let target_path = if append_default_filename || base_prefix.is_root() {
        base_prefix
            .clone()
            .join(format!("summary-{}.json", summary.run_id))
    } else {
        base_prefix.clone()
    };

    let json_bytes = serde_json::to_vec_pretty(summary)?;
    store
        .put(&target_path, PutPayload::from(json_bytes))
        .await
        .with_context(|| format!("Failed to upload run summary to '{}'", target_path))?;
    Ok(target_path)
}

#[cfg(feature = "azure-storage-logs")]
fn should_append_default_summary_name(url: &url::Url) -> bool {
    url.path().ends_with('/')
}

/// Writes a machine-readable `RunSummary` JSON file either to a local path or an Azure Storage URI.
pub async fn write_run_summary_to_target(
    target: &str,
    summary: &RunSummary,
    storage_options: &HashMap<String, String>,
) -> Result<()> {
    if crate::azure_storage::detect_azure_target(target).is_some() {
        #[cfg(feature = "azure-storage-logs")]
        {
            let url = crate::azure_storage::path_to_url(target)?;
            let (store, prefix) = object_store::parse_url_opts(
                &url,
                storage_options
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_str())),
            )?;
            let append_default = should_append_default_summary_name(&url);
            write_summary_to_store(store.as_ref(), &prefix, summary, append_default).await?;
            return Ok(());
        }
        #[cfg(not(feature = "azure-storage-logs"))]
        {
            let _ = storage_options;
            anyhow::bail!(
                "Remote Azure Storage --summary-file requires rebuilding with '--features azure-storage-logs'."
            );
        }
    }

    write_run_summary(Path::new(target), summary).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_write_run_summary_serializes_atomically() {
        let dir = std::env::temp_dir().join(format!(
            "sql_extractor_summary_{}",
            crate::logging::generate_run_id()
        ));
        let path = dir.join("summary.json");

        let now = Utc::now();
        let summary = RunSummary {
            run_id: "run-sum-1".to_string(),
            status: RunStatus::Succeeded,
            connector: "postgres".to_string(),
            format: "delta".to_string(),
            output_dir: "./output".to_string(),
            started_at: now,
            completed_at: now,
            duration_ms: 2000,
            tables_succeeded: 1,
            tables_failed: 0,
            total_rows: 10_000,
            rows_per_sec: TableSummary::compute_rows_per_sec(10_000, 2000),
            tables: vec![TableSummary {
                table: "public.bench_orders".to_string(),
                strategy: "FullExtract".to_string(),
                rows_extracted: 10_000,
                duration_ms: 2000,
                rows_per_sec: 5_000,
                status: RunStatus::Succeeded,
                error: None,
            }],
        };

        write_run_summary(&path, &summary).await.unwrap();
        let raw = tokio::fs::read_to_string(&path).await.unwrap();
        let decoded: RunSummary = serde_json::from_str(&raw).unwrap();
        assert_eq!(decoded, summary);
        assert_eq!(decoded.rows_per_sec, 5_000);
        assert_eq!(TableSummary::compute_rows_per_sec(100, 0), 0);

        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn test_write_run_summary_preserves_failed_status_and_error() {
        let dir = std::env::temp_dir().join(format!(
            "sql_extractor_summary_fail_{}",
            crate::logging::generate_run_id()
        ));
        let path = dir.join("nested").join("summary.json");

        let now = Utc::now();
        let summary = RunSummary {
            run_id: "run-sum-2".to_string(),
            status: RunStatus::Failed,
            connector: "mssql".to_string(),
            format: "parquet".to_string(),
            output_dir: "./out".to_string(),
            started_at: now,
            completed_at: now,
            duration_ms: 0,
            tables_succeeded: 0,
            tables_failed: 1,
            total_rows: 0,
            rows_per_sec: TableSummary::compute_rows_per_sec(0, 0),
            tables: vec![TableSummary {
                table: "dbo.broken".to_string(),
                strategy: "FullExtract".to_string(),
                rows_extracted: 0,
                duration_ms: 0,
                rows_per_sec: 0,
                status: RunStatus::Failed,
                error: Some("connection refused".to_string()),
            }],
        };

        write_run_summary(&path, &summary).await.unwrap();
        let raw = tokio::fs::read_to_string(&path).await.unwrap();
        assert!(raw.contains("\"status\": \"failed\""));
        let decoded: RunSummary = serde_json::from_str(&raw).unwrap();
        assert_eq!(decoded, summary);

        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[cfg(feature = "azure-storage-logs")]
    #[tokio::test]
    async fn test_write_summary_to_in_memory_store_directory_and_file_paths() {
        use object_store::ObjectStoreExt;
        use object_store::memory::InMemory;
        use object_store::path::Path as ObjectPath;

        let store = InMemory::new();
        let now = Utc::now();
        let summary = RunSummary {
            run_id: "run-sum-az".to_string(),
            status: RunStatus::Succeeded,
            connector: "postgres".to_string(),
            format: "delta".to_string(),
            output_dir: "abfss://raw@acct.dfs.core.windows.net/out".to_string(),
            started_at: now,
            completed_at: now,
            duration_ms: 1500,
            tables_succeeded: 1,
            tables_failed: 0,
            total_rows: 500,
            rows_per_sec: 333,
            tables: vec![],
        };

        // Directory-style URI appends summary-<run_id>.json
        let dir_prefix = ObjectPath::parse("summaries").unwrap();
        let p_dir = write_summary_to_store(&store, &dir_prefix, &summary, true)
            .await
            .unwrap();
        assert_eq!(p_dir.as_ref(), "summaries/summary-run-sum-az.json");
        let raw_dir = store.get(&p_dir).await.unwrap().bytes().await.unwrap();
        assert_eq!(
            serde_json::from_slice::<RunSummary>(&raw_dir).unwrap(),
            summary
        );

        // Explicit blob path writes exact object
        let exact_path = ObjectPath::parse("summaries/latest.json").unwrap();
        let p_exact = write_summary_to_store(&store, &exact_path, &summary, false)
            .await
            .unwrap();
        assert_eq!(p_exact.as_ref(), "summaries/latest.json");
        let raw_exact = store.get(&p_exact).await.unwrap().bytes().await.unwrap();
        assert_eq!(
            serde_json::from_slice::<RunSummary>(&raw_exact).unwrap(),
            summary
        );
    }

    #[tokio::test]
    async fn test_write_run_summary_to_target_local_path() {
        let dir = std::env::temp_dir().join(format!(
            "sql_extractor_summary_target_{}",
            crate::logging::generate_run_id()
        ));
        let path = dir.join("summary.json");
        let now = Utc::now();
        let summary = RunSummary {
            run_id: "run-sum-local-target".to_string(),
            status: RunStatus::Succeeded,
            connector: "sqlite".to_string(),
            format: "parquet".to_string(),
            output_dir: "./out".to_string(),
            started_at: now,
            completed_at: now,
            duration_ms: 100,
            tables_succeeded: 1,
            tables_failed: 0,
            total_rows: 10,
            rows_per_sec: 100,
            tables: vec![],
        };

        write_run_summary_to_target(path.to_str().unwrap(), &summary, &HashMap::new())
            .await
            .unwrap();
        let raw = tokio::fs::read_to_string(&path).await.unwrap();
        let decoded: RunSummary = serde_json::from_str(&raw).unwrap();
        assert_eq!(decoded, summary);

        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[cfg(not(feature = "azure-storage-logs"))]
    #[tokio::test]
    async fn test_write_run_summary_to_target_remote_requires_feature() {
        let now = Utc::now();
        let summary = RunSummary {
            run_id: "run-sum-no-feat".to_string(),
            status: RunStatus::Succeeded,
            connector: "postgres".to_string(),
            format: "delta".to_string(),
            output_dir: "./out".to_string(),
            started_at: now,
            completed_at: now,
            duration_ms: 100,
            tables_succeeded: 1,
            tables_failed: 0,
            total_rows: 10,
            rows_per_sec: 100,
            tables: vec![],
        };

        let err = write_run_summary_to_target(
            "abfss://raw@acct.dfs.core.windows.net/summaries/",
            &summary,
            &HashMap::new(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("azure-storage-logs"));
    }

    #[cfg(feature = "azure-storage-logs")]
    #[test]
    fn test_should_append_default_summary_name_handles_query_strings() {
        let dir_with_sas = crate::azure_storage::path_to_url(
            "https://myacct.dfs.core.windows.net/logs/summaries/?sv=2022-11-02&sig=abc",
        )
        .unwrap();
        assert!(should_append_default_summary_name(&dir_with_sas));
        assert_eq!(dir_with_sas.query(), Some("sv=2022-11-02&sig=abc"));

        let abfss_dir_with_sas = crate::azure_storage::path_to_url(
            "abfss://logs@myacct.dfs.core.windows.net/summaries/?sv=2022-11-02",
        )
        .unwrap();
        assert!(should_append_default_summary_name(&abfss_dir_with_sas));

        let file_with_sas = crate::azure_storage::path_to_url(
            "https://myacct.blob.core.windows.net/logs/latest.json?sv=2022-11-02",
        )
        .unwrap();
        assert!(!should_append_default_summary_name(&file_with_sas));
    }
}
