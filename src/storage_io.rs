//! Atomic JSON persistence and directory-level file locking.
//!
//! Prevents torn JSON writes and concurrent overwrites when CLI/scheduler
//! and Web UI processes share a catalog directory.

use anyhow::{Context, Result};
use serde::Serialize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};
use tokio::fs::{self, OpenOptions};
use tokio::io::AsyncWriteExt;

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

struct LockGuard {
    path: PathBuf,
}

impl Drop for LockGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Execute an async operation while holding an exclusive advisory lock file
/// `<dir>/.catalog.lock`. Retries briefly on contention and cleans up stale
/// locks older than 60 seconds.
pub async fn with_dir_lock<F, Fut, T>(dir: &Path, f: F) -> Result<T>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    fs::create_dir_all(dir)
        .await
        .with_context(|| format!("Failed to create directory {}", dir.display()))?;

    let lock_path = dir.join(".catalog.lock");
    let max_attempts = 200; // ~10 seconds at 50ms
    let stale_after = Duration::from_secs(60);

    for attempt in 0..max_attempts {
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&lock_path)
            .await
        {
            Ok(mut file) => {
                let _ = file
                    .write_all(format!("pid={}\n", std::process::id()).as_bytes())
                    .await;
                let _ = file.flush().await;
                drop(file);
                let _guard = LockGuard { path: lock_path };
                return f().await;
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                // Reclaim stale lock files left by crashed processes
                if let Ok(meta) = fs::metadata(&lock_path).await
                    && let Ok(modified) = meta.modified()
                    && let Ok(age) = SystemTime::now().duration_since(modified)
                    && age > stale_after
                {
                    let _ = fs::remove_file(&lock_path).await;
                    continue;
                }
                if attempt + 1 == max_attempts {
                    anyhow::bail!(
                        "Timed out waiting for directory lock {}",
                        lock_path.display()
                    );
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => {
                return Err(e).with_context(|| {
                    format!("Failed to acquire directory lock {}", lock_path.display())
                });
            }
        }
    }

    unreachable!("loop always returns on completion or timeout")
}

/// Atomically serialize `value` as pretty JSON to `path` by writing to a
/// unique sibling temp file, calling `sync_all()`, and renaming into place.
pub async fn atomic_write_json<T: Serialize + ?Sized>(path: &Path, value: &T) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).await?;
    }

    let json = serde_json::to_string_pretty(value)?;
    let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("data.json");
    let tmp_name = format!(".{}.tmp.{}.{}", file_name, std::process::id(), seq);
    let tmp_path = path.with_file_name(tmp_name);

    let write_res = async {
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp_path)
            .await?;
        file.write_all(json.as_bytes()).await?;
        file.sync_all().await?;
        drop(file);

        // Retry briefly on Windows in case a concurrent reader holds the target file momentarily
        let mut last_err = None;
        for _ in 0..5 {
            match fs::rename(&tmp_path, path).await {
                Ok(()) => return Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {
                    last_err = Some(e);
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
        Err(anyhow::anyhow!(
            "Failed to rename {} -> {}: {:?}",
            tmp_path.display(),
            path.display(),
            last_err
        ))
    }
    .await;

    if write_res.is_err() {
        let _ = fs::remove_file(&tmp_path).await;
    }

    write_res
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_atomic_write_json_and_lock() {
        let dir = std::env::temp_dir().join(format!(
            "test_storage_io_{}_{}",
            std::process::id(),
            TMP_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let target = dir.join("state.json");

        with_dir_lock(&dir, || async {
            atomic_write_json(&target, &serde_json::json!({ "ok": true, "n": 42 })).await
        })
        .await
        .unwrap();

        let content = fs::read_to_string(&target).await.unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&content).unwrap();
        assert_eq!(parsed["ok"], true);
        assert_eq!(parsed["n"], 42);
        assert!(!dir.join(".catalog.lock").exists());

        let _ = fs::remove_dir_all(&dir).await;
    }
}
