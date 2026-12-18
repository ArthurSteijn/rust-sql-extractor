use super::{LogEvent, LogSink};
use anyhow::{Context, Result};
use async_trait::async_trait;
use std::path::{Path, PathBuf};
use tokio::fs::{self, OpenOptions};
use tokio::io::AsyncWriteExt;

/// Appends structured `LogEvent` records as newline-delimited JSON (`*.jsonl`).
pub struct FileLogSink {
    path: PathBuf,
}

impl FileLogSink {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

#[async_trait]
impl LogSink for FileLogSink {
    fn name(&self) -> &'static str {
        "file-jsonl"
    }

    async fn flush_batch(&self, events: Vec<LogEvent>) -> Result<()> {
        if events.is_empty() {
            return Ok(());
        }
        if let Some(parent) = self.path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)
                .await
                .with_context(|| format!("Failed to create log directory {}", parent.display()))?;
        }

        let mut payload = String::with_capacity(events.len() * 256);
        for ev in &events {
            let line = serde_json::to_string(ev)?;
            payload.push_str(&line);
            payload.push('\n');
        }

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .await
            .with_context(|| format!("Failed to open log file {}", self.path.display()))?;
        file.write_all(payload.as_bytes()).await?;
        file.flush().await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use serde_json::Value;
    use std::collections::BTreeMap;

    fn sample_event(seq: u64, msg: &str) -> LogEvent {
        let mut fields = BTreeMap::new();
        fields.insert("seq".to_string(), Value::from(seq));
        LogEvent {
            timestamp: Utc::now(),
            level: "INFO".to_string(),
            target: "sql_extractor::test".to_string(),
            message: msg.to_string(),
            fields,
            run_id: "run-file-1".to_string(),
            host: "test-host".to_string(),
            service: "sql-extractor".to_string(),
        }
    }

    #[tokio::test]
    async fn test_file_log_sink_creates_parent_and_appends_jsonl() {
        let dir = std::env::temp_dir().join(format!(
            "sql_extractor_file_sink_{}",
            crate::logging::generate_run_id()
        ));
        let path = dir.join("nested").join("events.jsonl");
        let sink = FileLogSink::new(&path);
        assert_eq!(sink.path(), path.as_path());
        assert_eq!(sink.name(), "file-jsonl");

        // Empty batch must be a no-op without creating the file or parent dir.
        sink.flush_batch(Vec::new()).await.unwrap();
        assert!(!path.exists());

        sink.flush_batch(vec![sample_event(1, "first"), sample_event(2, "second")])
            .await
            .unwrap();
        sink.flush_batch(vec![sample_event(3, "third")])
            .await
            .unwrap();

        let contents = fs::read_to_string(&path).await.unwrap();
        let lines: Vec<&str> = contents.lines().collect();
        assert_eq!(lines.len(), 3);

        let parsed: Vec<LogEvent> = lines
            .iter()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(parsed[0].message, "first");
        assert_eq!(parsed[1].fields["seq"], Value::from(2_u64));
        assert_eq!(parsed[2].message, "third");

        let _ = fs::remove_dir_all(&dir).await;
    }
}
