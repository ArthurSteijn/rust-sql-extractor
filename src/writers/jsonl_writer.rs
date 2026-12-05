use crate::types::ExtractedBatch;
use anyhow::Result;
use async_trait::async_trait;
use std::path::PathBuf;
use tokio::io::AsyncWriteExt;
use tracing::debug;

/// JSON Lines writer: writes extracted batches in newline-delimited JSON format.
/// Each row is a JSON object on its own line.
pub struct JsonLinesWriter {
    output_path: PathBuf,
    buffer: Vec<String>,
}

impl JsonLinesWriter {
    pub fn new(output_path: impl Into<PathBuf>) -> Self {
        Self {
            output_path: output_path.into(),
            buffer: Vec::new(),
        }
    }
}

#[async_trait]
impl super::Writer for JsonLinesWriter {
    async fn write_batch(&mut self, batch: &ExtractedBatch) -> Result<()> {
        for row in &batch.rows {
            // Each row should be a JSON object; convert to compact JSON line
            let line = serde_json::to_string(row)?;
            self.buffer.push(line);
        }

        debug!(
            "buffered {} rows from batch {}",
            batch.rows.len(),
            batch.metadata.batch_id
        );
        Ok(())
    }

    async fn finish(&mut self) -> Result<()> {
        let jsonl_content = self.buffer.join("\n");
        debug!(
            "JSON Lines writer writing {} lines to {:?}",
            self.buffer.len(),
            self.output_path
        );

        let mut file = tokio::fs::File::create(&self.output_path).await?;
        file.write_all(jsonl_content.as_bytes()).await?;
        if !jsonl_content.is_empty() {
            file.write_all(b"\n").await?;
        }
        file.sync_all().await?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ExtractionMetadata;
    use chrono::Utc;
    use serde_json::json;

    #[tokio::test]
    async fn test_jsonl_writer() {
        use super::super::Writer; // Import Writer trait for test

        let output_path = std::env::temp_dir().join("writer_test.jsonl");
        let mut writer = JsonLinesWriter::new(&output_path);

        let batch = ExtractedBatch::from_json_rows(
            "test",
            vec![
                json!({"id": 1, "name": "alice"}),
                json!({"id": 2, "name": "bob"}),
            ],
            ExtractionMetadata {
                source: "test".to_string(),
                started_at: Utc::now(),
                finished_at: None,
                batch_id: "batch-1".to_string(),
            },
        )
        .unwrap();

        writer.write_batch(&batch).await.unwrap();
        assert_eq!(writer.buffer.len(), 2);

        writer.finish().await.unwrap();
        tokio::fs::remove_file(&output_path).await.unwrap();
    }
}
