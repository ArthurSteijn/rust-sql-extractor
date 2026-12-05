use crate::types::{CellValue, ExtractedBatch};
use anyhow::Result;
use async_trait::async_trait;
use std::path::PathBuf;
use tokio::io::AsyncWriteExt;
use tracing::debug;

/// CSV writer: writes extracted batches to CSV format with headers.
pub struct CsvWriter {
    output_path: PathBuf,
    buffer: Vec<String>,
    headers: Option<Vec<String>>,
}

impl CsvWriter {
    pub fn new(output_path: impl Into<PathBuf>) -> Self {
        Self {
            output_path: output_path.into(),
            buffer: Vec::new(),
            headers: None,
        }
    }

    /// Escape a CSV field using RFC-4180 rules when it contains commas, quotes, or newlines.
    fn csv_escape(field: &str) -> String {
        if field.contains([',', '"', '\n', '\r']) {
            format!("\"{}\"", field.replace('"', "\"\""))
        } else {
            field.to_string()
        }
    }

    /// Extract headers from a batch (column names).
    fn extract_headers(batch: &ExtractedBatch) -> Vec<String> {
        match batch.rows.first() {
            Some(row) => row.columns().to_vec(),
            None => Vec::new(),
        }
    }

    /// Convert a [`CellValue`] to an RFC-4180 CSV field.
    fn cell_to_csv_string(val: &CellValue) -> String {
        Self::csv_escape(&val.to_csv_string())
    }
}

#[async_trait]
impl super::Writer for CsvWriter {
    async fn write_batch(&mut self, batch: &ExtractedBatch) -> Result<()> {
        if batch.rows.is_empty() {
            debug!("skipping empty batch");
            return Ok(());
        }

        let headers = Self::extract_headers(batch);

        // Capture headers on first batch
        if self.headers.is_none() {
            self.headers = Some(headers.clone());
            let header_line: Vec<String> = headers.iter().map(|h| Self::csv_escape(h)).collect();
            self.buffer.push(header_line.join(","));
        }

        // Add data rows
        if let Some(ref hdrs) = self.headers {
            for row in &batch.rows {
                let mut record = Vec::with_capacity(hdrs.len());
                for header in hdrs {
                    let val = row.get(header).unwrap_or(&CellValue::Null);
                    record.push(Self::cell_to_csv_string(val));
                }
                self.buffer.push(record.join(","));
            }
        }

        Ok(())
    }

    async fn finish(&mut self) -> Result<()> {
        let csv_content = self.buffer.join("\n");
        debug!(
            "CSV writer writing {} lines to {:?}",
            self.buffer.len(),
            self.output_path
        );

        let mut file = tokio::fs::File::create(&self.output_path).await?;
        file.write_all(csv_content.as_bytes()).await?;
        file.sync_all().await?;

        Ok(())
    }
}
