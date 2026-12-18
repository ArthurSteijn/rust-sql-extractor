use crate::types::{ExtractedBatch, ExtractionState};
use anyhow::Result;
use async_trait::async_trait;

/// Writer trait: abstract over different output formats (CSV, JSON Lines, Parquet, etc.).
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait Writer: Send + Sync {
    /// Write an extracted batch to the specified path or output.
    /// Path interpretation depends on the writer implementation (file, directory prefix, etc.).
    async fn write_batch(&mut self, batch: &ExtractedBatch) -> Result<()>;

    /// Write an extracted batch using hash-based merge if supported.
    async fn write_batch_with_hash_merge(&mut self, _batch: &ExtractedBatch) -> Result<()> {
        Err(anyhow::anyhow!(
            "Hash-based merge not supported by this writer"
        ))
    }

    /// Attach an extraction state checkpoint to be committed atomically with the target write (if supported).
    fn set_commit_state(&mut self, _state: ExtractionState) {}

    /// Write an Apache Arrow `RecordBatch` directly (zero-JSON fast path).
    #[cfg(any(feature = "delta", feature = "adbc"))]
    async fn write_record_batch(
        &mut self,
        _batch: &arrow_array::RecordBatch,
        _extraction_strategy: Option<&str>,
    ) -> Result<()> {
        Err(anyhow::anyhow!(
            "Arrow RecordBatch writes not supported by this writer"
        ))
    }

    /// Finish and close the writer, flushing any pending data.
    async fn finish(&mut self) -> Result<()>;
}

pub mod csv_writer;
pub mod jsonl_writer;
pub mod parquet_compression;
pub mod writer_format;

#[cfg(feature = "delta")]
pub mod delta_writer;

pub use csv_writer::CsvWriter;
pub use jsonl_writer::JsonLinesWriter;
pub use parquet_compression::ParquetCompression;
pub use writer_format::WriterFormat;

#[cfg(feature = "delta")]
pub use delta_writer::{ChangeOperation, DeltaWriter, MergeDeltaWriter};

#[cfg(all(test, any(feature = "delta", feature = "adbc")))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_default_writer_rejects_record_batch() {
        use arrow_array::{Int32Array, RecordBatch};
        use arrow_schema::{DataType, Field, Schema};
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1]))])
            .expect("valid batch");
        let temp_path = std::env::temp_dir().join("test_default_writer_rejects_record_batch.jsonl");
        let mut writer = JsonLinesWriter::new(&temp_path);
        let err = writer.write_record_batch(&batch, None).await.unwrap_err();
        assert!(err.to_string().contains("not supported"));
    }
}
