use super::{CsvWriter, JsonLinesWriter, Writer};
use std::path::Path;

#[cfg(feature = "delta")]
use super::DeltaWriter;

/// Enum representing the available output formats for writers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriterFormat {
    /// JSON Lines format (.jsonl)
    JsonLines,
    /// CSV format (.csv)
    Csv,
    /// Delta Lake format (Parquet with Delta transaction log)
    #[cfg(feature = "delta")]
    Delta,
}

impl WriterFormat {
    /// Creates a writer instance for the specified format and output path.
    ///
    /// For JsonLines and Csv, the path should be the full file path.
    /// For Delta, the path should be the directory for the Delta table.
    pub fn create_writer(&self, path: &Path) -> Box<dyn Writer> {
        match self {
            WriterFormat::JsonLines => Box::new(JsonLinesWriter::new(path)),
            WriterFormat::Csv => Box::new(CsvWriter::new(path)),
            #[cfg(feature = "delta")]
            WriterFormat::Delta => Box::new(DeltaWriter::new(path.to_string_lossy())),
        }
    }
}
