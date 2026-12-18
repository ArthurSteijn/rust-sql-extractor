use anyhow::{Result, bail};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::str::FromStr;

/// Default ZSTD compression level when `zstd` is selected without an explicit level.
pub const DEFAULT_ZSTD_LEVEL: i32 = 3;

/// Valid inclusive ZSTD compression level range supported by Parquet.
pub const MIN_ZSTD_LEVEL: i32 = 1;
pub const MAX_ZSTD_LEVEL: i32 = 22;

/// Parquet column compression codec used by [`crate::writers::DeltaWriter`] and
/// [`crate::writers::MergeDeltaWriter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParquetCompression {
    Uncompressed,
    Snappy,
    Gzip,
    Lz4,
    Zstd(i32),
}

impl Default for ParquetCompression {
    fn default() -> Self {
        Self::Zstd(DEFAULT_ZSTD_LEVEL)
    }
}

impl fmt::Display for ParquetCompression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Uncompressed => f.write_str("uncompressed"),
            Self::Snappy => f.write_str("snappy"),
            Self::Gzip => f.write_str("gzip"),
            Self::Lz4 => f.write_str("lz4"),
            Self::Zstd(level) => write!(f, "zstd({})", level),
        }
    }
}

impl FromStr for ParquetCompression {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        let trimmed = s.trim();
        let lower = trimmed.to_ascii_lowercase();
        match lower.as_str() {
            "uncompressed" | "none" => Ok(Self::Uncompressed),
            "snappy" => Ok(Self::Snappy),
            "gzip" => Ok(Self::Gzip),
            "lz4" | "lz4_raw" => Ok(Self::Lz4),
            "zstd" => Ok(Self::Zstd(DEFAULT_ZSTD_LEVEL)),
            _ if lower.starts_with("zstd(") && lower.ends_with(')') => {
                let inner = lower["zstd(".len()..lower.len() - 1].trim();
                parse_zstd_level(inner, trimmed)
            }
            _ if lower.starts_with("zstd:") => {
                let inner = lower["zstd:".len()..].trim();
                parse_zstd_level(inner, trimmed)
            }
            _ => bail!(
                "Unsupported parquet compression '{}'. Expected one of: uncompressed, snappy, gzip, lz4, zstd, or zstd(1..=22)",
                trimmed
            ),
        }
    }
}

fn parse_zstd_level(raw_level: &str, original: &str) -> Result<ParquetCompression> {
    let level: i32 = raw_level.parse().map_err(|_| {
        anyhow::anyhow!(
            "Invalid ZSTD compression level in '{}'. Expected zstd(1..=22)",
            original
        )
    })?;
    if !(MIN_ZSTD_LEVEL..=MAX_ZSTD_LEVEL).contains(&level) {
        bail!(
            "ZSTD compression level {} out of range (expected {}..={})",
            level,
            MIN_ZSTD_LEVEL,
            MAX_ZSTD_LEVEL
        );
    }
    Ok(ParquetCompression::Zstd(level))
}

impl Serialize for ParquetCompression {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for ParquetCompression {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

#[cfg(feature = "delta")]
impl ParquetCompression {
    /// Convert this codec choice into Parquet [`WriterProperties`] for `deltalake::writer::RecordBatchWriter`.
    pub fn to_writer_properties(
        &self,
    ) -> Result<deltalake::parquet::file::properties::WriterProperties> {
        use deltalake::parquet::basic::{Compression, GzipLevel, ZstdLevel};
        use deltalake::parquet::file::properties::WriterProperties;

        let codec = match self {
            Self::Uncompressed => Compression::UNCOMPRESSED,
            Self::Snappy => Compression::SNAPPY,
            Self::Gzip => Compression::GZIP(GzipLevel::default()),
            Self::Lz4 => Compression::LZ4_RAW,
            Self::Zstd(level) => Compression::ZSTD(
                ZstdLevel::try_new(*level)
                    .map_err(|e| anyhow::anyhow!("Invalid ZSTD level {}: {}", level, e))?,
            ),
        };
        Ok(WriterProperties::builder().set_compression(codec).build())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parquet_compression_default_is_zstd_3() {
        assert_eq!(
            ParquetCompression::default(),
            ParquetCompression::Zstd(DEFAULT_ZSTD_LEVEL)
        );
        assert_eq!(ParquetCompression::default().to_string(), "zstd(3)");
    }

    #[test]
    fn test_parquet_compression_parse_and_display_roundtrip() {
        for (input, expected, display) in [
            (
                "uncompressed",
                ParquetCompression::Uncompressed,
                "uncompressed",
            ),
            ("NONE", ParquetCompression::Uncompressed, "uncompressed"),
            ("snappy", ParquetCompression::Snappy, "snappy"),
            ("GZIP", ParquetCompression::Gzip, "gzip"),
            ("lz4", ParquetCompression::Lz4, "lz4"),
            ("LZ4_RAW", ParquetCompression::Lz4, "lz4"),
            ("zstd", ParquetCompression::Zstd(3), "zstd(3)"),
            ("ZSTD(1)", ParquetCompression::Zstd(1), "zstd(1)"),
            ("zstd:9", ParquetCompression::Zstd(9), "zstd(9)"),
            ("zstd(22)", ParquetCompression::Zstd(22), "zstd(22)"),
        ] {
            let parsed: ParquetCompression = input.parse().unwrap();
            assert_eq!(parsed, expected, "input={}", input);
            assert_eq!(parsed.to_string(), display, "display for {}", input);
            assert_eq!(display.parse::<ParquetCompression>().unwrap(), expected);
        }
    }

    #[test]
    fn test_parquet_compression_rejects_invalid_values_and_levels() {
        for bad in [
            "",
            "brotli",
            "zstd(0)",
            "zstd(23)",
            "zstd(-1)",
            "zstd(abc)",
            "zstd()",
        ] {
            assert!(
                bad.parse::<ParquetCompression>().is_err(),
                "Expected error parsing {:?}",
                bad
            );
        }
    }

    #[cfg(feature = "delta")]
    #[test]
    fn test_parquet_compression_to_writer_properties() {
        use deltalake::parquet::basic::Compression;
        use deltalake::parquet::schema::types::ColumnPath;

        let col = ColumnPath::from("dummy");
        assert_eq!(
            ParquetCompression::Uncompressed
                .to_writer_properties()
                .unwrap()
                .compression(&col),
            Compression::UNCOMPRESSED
        );
        assert_eq!(
            ParquetCompression::Snappy
                .to_writer_properties()
                .unwrap()
                .compression(&col),
            Compression::SNAPPY
        );
        assert!(matches!(
            ParquetCompression::Gzip
                .to_writer_properties()
                .unwrap()
                .compression(&col),
            Compression::GZIP(_)
        ));
        assert_eq!(
            ParquetCompression::Lz4
                .to_writer_properties()
                .unwrap()
                .compression(&col),
            Compression::LZ4_RAW
        );
        assert!(matches!(
            ParquetCompression::Zstd(1)
                .to_writer_properties()
                .unwrap()
                .compression(&col),
            Compression::ZSTD(_)
        ));
    }
}
