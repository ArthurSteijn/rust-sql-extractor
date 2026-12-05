use crate::types::{CellValue, ExtractedBatch};
use anyhow::Result;
use sha2::{Digest, Sha256};
use std::sync::Arc;

type CachedColumnsPair = (Arc<[String]>, Arc<[String]>);

/// Compute a deterministic, collision-resistant SHA-256 `_hash` column for each row in `batch`.
///
/// Sorts column names, skips internal metadata/system columns (`__*`, `_hash`, `SYS_CHANGE_OPERATION`),
/// and tags each cell with its runtime type so `Int64(1)` and `Str("1")` or shifted column boundaries
/// never collide.
pub(crate) fn apply_hashing(batch: &mut ExtractedBatch) -> Result<()> {
    let mut cached_cols_with_hash: Option<CachedColumnsPair> = None;

    for row in &mut batch.rows {
        let mut pairs: Vec<(&str, &CellValue)> = row
            .iter()
            .filter(|(k, _)| !k.starts_with("__") && *k != "_hash" && *k != "SYS_CHANGE_OPERATION")
            .collect();
        pairs.sort_by(|a, b| a.0.cmp(b.0));

        let mut hasher = Sha256::new();
        for (key, val) in pairs {
            hasher.update(key.as_bytes());
            hasher.update(b"=");
            match val {
                CellValue::Null => hasher.update(b"N"),
                CellValue::Bool(b) => {
                    hasher.update(b"B");
                    hasher.update([u8::from(*b)]);
                }
                CellValue::Int64(n) => {
                    hasher.update(b"I");
                    hasher.update(n.to_le_bytes());
                }
                CellValue::Float64(f) => {
                    hasher.update(b"F");
                    hasher.update(f.to_le_bytes());
                }
                CellValue::Decimal(d) => {
                    hasher.update(b"D");
                    hasher.update(d.to_string().as_bytes());
                }
                CellValue::Str(s) => {
                    hasher.update(b"S");
                    hasher.update(s.as_bytes());
                }
                CellValue::Bytes(b) => {
                    hasher.update(b"X");
                    hasher.update(b);
                }
            }
            hasher.update(b"\x1f");
        }

        let hash_val = CellValue::Str(hex::encode(hasher.finalize()));
        if row.get("_hash").is_some() {
            row.insert("_hash", hash_val);
        } else {
            let new_arc = match &cached_cols_with_hash {
                Some((orig, with_hash)) if Arc::ptr_eq(orig, row.columns_arc()) => {
                    with_hash.clone()
                }
                _ => {
                    let orig = row.columns_arc().clone();
                    let mut cols = orig.to_vec();
                    cols.push("_hash".to_string());
                    let with_hash: Arc<[String]> = Arc::from(cols);
                    cached_cols_with_hash = Some((orig, with_hash.clone()));
                    with_hash
                }
            };
            row.append_with_shared_columns(new_arc, hash_val);
        }
    }
    Ok(())
}
