use crate::types::ExtractionState;
use anyhow::Result;
use deltalake::DeltaTable;
use deltalake::kernel::transaction::{CommitBuilder, CommitProperties};
use deltalake::kernel::{Action, CommitInfo};
use deltalake::protocol::{DeltaOperation, SaveMode};
use futures::TryStreamExt;
use std::collections::HashMap;
use tracing::debug;

use super::path_to_url;

/// Metadata key written into Delta `CommitInfo.info` to store incremental extraction state atomically.
pub const DELTA_STATE_METADATA_KEY: &str = "rust_sql_extractor.state";

/// Commit `actions` (optionally empty for state-only checkpoints) to `table` while
/// attaching `state` to the same atomic Delta log transaction.
pub async fn commit_actions_with_state(
    table: &mut DeltaTable,
    actions: Vec<Action>,
    state: Option<ExtractionState>,
) -> Result<()> {
    if actions.is_empty() && state.is_none() {
        return Ok(());
    }

    let snapshot = table.snapshot()?;
    let partition_cols: Vec<String> = snapshot.metadata().partition_columns().into();
    let partition_by = if partition_cols.is_empty() {
        None
    } else {
        Some(partition_cols)
    };

    let operation = DeltaOperation::Write {
        mode: SaveMode::Append,
        partition_by,
        predicate: None,
    };

    let mut props = CommitProperties::default();
    if let Some(ref st) = state {
        let state_json = serde_json::to_value(st)?;
        props = props.with_metadata([(DELTA_STATE_METADATA_KEY.to_string(), state_json)]);
    }

    let finalized = CommitBuilder::from(props)
        .with_actions(actions)
        .build(Some(snapshot), table.log_store(), operation)
        .await?;

    table.state = Some(finalized.snapshot());
    debug!(
        "Committed Delta version {} (state_checkpoint={})",
        finalized.version(),
        state.is_some()
    );
    Ok(())
}

/// Open an existing Delta table at `output_dir` and scan recent history for the latest
/// [`DELTA_STATE_METADATA_KEY`] checkpoint. Returns `Ok(None)` if the table does not
/// exist yet or has no recorded extraction state.
pub async fn read_committed_state(
    output_dir: &str,
    storage_options: &HashMap<String, String>,
) -> Result<Option<ExtractionState>> {
    let url = path_to_url(output_dir)?;
    let table_res = if storage_options.is_empty() {
        DeltaTable::try_from_url(url).await
    } else {
        DeltaTable::try_from_url_with_storage_options(url, storage_options.clone()).await
    };

    let table = match table_res {
        Ok(t) => t,
        Err(e) if super::is_missing_delta_table_error(&e) => return Ok(None),
        Err(e) => return Err(e.into()),
    };

    if table.version().is_none() {
        return Ok(None);
    }

    let commits: Vec<CommitInfo> = table.history(Some(15)).try_collect().await?;
    for info in commits {
        if let Some(val) = info.info.get(DELTA_STATE_METADATA_KEY)
            && let Ok(state) = serde_json::from_value::<ExtractionState>(val.clone())
        {
            return Ok(Some(state));
        }
    }

    Ok(None)
}
