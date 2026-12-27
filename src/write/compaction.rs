use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::path::{Path, PathBuf};

use crate::catalog::VersionCatalog;
use crate::concurrency::CompactionLock;
use crate::config::TableConfig;
use crate::storage::{chunk_path, write_table_parquet, ChunkCache};
use crate::write::patch_apply::{align_schema, apply_tracked, project_patches_to_schema, row_ids};
use crate::write::patch_log::{PatchLog, PatchOp};
use crate::Result;

pub struct Compactor<'a> {
    catalog: &'a VersionCatalog,
    patch_log: &'a PatchLog,
    chunk_cache: &'a ChunkCache,
    base_path: &'a PathBuf,
    compaction_lock: &'a CompactionLock,
    config: &'a TableConfig,
}

#[derive(Debug)]
pub struct CompactionResult {
    pub chunks_compacted: usize,
    pub bytes_before: u64,
    pub bytes_after: u64,
    pub patches_applied: usize,
    /// Local adaptive cells coalesced after patches were materialized.
    pub cells_merged: usize,
}

impl CompactionResult {
    pub fn noop() -> Self {
        Self {
            chunks_compacted: 0,
            bytes_before: 0,
            bytes_after: 0,
            patches_applied: 0,
            cells_merged: 0,
        }
    }
}

impl<'a> Compactor<'a> {
    pub fn new(
        catalog: &'a VersionCatalog,
        patch_log: &'a PatchLog,
        chunk_cache: &'a ChunkCache,
        base_path: &'a PathBuf,
        compaction_lock: &'a CompactionLock,
        config: &'a TableConfig,
    ) -> Self {
        Self {
            catalog,
            patch_log,
            chunk_cache,
            base_path,
            compaction_lock,
            config,
        }
    }

    /// Compact all dirty row_buckets for a table.
    /// Takes a snapshot tx_id, applies only patches up to that tx_id,
    /// and clears only those patches (preserving newer ones for concurrent readers).
    pub fn compact_all(&self, table_name: &str) -> Result<CompactionResult> {
        self.compact_cells(table_name, None)
    }

    pub(crate) fn compact_cells(
        &self,
        table_name: &str,
        only: Option<&std::collections::HashSet<(u16, u64)>>,
    ) -> Result<CompactionResult> {
        // Take a compaction snapshot — only apply patches up to this tx_id
        let compact_tx = self.catalog.current_transaction_id();

        let dirty_keys = self.patch_log.dirty_chunks();
        let mut total = CompactionResult::noop();
        let schema = self.config.arrow_schema();
        let groups = crate::partitioning::ColumnGroupMapper::new(self.config).num_groups();
        let mut versions = Vec::new();
        let mut retired = Vec::new();
        let mut guards = Vec::new();
        let mut version = None;

        let prefix = format!("patch:{}:", table_name);

        for patch_key in dirty_keys {
            let key_str = match std::str::from_utf8(&patch_key) {
                Ok(s) => s,
                Err(_) => continue,
            };

            // Key format: patch:{table}:{level}:{row_bucket}
            let cell_str = match key_str.strip_prefix(&prefix) {
                Some(s) => s,
                None => continue,
            };
            let (level, row_bucket) = match cell_str.split_once(':') {
                Some((l, b)) => match (l.parse::<u16>(), b.parse::<u64>()) {
                    (Ok(l), Ok(b)) => (l, b),
                    _ => continue,
                },
                None => continue,
            };

            if only.is_some_and(|cells| !cells.contains(&(level, row_bucket))) {
                continue;
            }

            // Keep each affected cell stable through the single catalog
            // publication. A partial set is unsafe before a subsequent insert.
            let cell_guard = self
                .compaction_lock
                .try_acquire(&patch_key)
                .ok_or_else(|| {
                    crate::ChunkDbError::Config(format!("cell {key_str} is being rewritten"))
                })?;

            guards.push(cell_guard);

            // Only apply patches up to the compaction snapshot
            let patches = self.patch_log.get_patches_up_to(&patch_key, compact_tx);
            if patches.is_empty() {
                continue;
            }
            let patches_count = patches.len();

            // Read the cell's coordinates *after* taking the lock — a split
            // that committed before we locked has already removed the parents.
            let matching_chunks = self
                .catalog
                .chunks_for_cell(table_name, level, row_bucket)?;

            if matching_chunks.is_empty() {
                return Err(crate::ChunkDbError::ChunkNotFound(format!(
                    "no base files for pending changes in {key_str}"
                )));
            }

            let new_version = match version {
                Some(tx) => tx,
                None => {
                    let tx = self.catalog.next_transaction_id()?;
                    version = Some(tx);
                    tx
                }
            };

            let mut matches = std::collections::HashMap::new();
            for entry in &patches {
                let ids = match &entry.op {
                    PatchOp::Delete(ids) => ids.as_slice(),
                    PatchOp::Update(batch) => row_ids(batch)?,
                    PatchOp::Insert(_) => {
                        return Err(crate::ChunkDbError::Serialization(
                            "unexpected insert on a cell patch key".into(),
                        ))
                    }
                };
                for &id in ids {
                    matches.insert(id, std::collections::HashSet::new());
                }
            }
            for (coord, version) in &matching_chunks {
                let path = chunk_path(self.base_path, table_name, coord, *version);
                let batch = align_schema(read_parquet_file(&path)?, &schema)?;
                let bytes_before = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);

                // Chunk files hold __row_id + one column group; patch batches
                // carry the full table schema. Project before applying.
                let projected = project_patches_to_schema(&patches, &batch.schema())?;
                let mut touched = false;
                let mut duplicate = None;
                let compacted = apply_tracked(batch, &projected, |id| {
                    if !matches.entry(id).or_default().insert(coord.col_group) {
                        duplicate = Some(id);
                    }
                    touched = true;
                })?;
                if let Some(id) = duplicate {
                    return Err(crate::ChunkDbError::Serialization(format!(
                        "duplicate __row_id {id} in physical group {}",
                        coord.col_group
                    )));
                }
                if !touched {
                    continue;
                }

                let new_path = chunk_path(self.base_path, table_name, coord, new_version);
                write_table_parquet(&new_path, &compacted, self.config)?;
                let bytes_after = std::fs::metadata(&new_path).map(|m| m.len()).unwrap_or(0);

                versions.push((coord.clone(), new_version));

                total.chunks_compacted += 1;
                total.bytes_before += bytes_before;
                total.bytes_after += bytes_after;
            }

            if let Some((id, hits)) = matches.iter().find(|(_, hits)| {
                hits.len() != groups as usize || hits.iter().any(|&group| group >= groups)
            }) {
                return Err(crate::ChunkDbError::Serialization(format!(
                    "expected {groups} column groups for __row_id {id}, found {hits:?}"
                )));
            }
            total.patches_applied += patches_count;

            retired.push((patch_key, compact_tx));
        }

        // Every input was readable and every output was synced. Publish once
        // before retiring changes, including across vertical column groups.
        if !versions.is_empty() {
            self.catalog
                .publish_chunks(table_name, &versions, &retired)?;
            self.patch_log.retire_materialized(&retired);
            self.chunk_cache.clear();
        }

        Ok(total)
    }
}

fn read_parquet_file(path: &Path) -> Result<RecordBatch> {
    let file = std::fs::File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let schema = builder.schema().clone();
    let reader = builder.build()?;
    let batches: Vec<RecordBatch> = reader.collect::<std::result::Result<Vec<_>, _>>()?;
    if batches.is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }
    Ok(arrow::compute::concat_batches(
        &batches[0].schema(),
        &batches,
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_noop_result() {
        let result = CompactionResult::noop();
        assert_eq!(result.chunks_compacted, 0);
        assert_eq!(result.bytes_before, 0);
        assert_eq!(result.bytes_after, 0);
        assert_eq!(result.patches_applied, 0);
    }
}
