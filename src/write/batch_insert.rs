use arrow::array::{
    Array, ArrayRef, BooleanArray, Int64Array, StringArray,
    TimestampMicrosecondArray, UInt32Array, UInt64Array,
};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Int16Type, Int32Type, Int8Type, Schema, SchemaRef,
    UInt16Type, UInt32Type, UInt8Type,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use crate::api::database::{hot_buffer_key, patch_key, patched_cell};
use crate::catalog::{HashRegistry, VersionCatalog};
use crate::config::table_config::TableConfig;
use crate::partitioning::{
    bucket_at_level, cell_is_splittable, i64_to_ordered_u64, range_level_is_splittable,
    is_immediate_child, refine_cell, ColumnGroupMapper, DimensionMap, LevelMap, SplitAxis,
};
use crate::query::chunk_merger::{vertical_join, RowKey};
use crate::storage::{
    chunk_path, write_table_parquet, CellCoordinate, ChunkCache, ChunkCoordinate, Manifest,
};
use crate::write::patch_apply::{
    align_schema, apply_tracked, filter_batch, find_buffered, merge_buffered, project_batch,
    project_patches_to_schema, row_ids as batch_ids,
};
use crate::write::patch_log::{PatchEntry, PatchLog, PatchMap, PatchOp};
use crate::{ChunkDbError, Result};
use crate::config::table_config::RowIdStrategy;
use parquet::arrow::ProjectionMask;
use arrow::array::RecordBatch;
use parquet::arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AdaptiveSplitAxis {
    Local(SplitAxis),
    Row,
}

#[derive(Debug, Clone, Copy)]
struct SplitCandidate {
    axis: AdaptiveSplitAxis,
    /// Number of binary refinements before this data actually occupies both
    /// children. Empty intermediate children are legal and sometimes
    /// unavoidable when values sit near a coarse-cell boundary.
    levels_until_partition: u16,
    max_child_rows: usize,
    imbalance: usize,
}

/// What `compact` did.
#[derive(Debug, Default)]
pub struct CompactionResult {
    /// Files rewritten because they held rows with pending changes.
    pub chunks_compacted: usize,
    pub bytes_before: u64,
    pub bytes_after: u64,
    pub patches_applied: usize,
    /// Local adaptive cells coalesced after patches were materialized.
    pub cells_merged: usize,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RebalanceResult {
    pub cells_merged: usize,
    pub files_rewritten: usize,
    pub rows_rewritten: usize,
}

/// What a publication brings to one file.
#[derive(Default)]
struct Target<'a> {
    /// Positions of the new rows that belong to it.
    rows: Option<UInt64Array>,
    /// Pending changes of its row cell. Its rows may be in other files.
    changes: &'a [PatchEntry],
}

/// The pending changes of a row cell, and the rows that they concern.
struct CellChanges<'a> {
    entries: &'a [PatchEntry],
    ids: HashSet<u64>,
}

/// Where a live row is now. Changes to a buffered row stay in the buffer.
struct LiveRow {
    cell: CellCoordinate,
    buffered: bool,
}

/// Batch inserter for a table
pub struct BatchInserter {
    config: Arc<TableConfig>,
    catalog: Arc<VersionCatalog>,
    column_mapper: ColumnGroupMapper,
    base_path: PathBuf,
    level_map: Arc<LevelMap>,
    dimension_map: Arc<DimensionMap>,
    patch_log: Arc<PatchLog>,
    chunk_cache: Arc<ChunkCache>,
    /// Shared per-table lock protecting the read/merge/write/catalog sequence.
    write_lock: Arc<Mutex<()>>,
    manifest: Arc<Manifest>,
}

impl BatchInserter {
    /// All inserters of a table must share its `write_lock`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        config: Arc<TableConfig>,
        catalog: Arc<VersionCatalog>,
        level_map: Arc<LevelMap>,
        dimension_map: Arc<DimensionMap>,
        patch_log: Arc<PatchLog>,
        chunk_cache: Arc<ChunkCache>,
        write_lock: Arc<Mutex<()>>,
        manifest: Arc<Manifest>,
    ) -> Self {
        let column_mapper = ColumnGroupMapper::new(&config);
        let base_path = PathBuf::from(&config.storage.base_path);

        Self {
            config,
            catalog,
            column_mapper,
            base_path,
            level_map,
            dimension_map,
            patch_log,
            chunk_cache,
            write_lock,
            manifest,
        }
    }

    /// Run one operation as the only writer of the table. Afterwards list its
    /// files for other programs, also when a later step failed: the earlier
    /// ones may have been published. Returns both outcomes.
    fn exclusive<T>(&self, operation: impl FnOnce() -> Result<T>) -> (Result<T>, Result<()>) {
        let _guard = self.write_lock.lock().unwrap();
        let result = operation();
        let listed = self
            .catalog
            .capture(&self.config.name, || ())
            .and_then(|(chunks, ())| self.manifest.update(&chunks));
        (result, listed)
    }

    /// For the operations that add rows. The rows are safe even if the list of
    /// files is not, and a program that got an error would add them again. The
    /// next operation on the table repairs the list.
    fn add<T>(&self, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        let (result, listed) = self.exclusive(operation);
        if let Err(error) = listed {
            tracing::warn!(table = %self.config.name, %error, "manifest not updated");
        }
        result
    }

    /// For the operations that can be repeated. They promise that other
    /// programs find the result, so an outdated list is an error.
    fn reorganize<T>(&self, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        let (result, listed) = self.exclusive(operation);
        let result = result?;
        listed.map_err(|source| ChunkDbError::Manifest {
            table: self.config.name.clone(),
            source: Box::new(source),
        })?;
        Ok(result)
    }

    /// Insert a batch of data
    ///
    /// The configured identity is derived when omitted. A later insert may
    /// replace an existing ID in the same leaf. Moving an ID requires a delete.
    pub fn insert(&self, batch: &RecordBatch) -> Result<u64> {
        self.add(|| {
            let (rows, row_id_floor) = self.prepare_batch(batch, false)?;
            self.flush_hot_locked()?;
            // Generated IDs are new. Only the others can name a stored row.
            let replace = row_id_floor.is_some()
                || !matches!(self.config.row_id_strategy, RowIdStrategy::Snowflake);
            let keys = self.patch_keys(batch_ids(&rows)?);
            let pending = self.patch_log.linked(&self.config.name, &keys);
            let (version, _) = self.write_files(&rows, replace, row_id_floor, &pending)?;
            Ok(version)
        })
    }

    /// Where the log keeps the changes to stored rows with these IDs.
    fn patch_keys(&self, ids: &[u64]) -> Vec<Vec<u8>> {
        let router = self.level_map.routing();
        let cells: HashSet<_> = ids.iter().map(|&id| router.route(id)).collect();
        cells
            .into_iter()
            .map(|(level, bucket)| patch_key(&self.config.name, level, bucket))
            .collect()
    }

    /// Write new rows and pending changes to the files, in one publication.
    ///
    /// `pending` must hold whole calls (see `PatchLog::linked`), because other
    /// programs see each publication without the log. It must also hold all
    /// the changes in the row cells that receive rows: a pending delete is
    /// older than a new row with the same ID.
    fn write_files(
        &self,
        rows: &RecordBatch,
        replace: bool,
        row_id_floor: Option<u64>,
        pending: &PatchMap,
    ) -> Result<(u64, CompactionResult)> {
        let table = &self.config.name;
        let schema = self.config.arrow_schema();
        let groups = self.column_mapper.num_groups();
        let through = self.catalog.current_transaction_id();
        let mut result = CompactionResult::default();

        // 1. Find the files that receive rows.
        let ids = batch_ids(rows)?;
        // With more axes a row that is replaced must stay in its leaf. An ID
        // cannot occur in two hash or range partitions at the same time.
        let partitioning = &self.config.partitioning;
        let existing = if partitioning.hash_dimensions.is_empty()
            && partitioning.range_dimensions.is_empty()
        {
            HashMap::new()
        } else {
            self.existing_rows(ids)?
        };
        let mut placed: HashMap<CellCoordinate, Vec<u64>> = HashMap::new();
        for (index, (id, cell)) in ids.iter().zip(self.route_rows(rows)?).enumerate() {
            if existing.get(id).is_some_and(|current| *current != cell) {
                return Err(ChunkDbError::Config(format!(
                    "insert moves __row_id {id} between cells; use delete_rows + insert"
                )));
            }
            placed.entry(cell).or_default().push(index as u64);
        }
        let mut targets: BTreeMap<ChunkCoordinate, Target> = BTreeMap::new();
        for (cell, positions) in placed {
            let rows = Some(UInt64Array::from(positions));
            for group in 0..groups {
                let target = Target { rows: rows.clone(), changes: &[] };
                targets.insert(cell.with_col_group(group), target);
            }
        }

        // 2. Add those that may hold a row with a pending change.
        let mut changed: HashMap<(u16, u64), CellChanges> = HashMap::new();
        for (key, entries) in pending {
            // The changes to buffered rows are already in `rows`.
            if *key == hot_buffer_key(table) {
                continue;
            }
            let mut ids = HashSet::new();
            for entry in entries {
                match &entry.op {
                    PatchOp::Update(rows) => ids.extend(batch_ids(rows)?),
                    PatchOp::Delete(deleted) => ids.extend(deleted),
                    PatchOp::Insert(_) => {
                        return Err(ChunkDbError::Serialization(
                            "unexpected insert on a cell patch key".into(),
                        ))
                    }
                }
            }
            changed.insert(patched_cell(table, key)?, CellChanges { entries, ids });
            result.patches_applied += entries.len();
        }
        let (files, ()) = self.catalog.capture(table, || ())?;
        for file in files.iter() {
            if let Some(cell) = changed.get(&(file.coord.level, file.coord.row_bucket)) {
                targets.entry(file.coord.clone()).or_default().changes = cell.entries;
            }
        }

        // 3. Write every file once, with its changes and then its new rows.
        let version = self.catalog.next_transaction_id()?;
        let mut versions = Vec::with_capacity(targets.len());
        let mut found: HashMap<(u16, u64, u16), HashSet<u64>> = HashMap::new();
        // The largest column-group file of every logical cell that grew.
        let mut peaks: HashMap<CellCoordinate, usize> = HashMap::new();
        for (coord, target) in &targets {
            let current = self
                .catalog
                .get_latest_version(table, coord)?
                .map(|version| chunk_path(&self.base_path, table, coord, version));
            let mut batch = match &current {
                Some(path) => align_schema(Self::read_parquet_file(path)?, &schema)?,
                None => RecordBatch::new_empty(self.group_schema(coord.col_group)?),
            };
            let mut touched = false;
            if !target.changes.is_empty() {
                let group = (coord.level, coord.row_bucket, coord.col_group);
                let found = found.entry(group).or_default();
                let mut repeated = None;
                let changes = project_patches_to_schema(target.changes, &batch.schema())?;
                batch = apply_tracked(batch, &changes, |id| {
                    touched = true;
                    if !found.insert(id) {
                        repeated = Some(id);
                    }
                })?;
                if let Some(id) = repeated {
                    return Err(ChunkDbError::Serialization(format!(
                        "duplicate __row_id {id} in physical group {}",
                        coord.col_group
                    )));
                }
            }
            if let Some(positions) = &target.rows {
                let new = project_batch(rows, &batch.schema())?;
                let new = arrow::compute::take_record_batch(&new, positions)?;
                batch = append_rows(batch, new, replace)?;
                let peak = peaks.entry(coord.cell()).or_default();
                *peak = (*peak).max(batch.num_rows());
            } else if !touched {
                continue;
            }
            let path = chunk_path(&self.base_path, table, coord, version);
            write_table_parquet(&path, &batch, &self.config)?;
            versions.push((coord.clone(), version));
            if let Some(current) = current.filter(|_| touched) {
                result.chunks_compacted += 1;
                result.bytes_before += std::fs::metadata(current)?.len();
                result.bytes_after += std::fs::metadata(path)?.len();
            }
        }
        // A change without its row would be lost with the publication.
        for (&(level, bucket), CellChanges { ids, .. }) in &changed {
            for group in 0..groups {
                let found = found.get(&(level, bucket, group)).map_or(0, HashSet::len);
                if found != ids.len() {
                    return Err(ChunkDbError::Serialization(format!(
                        "table {table:?} has pending changes for {} rows of cell {level}:{bucket}, \
                         but column group {group} holds {found} of them",
                        ids.len()
                    )));
                }
            }
        }

        // 4. Publish them together, and forget the changes they contain.
        if ids.is_empty() && pending.is_empty() {
            return Ok((version, result));
        }
        self.update_range_stats(rows)?;
        let retired: Vec<_> = pending.keys().map(|key| (key.clone(), through)).collect();
        self.catalog
            .publish(table, &versions, &self.patch_log, &retired, row_id_floor)?;
        for coord in targets.keys() {
            self.chunk_cache
                .invalidate(&RowKey::from(coord).cache_key(table));
        }
        self.split_overflowing(peaks);
        Ok((version, result))
    }

    /// Adaptive grid: split every logical cell whose largest physical
    /// column-group file overflowed. The chooser evaluates local hash, local
    /// range, and global row candidates from the actual data.
    fn split_overflowing(&self, peaks: HashMap<CellCoordinate, usize>) {
        let Some(max_cell_rows) = self.config.partitioning.max_cell_rows else {
            return;
        };
        let mut worklist: Vec<CellCoordinate> = peaks
            .into_iter()
            .filter(|&(_, rows)| rows as u64 > max_cell_rows)
            .map(|(cell, _)| cell)
            .collect();
        // A global row split can invalidate pending local splits. Traverse
        // both roots and siblings in a stable order independent of HashMap.
        worklist.sort_unstable();
        while let Some(cell) = worklist.pop() {
            // Publication is already durable. A maintenance failure must
            // not turn a committed insert into a retryable write failure.
            let mut children = match self.split_adaptive_cell(&cell) {
                Ok(children) => children,
                Err(error) => {
                    tracing::warn!(%error, ?cell, "adaptive split deferred after insert");
                    continue;
                }
            };
            children.sort_unstable();
            for (child_cell, child_rows) in children {
                if child_rows as u64 > max_cell_rows {
                    worklist.push(child_cell);
                }
            }
        }
    }

    /// The columns of a file of this column group.
    fn group_schema(&self, group: u16) -> Result<SchemaRef> {
        let schema = self.config.arrow_schema();
        let mut fields = vec![schema.field_with_name("__row_id")?.clone()];
        for name in self.column_mapper.get_columns_in_group(group) {
            fields.push(schema.field_with_name(name)?.clone());
        }
        Ok(Arc::new(Schema::new(fields)))
    }

    /// Buffered insert (hot buffer): assign row ids, then record the batch as
    /// an Insert entry in the WAL-backed PatchLog under the table's hot key.
    /// Durable (fsynced) and visible to queries on return; materialized to
    /// Parquet later by `flush_hot`.
    pub fn buffer_insert(&self, batch: &RecordBatch) -> Result<u64> {
        self.add(|| self.buffer_locked(batch))
    }

    fn buffer_locked(&self, batch: &RecordBatch) -> Result<u64> {
        let (prepared, floor) = self.prepare_batch(batch, false)?;
        let ids = batch_ids(&prepared)?;
        // Buffered writes are append-only. Otherwise filtering a hot row
        // independently of its base would change the result of a query.
        if !matches!(self.config.row_id_strategy, RowIdStrategy::Snowflake)
            || batch.schema().index_of("__row_id").is_ok()
        {
            if !self.existing_rows(ids)?.is_empty() {
                return Err(ChunkDbError::Config(
                    "buffered insert would replace an existing ID".into(),
                ));
            }
            let incoming: HashSet<u64> = ids.iter().copied().collect();
            let buffered = self.buffered_entries();
            if !find_buffered(&buffered, &incoming)?.is_empty() {
                return Err(ChunkDbError::Config("duplicate ID in hot buffer".into()));
            }
            // Reusing an ID deleted from the buffer would insert it twice in
            // the same buffer. Close the old incarnation first.
            if buffered.iter().any(|entry| {
                matches!(&entry.op, PatchOp::Delete(gone) if gone.iter().any(|id| incoming.contains(id)))
            }) {
                self.flush_hot_locked()?;
            }
        }
        let tx_id = self.catalog.next_transaction_id()?;
        self.patch_log.record_batch(
            tx_id,
            vec![(hot_buffer_key(&self.config.name), PatchOp::Insert(prepared))],
        )?;
        if let Some(floor) = floor {
            self.catalog.observe_buffered_row_ids(floor);
        }
        Ok(tx_id)
    }

    /// Record an update after proving that its partition keys still route to
    /// the row's current physical leaf. Moving a row between rectangles is a
    /// delete+insert operation; rejecting it here prevents the historical
    /// failure mode where the row became invisible to pruning on its new key.
    ///
    /// Corrections to rows still in the hot buffer are journaled next to them,
    /// in the same WAL transaction as those to materialized rows.
    pub fn update_rows(&self, batch: &RecordBatch) -> Result<u64> {
        let _write_guard = self.write_lock.lock().unwrap();
        let (batch, _) = self.prepare_batch(batch, true)?;
        let row_ids = batch_ids(&batch)?;
        let current = self.locate_rows(row_ids)?;
        for (&id, target) in row_ids.iter().zip(self.route_rows(&batch)?) {
            let cell = &current.get(&id).ok_or_else(|| missing_row(id))?.cell;
            if *cell != target {
                return Err(ChunkDbError::Config(format!(
                    "update moves __row_id {id} from cell {cell:?} to {target:?}; use delete_rows + insert"
                )));
            }
        }
        let mut by_key: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
        for (index, id) in row_ids.iter().enumerate() {
            by_key.entry(self.change_key(&current[id])).or_default().push(index);
        }
        let ops = by_key
            .into_iter()
            .map(|(key, indices)| Ok((key, PatchOp::Update(take_batch_rows(&batch, &indices)?))))
            .collect::<Result<Vec<_>>>()?;
        let tx_id = self.catalog.next_transaction_id()?;
        self.patch_log.record_batch(tx_id, ops)?;
        Ok(tx_id)
    }

    pub fn delete_rows(&self, ids: &[u64]) -> Result<u64> {
        let _write_guard = self.write_lock.lock().unwrap();
        validate_unique_ids(ids)?;
        let current = self.locate_rows(ids)?;
        let mut by_key: HashMap<Vec<u8>, Vec<u64>> = HashMap::new();
        for &id in ids {
            let row = current.get(&id).ok_or_else(|| missing_row(id))?;
            by_key.entry(self.change_key(row)).or_default().push(id);
        }
        let ops = by_key
            .into_iter()
            .map(|(key, ids)| (key, PatchOp::Delete(ids)))
            .collect();
        let tx_id = self.catalog.next_transaction_id()?;
        self.patch_log.record_batch(tx_id, ops)?;
        Ok(tx_id)
    }

    /// Patch-log key holding the changes to a live row.
    fn change_key(&self, row: &LiveRow) -> Vec<u8> {
        let table = &self.config.name;
        if row.buffered {
            hot_buffer_key(table)
        } else {
            patch_key(table, row.cell.row_level, row.cell.row_bucket)
        }
    }

    fn buffered_entries(&self) -> Vec<PatchEntry> {
        self.patch_log
            .get_patches(&hot_buffer_key(&self.config.name))
    }

    /// Find the live rows among `ids`, in the hot buffer or on disk. An ID in
    /// the buffer supersedes a deleted row of the same ID in a base file.
    fn locate_rows(&self, ids: &[u64]) -> Result<HashMap<u64, LiveRow>> {
        let entries = self.buffered_entries();
        let buffered = find_buffered(&entries, &ids.iter().copied().collect())?;
        let stored: Vec<u64> = ids
            .iter()
            .copied()
            .filter(|id| !buffered.contains_key(id))
            .collect();
        let live = |cell, buffered| LiveRow { cell, buffered };
        let mut rows: HashMap<_, _> = self
            .existing_rows(&stored)?
            .into_iter()
            .map(|(id, cell)| (id, live(cell, false)))
            .collect();
        if !buffered.is_empty() {
            // Older versions stored the schema of each input, so give all the
            // versions of these rows the one of the table.
            let mut used: Vec<_> = buffered.values().map(|&(entry, _)| entry).collect();
            used.sort_unstable();
            used.dedup();
            let schema = self.config.arrow_schema();
            let batches = used
                .iter()
                .map(|&entry| match &entries[entry].op {
                    PatchOp::Insert(rows) | PatchOp::Update(rows) => project_batch(rows, &schema),
                    PatchOp::Delete(_) => unreachable!("a deleted row has no version"),
                })
                .collect::<Result<Vec<_>>>()?;
            let positions: Vec<_> = buffered
                .into_values()
                .map(|(entry, row)| (used.partition_point(|&other| other < entry), row))
                .collect();
            let current = arrow::compute::interleave_record_batch(
                &batches.iter().collect::<Vec<_>>(),
                &positions,
            )?;
            rows.extend(
                batch_ids(&current)?
                    .iter()
                    .zip(self.route_rows(&current)?)
                    .map(|(&id, cell)| (id, live(cell, true))),
            );
        }
        Ok(rows)
    }

    /// The leaf where each row belongs according to its partition values.
    fn route_rows(&self, batch: &RecordBatch) -> Result<Vec<CellCoordinate>> {
        let row_ids = batch_ids(batch)?;
        let raw_hashes = self.calculate_raw_hashes(batch)?;
        let range_values = self.calculate_range_values(batch)?;
        let hash_base_buckets: Vec<u64> = self
            .config
            .partitioning
            .hash_dimensions
            .iter()
            .map(|dimension| dimension.num_buckets)
            .collect();
        let range_chunk_sizes: Vec<u64> = self
            .config
            .partitioning
            .range_dimensions
            .iter()
            .map(|dimension| dimension.chunk_size)
            .collect();

        let row_router = self.level_map.routing();
        let dimension_router = self.dimension_map.routing();
        let mut cells = Vec::with_capacity(batch.num_rows());
        for (index, &row_id) in row_ids.iter().enumerate() {
            let row_cell = row_router.route(row_id);
            let raw_hash_row: Vec<_> = raw_hashes
                .iter()
                .map(|dimension| dimension[index])
                .collect();
            let range_row: Vec<_> = range_values
                .iter()
                .map(|dimension| dimension[index])
                .collect();
            cells.push(dimension_router.route(
                row_cell.0,
                row_cell.1,
                &raw_hash_row,
                &hash_base_buckets,
                &range_row,
                &range_chunk_sizes,
            )?);
        }
        Ok(cells)
    }

    /// Called only during exclusive database recovery, before a checkpoint.
    /// Scan a single physical group per leaf, retaining IDs for at most one
    /// row bucket at a time in addition to the live hot buffer.
    pub(crate) fn recovered_id_floor(&self, scan_files: bool) -> Result<u64> {
        let table = &self.config.name;
        let mut floor = 0;
        let mut hot = HashSet::new();
        let duplicate = |id| {
            ChunkDbError::Serialization(format!(
                "duplicate Snowflake ID {id} in table {table:?} during recovery"
            ))
        };
        for entry in self.buffered_entries() {
            // Changes only name IDs that a previous insert introduced.
            let PatchOp::Insert(batch) = entry.op else {
                continue;
            };
            for &id in batch_ids(&batch)? {
                floor = floor.max(next_after_id(id)?);
                if scan_files && !hot.insert(id) {
                    return Err(duplicate(id));
                }
            }
        }
        if !scan_files {
            return Ok(floor);
        }

        let mut chunks = self.catalog.all_chunks(table)?;
        chunks.retain(|(coord, _)| coord.col_group == 0);
        chunks.sort_unstable_by_key(|(coord, _)| (coord.level, coord.row_bucket));
        let router = self.level_map.routing();
        let mut previous = None;
        let mut seen = HashSet::new();
        let mut deleted = HashSet::new();
        for (coord, version) in chunks {
            let cell = (coord.level, coord.row_bucket);
            if previous != Some(cell) {
                seen.clear();
                deleted.clear();
                // A buffered insert may legitimately reuse a deleted ID.
                if !hot.is_empty() {
                    for entry in self.patch_log.get_patches(&patch_key(table, cell.0, cell.1)) {
                        if let PatchOp::Delete(ids) = entry.op {
                            deleted.extend(ids);
                        }
                    }
                }
                previous = Some(cell);
            }
            let path = chunk_path(&self.base_path, table, &coord, version);
            for batch in id_reader(std::fs::File::open(path)?, None)? {
                for &id in batch_ids(&batch?)? {
                    if router.route(id) != cell {
                        return Err(ChunkDbError::Serialization(format!(
                            "misrouted Snowflake ID {id} in table {table:?} during recovery"
                        )));
                    }
                    if !seen.insert(id) || (hot.contains(&id) && !deleted.contains(&id)) {
                        return Err(duplicate(id));
                    }
                    floor = floor.max(next_after_id(id)?);
                }
            }
        }
        Ok(floor)
    }

    /// Locate only requested IDs. Column group zero always contains the ID.
    /// A pending delete hides an ID even if its old base still contains it.
    fn existing_rows(&self, ids: &[u64]) -> Result<HashMap<u64, CellCoordinate>> {
        let table = &self.config.name;
        let mut targets: HashMap<(u16, u64), HashSet<u64>> = HashMap::new();
        let router = self.level_map.routing();
        for &id in ids {
            targets.entry(router.route(id)).or_default().insert(id);
        }
        drop(router);
        if targets.is_empty() {
            return Ok(HashMap::new());
        }
        for (&(level, bucket), wanted) in &mut targets {
            for entry in self.patch_log.get_patches(&patch_key(table, level, bucket)) {
                if let PatchOp::Delete(deleted) = entry.op {
                    for id in deleted {
                        wanted.remove(&id);
                    }
                }
            }
        }

        let mut actual = HashMap::new();
        for (coord, version) in self.catalog.all_chunks(table)? {
            if coord.col_group != 0 {
                continue;
            }
            let Some(wanted) = targets.get(&(coord.level, coord.row_bucket)) else {
                continue;
            };
            // Comparing is much cheaper than hashing every stored ID, and few
            // calls look for IDs all over a cell.
            let (Some(&low), Some(&high)) = (wanted.iter().min(), wanted.iter().max()) else {
                continue;
            };
            let path = chunk_path(&self.base_path, table, &coord, version);
            let file = std::fs::File::open(&path)?;
            let row_key = RowKey::from(&coord);
            let mut key = b"ids:".to_vec();
            key.extend_from_slice(&row_key.cache_key(table));
            let checked = row_key.checked_id_key(table);
            let cached = self
                .chunk_cache
                .get(&checked, &[version])
                .or_else(|| self.chunk_cache.get(&key, &[version]));
            let stored = if let Some(batch) = cached {
                batch
            } else {
                // Older files could contain an explicit ID unrelated to the
                // key. Check both columns once, retaining only the ID column.
                let grid = &self.config.partitioning;
                let pk = match &self.config.row_id_strategy {
                    RowIdStrategy::SingleColumn(name)
                        if grid.range_dimensions.is_empty() && grid.hash_dimensions.is_empty() =>
                    {
                        Some(name.as_str())
                    }
                    _ => None,
                };
                // A damaged optional column must not prevent ID-only validation.
                let (batches, verified) = match self.read_ids(file, pk) {
                    Err(_) if pk.is_some() => self.read_ids(std::fs::File::open(&path)?, None)?,
                    result => result?,
                };
                let Some(first) = batches.first() else {
                    continue;
                };
                let batch = arrow::compute::concat_batches(&first.schema(), &batches)?;
                if verified {
                    key = checked;
                }
                self.chunk_cache.put(key, vec![version], batch.clone());
                batch
            };
            for &id in batch_ids(&stored)? {
                if (low..=high).contains(&id)
                    && wanted.contains(&id)
                    && actual.insert(id, coord.cell()).is_some()
                {
                    return Err(ChunkDbError::Serialization(format!(
                        "duplicate stored __row_id {id}"
                    )));
                }
            }
        }
        Ok(actual)
    }

    /// Discard the optional primary key after checking each batch. Only the
    /// IDs need to survive until the reader has finished scanning the file.
    fn read_ids(
        &self,
        file: std::fs::File,
        pk: Option<&str>,
    ) -> Result<(Vec<RecordBatch>, bool)> {
        let mut verified = pk.is_some();
        let mut batches = Vec::new();
        for batch in id_reader(file, pk.map(|name| (name, self.chunk_cache.as_ref())))? {
            let batch = batch?;
            if verified {
                verified = pk
                    .and_then(|name| batch.column_by_name(name))
                    .is_some_and(|col| col.null_count() == 0)
                    && self.get_or_generate_row_ids(&batch, false)? == batch_ids(&batch)?;
            }
            batches.push(batch.project(&[batch.schema().index_of("__row_id")?])?);
        }
        Ok((batches, verified))
    }

    /// Write the buffered rows to the files, with every pending change that
    /// must reach them at the same time.
    pub fn flush_hot(&self) -> Result<Option<u64>> {
        self.reorganize(|| self.flush_hot_locked())
    }

    fn flush_hot_locked(&self) -> Result<Option<u64>> {
        let table = &self.config.name;
        let entries = self.buffered_entries();
        if entries.is_empty() {
            return Ok(None);
        }
        let rows = merge_buffered(&self.config.arrow_schema(), &entries)?;
        let mut keys = self.patch_keys(batch_ids(&rows)?);
        keys.push(hot_buffer_key(table));
        let (version, _) = self.write_pending(&rows, &self.patch_log.linked(table, &keys))?;
        Ok(Some(version))
    }

    /// Write pending changes, where `rows` are the current buffered rows.
    fn write_pending(
        &self,
        rows: &RecordBatch,
        pending: &PatchMap,
    ) -> Result<(u64, CompactionResult)> {
        let (rows, _) = self.prepare_batch(rows, false)?;
        // Publish the allocator past every ID the buffer has used, including
        // rows deleted before reaching a file.
        let mut floor = None;
        if matches!(self.config.row_id_strategy, RowIdStrategy::Snowflake) {
            for entry in pending.get(&hot_buffer_key(&self.config.name)).into_iter().flatten() {
                if let PatchOp::Insert(rows) = &entry.op {
                    if let Some(&last) = batch_ids(rows)?.iter().max() {
                        floor = floor.max(Some(next_after_id(last)?));
                    }
                }
            }
        }
        self.write_files(&rows, false, floor, pending)
    }

    pub(crate) fn compact(&self) -> Result<CompactionResult> {
        self.reorganize(|| {
            let pending = self.patch_log.snapshot(&self.config.name);
            let mut result = CompactionResult::default();
            if !pending.is_empty() {
                let buffered = pending.get(&hot_buffer_key(&self.config.name));
                let rows = merge_buffered(
                    &self.config.arrow_schema(),
                    buffered.map_or(&[], Vec::as_slice),
                )?;
                (_, result) = self.write_pending(&rows, &pending)?;
            }
            result.cells_merged = self.rebalance_locked()?.cells_merged;
            Ok(result)
        })
    }

    /// Coalesce underfilled local hash/range siblings after deletes have been
    /// compacted. Merges are intentionally absent from the insert hot path to
    /// avoid split/merge oscillation; `ChunkDb::compact` invokes this once the
    /// row-cell patch log is clean, and callers may trigger it explicitly.
    pub fn rebalance_underfilled(&self) -> Result<RebalanceResult> {
        self.reorganize(|| self.rebalance_locked())
    }

    fn rebalance_locked(&self) -> Result<RebalanceResult> {
        let Some(max_cell_rows) = self.config.partitioning.max_cell_rows else {
            return Ok(RebalanceResult::default());
        };
        let min_cell_rows = (max_cell_rows / 4).max(1) as usize;
        let max_cell_rows = max_cell_rows as usize;
        let hash_base_buckets: Vec<u64> = self.config.partitioning.hash_dimensions
            .iter()
            .map(|dimension| dimension.num_buckets)
            .collect();
        let mut result = RebalanceResult::default();

        loop {
            let all_chunks = self.catalog.all_chunks(&self.config.name)?;
            let mut leaves: HashMap<CellCoordinate, Vec<(ChunkCoordinate, u64)>> = HashMap::new();
            for (coord, version) in all_chunks {
                leaves.entry(coord.cell()).or_default().push((coord, version));
            }

            // Deepest nodes first. After one successful merge we rebuild the
            // view, allowing a newly formed parent to merge again safely.
            let mut internal = self.dimension_map.snapshot();
            internal.sort_by_key(|(cell, _)| {
                std::cmp::Reverse(
                    cell.hash_levels.iter().map(|&v| v as usize).sum::<usize>()
                        + cell.range_levels.iter().map(|&v| v as usize).sum::<usize>()
                )
            });
            let internal_cells: Vec<_> = internal.iter()
                .map(|(cell, _)| cell.clone())
                .collect();

            let mut merged_one = false;
            for (parent, axis) in internal {
                // Both immediate branches must be physical leaves (an absent
                // branch is fine). Never merge one leaf over a sibling branch
                // that has itself already been refined.
                let mut has_internal_child = false;
                for child in &internal_cells {
                    if is_immediate_child(&parent, child, axis, &hash_base_buckets)? {
                        has_internal_child = true;
                        break;
                    }
                }
                if has_internal_child {
                    continue;
                }
                let mut child_cells = Vec::new();
                for child in leaves.keys() {
                    if is_immediate_child(&parent, child, axis, &hash_base_buckets)? {
                        child_cells.push(child.clone());
                    }
                }
                if child_cells.is_empty()
                    || child_cells.len() > 2
                {
                    continue;
                }

                let row_key = patch_key(
                    &self.config.name,
                    parent.row_level,
                    parent.row_bucket,
                );
                if self.patch_log.has_patches(&row_key) {
                    continue;
                }

                let mut child_rows = Vec::with_capacity(child_cells.len());
                let mut complete = true;
                for child in &child_cells {
                    let Some(chunks) = leaves.get(child) else {
                        complete = false;
                        break;
                    };
                    let Some((coord, version)) = chunks.iter().min_by_key(|(coord, _)| coord.col_group) else {
                        complete = false;
                        break;
                    };
                    let path = chunk_path(
                        &self.base_path,
                        &self.config.name,
                        coord,
                        *version,
                    );
                    child_rows.push(Self::read_parquet_file(&path)?.num_rows());
                }
                if !complete {
                    continue;
                }
                let combined_rows: usize = child_rows.iter().sum();
                let should_merge = combined_rows <= max_cell_rows
                    && (child_cells.len() == 1
                        || child_rows.iter().all(|&rows| rows <= min_cell_rows));
                if !should_merge {
                    continue;
                }

                self.merge_dimension_children(&parent, &child_cells, &leaves, &mut result)?;
                merged_one = true;
                break;
            }

            if !merged_one {
                break;
            }
        }

        Ok(result)
    }

    fn merge_dimension_children(
        &self,
        parent: &CellCoordinate,
        children: &[CellCoordinate],
        leaves: &HashMap<CellCoordinate, Vec<(ChunkCoordinate, u64)>>,
        result: &mut RebalanceResult,
    ) -> Result<()> {
        let table = &self.config.name;
        let mut by_group: HashMap<u16, Vec<(ChunkCoordinate, u64)>> = HashMap::new();
        let mut child_coords = Vec::new();
        for child in children {
            let chunks = leaves.get(child).ok_or_else(|| {
                crate::ChunkDbError::Serialization(format!(
                    "adaptive merge lost child {:?} from catalog view", child
                ))
            })?;
            for (coord, version) in chunks {
                by_group.entry(coord.col_group)
                    .or_default()
                    .push((coord.clone(), *version));
                child_coords.push(coord.clone());
            }
        }
        if by_group.len() != self.column_mapper.num_groups() as usize {
            return Err(crate::ChunkDbError::Serialization(format!(
                "adaptive merge for {:?} found {} column groups, expected {}",
                parent,
                by_group.len(),
                self.column_mapper.num_groups()
            )));
        }

        let new_version = self.catalog.next_transaction_id()?;
        let mut parent_entries = Vec::with_capacity(by_group.len());
        for (col_group, mut chunks) in by_group {
            chunks.sort_by(|(left, _), (right, _)| left.cmp(right));
            let batches = chunks.iter()
                .map(|(coord, version)| {
                    let path = chunk_path(&self.base_path, table, coord, *version);
                    Self::read_parquet_file(&path)
                })
                .collect::<Result<Vec<_>>>()?;
            let merged = if batches.len() == 1 {
                batches.into_iter().next().unwrap()
            } else {
                let combined = arrow::compute::concat_batches(&batches[0].schema(), &batches)?;
                Self::deduplicate_by_row_id(combined)?
            };
            let parent_coord = parent.with_col_group(col_group);
            let path = chunk_path(&self.base_path, table, &parent_coord, new_version);
            write_table_parquet(&path, &merged, &self.config)?;
            result.files_rewritten += 1;
            result.rows_rewritten += merged.num_rows();
            parent_entries.push((parent_coord, new_version));
        }

        let dimension_snapshot = self.dimension_map.snapshot_without(parent);
        self.catalog.commit_dimension_merge(
            table,
            &child_coords,
            &parent_entries,
            &dimension_snapshot,
        )?;
        self.dimension_map.replace(dimension_snapshot);
        for coord in &child_coords {
            self.chunk_cache.invalidate(&RowKey::from(coord).cache_key(table));
        }
        self.chunk_cache.invalidate(
            &RowKey::from(&parent.with_col_group(0)).cache_key(table),
        );
        result.cells_merged += 1;
        Ok(())
    }

    /// Validate before touching any physical group or WAL entry. Normalize
    /// order and nullability metadata so full-row patches, hot and base data
    /// share exactly the table schema, including when a batch has no nulls.
    /// The optional floor is published only on successful insert or flush.
    fn prepare_batch(&self, batch: &RecordBatch, update: bool) -> Result<(RecordBatch, Option<u64>)> {
        let expected = self.config.arrow_schema();
        let incoming = batch.schema();
        let mut names = HashSet::new();
        for (field, array) in incoming.fields().iter().zip(batch.columns()) {
            let name = field.name();
            if !names.insert(name) {
                return Err(ChunkDbError::Config(format!("duplicate column {name}")));
            }
            let target = expected.field_with_name(name)?;
            if field.data_type() != target.data_type() {
                return Err(ChunkDbError::Config(format!(
                    "column {name} expects {:?}, got {:?}",
                    target.data_type(),
                    field.data_type()
                )));
            }
            let identity = match &self.config.row_id_strategy {
                RowIdStrategy::SingleColumn(key) => key == name,
                RowIdStrategy::CompositeHash(keys) => keys.contains(name),
                RowIdStrategy::Snowflake => false,
            };
            if (identity || !target.is_nullable()) && array.null_count() > 0 {
                return Err(ChunkDbError::Config(format!(
                    "null in required column {name}"
                )));
            }
        }
        let mut arrays = Vec::with_capacity(expected.fields().len());
        for field in expected.fields().iter().skip(1) {
            let index = incoming.index_of(field.name())?;
            arrays.push(batch.column(index).clone());
        }
        let explicit = incoming.index_of("__row_id").is_ok();
        if update && !explicit {
            return Err(ChunkDbError::Config("update requires __row_id".into()));
        }
        let snowflake = matches!(self.config.row_id_strategy, RowIdStrategy::Snowflake);
        let ids = self.get_or_generate_row_ids(batch, explicit)?;
        if explicit || !snowflake {
            validate_unique_ids(&ids)?;
        }
        if explicit && !snowflake && batch_ids(batch)? != ids.as_slice() {
            return Err(ChunkDbError::Config(
                "__row_id differs from its source columns. To change identity use delete_rows + insert".into(),
            ));
        }
        let floor = if explicit && snowflake && !update {
            ids.iter().max().copied().map(next_after_id).transpose()?
        } else {
            None
        };
        arrays.insert(0, Arc::new(UInt64Array::from(ids)));
        Ok((RecordBatch::try_new(expected, arrays)?, floor))
    }

    /// Choose and execute one adaptive split for an overflowing logical cell.
    fn split_adaptive_cell(
        &self,
        cell: &CellCoordinate,
    ) -> Result<Vec<(CellCoordinate, usize)>> {
        // Worklists can contain stale parents after another item triggered a
        // global row split. An absent catalog leaf is therefore a no-op.
        let parents = self.catalog.chunks_for_logical_cell(&self.config.name, cell)?;
        if parents.is_empty() || self.dimension_map.axis_for(cell).is_some() {
            return Ok(vec![]);
        }

        let full_batch = self.read_logical_cell(&parents)?;
        if full_batch.num_rows() <= 1 {
            return Ok(vec![]);
        }

        let Some(axis) = self.choose_split_axis(cell, &full_batch)? else {
            // Every available axis is one-sided or at its representable
            // limit. Keeping one oversized file is safer than an infinite
            // chain of empty-child refinements.
            return Ok(vec![]);
        };

        match axis {
            AdaptiveSplitAxis::Local(axis) => self.split_dimension_cell(cell, axis),
            AdaptiveSplitAxis::Row => self.split_row_cell(cell.row_level, cell.row_bucket),
        }
    }

    /// Read and vertically join every physical column group for one logical
    /// cell. Split decisions must see all configured partition dimensions,
    /// regardless of which column group owns them.
    fn read_logical_cell(
        &self,
        chunks: &[(ChunkCoordinate, u64)],
    ) -> Result<RecordBatch> {
        let mut ordered = chunks.to_vec();
        ordered.sort_by_key(|(coord, _)| coord.col_group);
        let batches = ordered.iter()
            .map(|(coord, version)| {
                let path = chunk_path(
                    &self.base_path,
                    &self.config.name,
                    coord,
                    *version,
                );
                if !path.exists() {
                    return Err(crate::ChunkDbError::ChunkNotFound(
                        path.display().to_string(),
                    ));
                }
                Self::read_parquet_file(&path)
            })
            .collect::<Result<Vec<_>>>()?;

        if batches.len() == 1 {
            Ok(batches.into_iter().next().unwrap())
        } else {
            vertical_join(batches)
        }
    }

    /// Evaluate all next-level children from the observed row distribution.
    /// A local candidate is preferred when its largest child is within 10%
    /// of the best row split: it rewrites one rectangle rather than every
    /// rectangle in the row leaf. Otherwise the better-balanced row axis wins.
    fn choose_split_axis(
        &self,
        cell: &CellCoordinate,
        batch: &RecordBatch,
    ) -> Result<Option<AdaptiveSplitAxis>> {
        let raw_hashes = self.calculate_raw_hashes(batch)?;
        let range_values = self.calculate_range_values(batch)?;
        let row_id_idx = batch.schema().index_of("__row_id")?;
        let row_ids = batch.column(row_id_idx).as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| crate::ChunkDbError::Config(
                "__row_id must be UInt64".to_string(),
            ))?;

        let hash_base_buckets: Vec<u64> = self.config.partitioning.hash_dimensions
            .iter()
            .map(|dimension| dimension.num_buckets)
            .collect();
        let range_chunk_sizes: Vec<u64> = self.config.partitioning.range_dimensions
            .iter()
            .map(|dimension| dimension.chunk_size)
            .collect();

        let mut local_candidates = Vec::new();
        for index in 0..cell.hash_levels.len() {
            let axis = SplitAxis::Hash(index);
            if let Some(candidate) = evaluate_candidate(
                AdaptiveSplitAxis::Local(axis),
                cell,
                row_ids,
                &raw_hashes,
                &hash_base_buckets,
                &range_values,
                &range_chunk_sizes,
                self.config.partitioning.chunk_rows,
            )? {
                local_candidates.push(candidate);
            }
        }
        for (index, &level) in cell.range_levels.iter().enumerate() {
            if !range_level_is_splittable(range_chunk_sizes[index], level) {
                continue;
            }
            let axis = SplitAxis::Range(index);
            if let Some(candidate) = evaluate_candidate(
                AdaptiveSplitAxis::Local(axis),
                cell,
                row_ids,
                &raw_hashes,
                &hash_base_buckets,
                &range_values,
                &range_chunk_sizes,
                self.config.partitioning.chunk_rows,
            )? {
                local_candidates.push(candidate);
            }
        }

        let row_candidate = if cell_is_splittable(
            cell.row_bucket,
            self.config.partitioning.chunk_rows,
            cell.row_level,
        ) {
            evaluate_candidate(
                AdaptiveSplitAxis::Row,
                cell,
                row_ids,
                &raw_hashes,
                &hash_base_buckets,
                &range_values,
                &range_chunk_sizes,
                self.config.partitioning.chunk_rows,
            )?
        } else {
            None
        };

        local_candidates.sort_by_key(candidate_sort_key);
        let best_local = local_candidates.first().copied();
        Ok(match (best_local, row_candidate) {
            (None, None) => None,
            (Some(local), None) => Some(local.axis),
            (None, Some(row)) => Some(row.axis),
            (Some(local), Some(row)) => {
                // u128 avoids overflow for very large Arrow batches.
                if (local.max_child_rows as u128) * 100
                    <= (row.max_child_rows as u128) * 110
                {
                    Some(local.axis)
                } else {
                    Some(row.axis)
                }
            }
        })
    }

    /// Split one exact logical cell along a local hash/range axis.
    fn split_dimension_cell(
        &self,
        parent_cell: &CellCoordinate,
        axis: SplitAxis,
    ) -> Result<Vec<(CellCoordinate, usize)>> {
        let table = &self.config.name;
        let parents = self.catalog.chunks_for_logical_cell(table, parent_cell)?;
        if parents.is_empty() || self.dimension_map.axis_for(parent_cell).is_some() {
            return Ok(vec![]);
        }
        let full_batch = self.read_logical_cell(&parents)?;
        let assignments = self.child_assignments(
            parent_cell,
            AdaptiveSplitAxis::Local(axis),
            &full_batch,
        )?;
        if assignments.is_empty() {
            return Ok(vec![]);
        }

        let new_version = self.catalog.next_transaction_id()?;
        let mut child_entries = Vec::new();
        let mut child_peak_rows: HashMap<CellCoordinate, usize> = HashMap::new();

        for (parent_coord, parent_version) in &parents {
            let path = chunk_path(&self.base_path, table, parent_coord, *parent_version);
            let parent_batch = Self::read_parquet_file(&path)?;
            for (child_cell, child_batch) in
                partition_batch_by_assignments(&parent_batch, &assignments)?
            {
                let child_coord = child_cell.with_col_group(parent_coord.col_group);
                let child_path = chunk_path(
                    &self.base_path,
                    table,
                    &child_coord,
                    new_version,
                );
                write_table_parquet(&child_path, &child_batch, &self.config)?;

                child_peak_rows
                    .entry(child_cell)
                    .and_modify(|peak| *peak = (*peak).max(child_batch.num_rows()))
                    .or_insert(child_batch.num_rows());
                child_entries.push((child_coord, new_version));
            }
        }

        let parent_coords: Vec<_> = parents.iter().map(|(coord, _)| coord.clone()).collect();
        let dimension_snapshot = self.dimension_map
            .snapshot_with(parent_cell.clone(), axis);
        self.catalog.commit_dimension_split(
            table,
            &parent_coords,
            &child_entries,
            &dimension_snapshot,
        )?;
        self.dimension_map.mark_refined(parent_cell.clone(), axis);

        for coord in &parent_coords {
            self.chunk_cache.invalidate(&RowKey::from(coord).cache_key(table));
        }

        Ok(child_peak_rows.into_iter().collect())
    }

    fn child_assignments(
        &self,
        parent: &CellCoordinate,
        axis: AdaptiveSplitAxis,
        batch: &RecordBatch,
    ) -> Result<HashMap<u64, CellCoordinate>> {
        let raw_hashes = self.calculate_raw_hashes(batch)?;
        let range_values = self.calculate_range_values(batch)?;
        let hash_base_buckets: Vec<u64> = self.config.partitioning.hash_dimensions
            .iter()
            .map(|dimension| dimension.num_buckets)
            .collect();
        let range_chunk_sizes: Vec<u64> = self.config.partitioning.range_dimensions
            .iter()
            .map(|dimension| dimension.chunk_size)
            .collect();
        let row_id_idx = batch.schema().index_of("__row_id")?;
        let row_ids = batch.column(row_id_idx).as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| crate::ChunkDbError::Config(
                "__row_id must be UInt64".to_string(),
            ))?;

        let mut assignments = HashMap::with_capacity(batch.num_rows());
        for row_idx in 0..batch.num_rows() {
            let raw_hash_row: Vec<u64> = raw_hashes.iter()
                .map(|dimension| dimension[row_idx])
                .collect();
            let range_row: Vec<i64> = range_values.iter()
                .map(|dimension| dimension[row_idx])
                .collect();
            let child = child_cell_for_row(
                axis,
                parent,
                row_ids.value(row_idx),
                &raw_hash_row,
                &hash_base_buckets,
                &range_row,
                &range_chunk_sizes,
                self.config.partitioning.chunk_rows,
            )?;
            if assignments.insert(row_ids.value(row_idx), child).is_some() {
                return Err(crate::ChunkDbError::Serialization(format!(
                    "duplicate __row_id {} inside logical cell {:?}",
                    row_ids.value(row_idx), parent
                )));
            }
        }
        Ok(assignments)
    }

    /// Split row cell (level, bucket) in half along the row dimension.
    ///
    /// All coordinates sharing the cell (every hash/range/column-group combo)
    /// split together — vertical join groups by RowKey, so the row-axis
    /// partitioning must stay uniform across column groups.
    /// Returns the child cells created with the largest file size of each.
    fn split_row_cell(
        &self,
        level: u16,
        bucket: u64,
    ) -> Result<Vec<(CellCoordinate, usize)>> {
        let table = &self.config.name;
        let base_width = self.config.partitioning.chunk_rows;
        // Pending changes are filed under the row cell, which is about to
        // disappear. The publication before a split leaves none.
        if self.patch_log.has_patches(&patch_key(table, level, bucket)) {
            return Ok(vec![]);
        }
        let parents = self.catalog.chunks_for_cell(table, level, bucket)?;
        if parents.is_empty() {
            return Ok(vec![]);
        }

        let child_level = level + 1;
        let new_version = self.catalog.next_transaction_id()?;
        let mut child_entries: Vec<(ChunkCoordinate, u64)> = vec![];
        let mut child_peak_rows: HashMap<CellCoordinate, usize> = HashMap::new();

        for (parent_coord, parent_version) in &parents {
            let path = chunk_path(&self.base_path, table, parent_coord, *parent_version);
            let base = Self::read_parquet_file(&path)?;
            for (child_bucket, child_batch) in
                partition_by_child_bucket(&base, base_width, child_level)?
            {
                let child_coord = parent_coord.child(child_bucket);
                let child_path = chunk_path(&self.base_path, table, &child_coord, new_version);
                write_table_parquet(&child_path, &child_batch, &self.config)?;

                let cell = child_coord.cell();
                let peak = child_peak_rows.entry(cell).or_insert(0);
                *peak = (*peak).max(child_batch.num_rows());
                child_entries.push((child_coord, new_version));
            }
        }

        // Atomic commit: children in, parents out, level map persisted. The
        // in-memory map is marked refined only after the commit succeeds — a
        // failed commit must leave routing on the (still live) parent.
        let parent_coords: Vec<ChunkCoordinate> =
            parents.iter().map(|(c, _)| c.clone()).collect();
        let dimension_snapshot = self.dimension_map
            .snapshot_for_row_split(level, bucket);
        let transition_snapshot = self.dimension_map
            .transition_snapshot_for_row_split(level, bucket);
        self.catalog.commit_row_split(
            table,
            &parent_coords,
            &child_entries,
            &self.level_map.snapshot_with((level, bucket)),
            &dimension_snapshot,
        )?;
        self.dimension_map.replace(transition_snapshot);
        self.level_map.mark_refined(level, bucket);
        // Once the row-map barrier has completed, no route can refer to the
        // old row tree. Match the clean snapshot persisted in the catalog.
        self.dimension_map.replace(dimension_snapshot);

        // Cached batches for the parent RowKeys are now dead.
        for coord in &parent_coords {
            self.chunk_cache.invalidate(&RowKey::from(coord).cache_key(table));
        }

        Ok(child_peak_rows.into_iter().collect())
    }

    // Use the same derivation for generated keys and explicit-ID validation.
    fn get_or_generate_row_ids(&self, batch: &RecordBatch, explicit: bool) -> Result<Vec<u64>> {
        match &self.config.row_id_strategy {
            RowIdStrategy::Snowflake if explicit => Ok(batch_ids(batch)?.to_vec()),
            RowIdStrategy::Snowflake => {
                let count = batch.num_rows() as u64;
                let start = self.catalog.allocate_row_ids(count)?;
                Ok((start..start + count).collect())
            }
            RowIdStrategy::SingleColumn(name) => {
                let column = batch.column(batch.schema().index_of(name)?);
                let data_type = column.data_type();
                if data_type.is_signed_integer() {
                    let wide = arrow::compute::cast(column, &DataType::Int64)?;
                    let values = wide.as_any().downcast_ref::<Int64Array>().unwrap();
                    Ok(values.values().iter().map(|&v| i64_to_ordered_u64(v)).collect())
                } else if data_type.is_unsigned_integer() {
                    let wide = arrow::compute::cast(column, &DataType::UInt64)?;
                    let values = wide.as_any().downcast_ref::<UInt64Array>().unwrap();
                    Ok(values.values().to_vec())
                } else if let Some(values) = column.as_any().downcast_ref::<StringArray>() {
                    Ok((0..values.len())
                        .map(|i| HashRegistry::raw_hash_string(values.value(i)))
                        .collect())
                } else {
                    Err(ChunkDbError::Config(format!(
                        "unsupported row-id source {name:?} of type {data_type:?}"
                    )))
                }
            }
            RowIdStrategy::CompositeHash(names) => (0..batch.num_rows())
                .map(|index| composite_row_id(batch, names, index))
                .collect(),
        }
    }

    fn calculate_raw_hashes(&self, batch: &RecordBatch) -> Result<Vec<Vec<u64>>> {
        let num_rows = batch.num_rows();
        let mut result = vec![];

        for dim in &self.config.partitioning.hash_dimensions {
            let col_idx = batch.schema().index_of(&dim.column)?;
            let col = batch.column(col_idx);

            if col.null_count() != 0 {
                return Err(crate::ChunkDbError::Config(format!(
                    "hash dimension '{}' contains {} null values",
                    dim.column,
                    col.null_count()
                )));
            }

            let hashes: Vec<u64> = match col.data_type() {
                DataType::Utf8 => {
                    let arr = col.as_any().downcast_ref::<StringArray>().unwrap();
                    (0..num_rows)
                        .map(|row_idx| HashRegistry::raw_hash_string(arr.value(row_idx)))
                        .collect()
                }
                DataType::Int64 => {
                    let arr = col.as_any().downcast_ref::<Int64Array>().unwrap();
                    (0..num_rows)
                        .map(|row_idx| HashRegistry::raw_hash_numeric(arr.value(row_idx)))
                        .collect()
                }
                DataType::UInt64 => {
                    let arr = col.as_any().downcast_ref::<UInt64Array>().unwrap();
                    (0..num_rows)
                        .map(|row_idx| HashRegistry::raw_hash_numeric(arr.value(row_idx) as i64))
                        .collect()
                }
                DataType::Int32 => hash_integer_array::<Int32Type, _>(col, num_rows, |v| v as i64),
                DataType::UInt32 => hash_integer_array::<UInt32Type, _>(col, num_rows, |v| v as i64),
                DataType::Int16 => hash_integer_array::<Int16Type, _>(col, num_rows, |v| v as i64),
                DataType::UInt16 => hash_integer_array::<UInt16Type, _>(col, num_rows, |v| v as i64),
                DataType::Int8 => hash_integer_array::<Int8Type, _>(col, num_rows, |v| v as i64),
                DataType::UInt8 => hash_integer_array::<UInt8Type, _>(col, num_rows, |v| v as i64),
                DataType::Boolean => {
                    let arr = col.as_any().downcast_ref::<BooleanArray>().unwrap();
                    (0..num_rows)
                        .map(|row_idx| HashRegistry::raw_hash_bool(arr.value(row_idx)))
                        .collect()
                }
                other => {
                    return Err(crate::ChunkDbError::Config(format!(
                        "unsupported hash dimension type {:?} for '{}'",
                        other, dim.column
                    )));
                }
            };

            result.push(hashes);
        }

        Ok(result)
    }

    fn calculate_range_values(&self, batch: &RecordBatch) -> Result<Vec<Vec<i64>>> {
        let num_rows = batch.num_rows();
        let mut result = vec![];

        for dim in &self.config.partitioning.range_dimensions {
            let col_idx = batch.schema().index_of(&dim.column)?;
            let col = batch.column(col_idx);

            if col.null_count() != 0 {
                return Err(crate::ChunkDbError::Config(format!(
                    "range dimension '{}' contains {} null values",
                    dim.column,
                    col.null_count()
                )));
            }

            let values: Vec<i64> = match col.data_type() {
                DataType::Int64 => {
                    let arr = col.as_any().downcast_ref::<Int64Array>().unwrap();
                    arr.values().to_vec()
                }
                DataType::Timestamp(_, _) => {
                    let arr = col.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
                    (0..num_rows)
                        .map(|i| arr.value(i) / 1_000_000)
                        .collect()
                }
                other => {
                    return Err(crate::ChunkDbError::Config(format!(
                        "unsupported range dimension type {:?} for '{}'",
                        other, dim.column
                    )));
                }
            };

            result.push(values);
        }

        Ok(result)
    }

    /// Read an existing parquet chunk file for merge-on-write
    fn read_parquet_file(path: &PathBuf) -> Result<RecordBatch> {
        let file = std::fs::File::open(path)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        let schema = builder.schema().clone();
        let reader = builder.build()?;
        let batches: Vec<RecordBatch> = reader
            .collect::<std::result::Result<Vec<_>, _>>()?;
        if batches.is_empty() {
            return Ok(RecordBatch::new_empty(schema));
        }
        Ok(arrow::compute::concat_batches(&batches[0].schema(), &batches)?)
    }

    /// Deduplicate rows by __row_id, keeping only the last occurrence of each row_id
    /// This implements upsert semantics for merge-on-write
    fn deduplicate_by_row_id(batch: RecordBatch) -> Result<RecordBatch> {
        use std::collections::HashMap;
        use arrow::array::BooleanArray;

        let num_rows = batch.num_rows();
        if num_rows == 0 {
            return Ok(batch);
        }

        // Extract __row_id column (always first column)
        let row_id_col = batch.column(0);
        let row_ids = row_id_col.as_any().downcast_ref::<UInt64Array>()
            .ok_or_else(|| crate::ChunkDbError::Config(
                "__row_id must be UInt64".to_string()
            ))?;

        // Track last occurrence index for each row_id
        let mut last_occurrence: HashMap<u64, usize> = HashMap::new();
        for (idx, &row_id) in row_ids.values().iter().enumerate() {
            last_occurrence.insert(row_id, idx);
        }

        // Build filter mask: keep row if it's the last occurrence of its row_id
        let keep_mask: Vec<bool> = (0..num_rows)
            .map(|idx| {
                let row_id = row_ids.value(idx);
                last_occurrence.get(&row_id) == Some(&idx)
            })
            .collect();

        let filter = BooleanArray::from(keep_mask);

        // Filter all columns
        let filtered_columns: Result<Vec<ArrayRef>> = batch.columns()
            .iter()
            .map(|col| Ok(arrow::compute::filter(col.as_ref(), &filter)?))
            .collect();

        Ok(RecordBatch::try_new(batch.schema(), filtered_columns?)?)
    }

}

/// Add new rows to those of a file. One with an ID that the file holds
/// replaces it if `replace` is set, and is an error otherwise.
fn append_rows(stored: RecordBatch, new: RecordBatch, replace: bool) -> Result<RecordBatch> {
    if stored.num_rows() == 0 {
        return Ok(new);
    }
    let ids: HashSet<u64> = batch_ids(&new)?.iter().copied().collect();
    // Comparing is much cheaper than hashing every stored ID.
    let (Some(&low), Some(&high)) = (ids.iter().min(), ids.iter().max()) else {
        return Ok(stored);
    };
    let kept: BooleanArray = batch_ids(&stored)?
        .iter()
        .map(|id| Some(!((low..=high).contains(id) && ids.contains(id))))
        .collect();
    let stored = if kept.false_count() == 0 {
        stored
    } else if replace {
        filter_batch(&stored, &kept)?
    } else {
        return Err(ChunkDbError::Serialization(
            "generated or buffered row ID already present on disk".into(),
        ));
    };
    Ok(arrow::compute::concat_batches(&stored.schema(), &[stored, new])?)
}

fn id_reader(
    file: std::fs::File,
    check: Option<(&str, &ChunkCache)>,
) -> Result<ParquetRecordBatchReader> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let id = builder.schema().index_of("__row_id")?;
    let source = check
        .filter(|(_, cache)| cache.can_hold_ids(builder.metadata().file_metadata().num_rows()))
        .and_then(|(name, _)| builder.schema().index_of(name).ok())
        .filter(|&i| i != id && builder.schema().field(i).data_type().is_integer());
    let columns = std::iter::once(id).chain(source);
    let mask = ProjectionMask::roots(builder.parquet_schema(), columns);
    Ok(builder.with_projection(mask).build()?)
}

fn next_after_id(id: u64) -> Result<u64> {
    id.checked_add(1).ok_or_else(|| {
        ChunkDbError::Config("explicit Snowflake ID u64::MAX has no representable successor".into())
    })
}

fn validate_unique_ids(ids: &[u64]) -> Result<()> {
    let mut seen = HashSet::with_capacity(ids.len());
    for &id in ids {
        if !seen.insert(id) {
            return Err(ChunkDbError::Config(format!("duplicate __row_id {id} in one batch")));
        }
    }
    Ok(())
}

fn missing_row(id: u64) -> ChunkDbError {
    ChunkDbError::Config(format!("no live row with __row_id {id}"))
}

#[allow(clippy::too_many_arguments)]
fn evaluate_candidate(
    axis: AdaptiveSplitAxis,
    parent: &CellCoordinate,
    row_ids: &UInt64Array,
    raw_hashes: &[Vec<u64>],
    hash_base_buckets: &[u64],
    range_values: &[Vec<i64>],
    range_chunk_sizes: &[u64],
    row_base_width: u64,
) -> Result<Option<SplitCandidate>> {
    // Look through empty intermediate halves. A coarse cell can contain data
    // only in its far edge (notably signed row IDs around 2^63), so rejecting
    // a one-sided *next* level would incorrectly make it permanently
    // oversized. We still materialize one binary level per atomic commit.
    for depth in 1..=64u16 {
        let target_level = match axis {
            AdaptiveSplitAxis::Row => {
                let Some(level) = parent.row_level.checked_add(depth) else {
                    return Ok(None);
                };
                if depth == 1 {
                    if !cell_is_splittable(
                        parent.row_bucket,
                        row_base_width,
                        parent.row_level,
                    ) {
                        return Ok(None);
                    }
                } else {
                    let prior_level = level - 1;
                    let prior_bucket = bucket_at_level(
                        row_ids.value(0),
                        row_base_width,
                        prior_level,
                    );
                    if !cell_is_splittable(prior_bucket, row_base_width, prior_level) {
                        return Ok(None);
                    }
                }
                level
            }
            AdaptiveSplitAxis::Local(SplitAxis::Hash(index)) => {
                let Some(level) = parent.hash_levels[index].checked_add(depth) else {
                    return Ok(None);
                };
                // Probe representability before walking the batch.
                if crate::catalog::hash_bucket_at_level(
                    0,
                    hash_base_buckets[index],
                    level,
                ).is_err() {
                    return Ok(None);
                }
                level
            }
            AdaptiveSplitAxis::Local(SplitAxis::Range(index)) => {
                let Some(level) = parent.range_levels[index].checked_add(depth) else {
                    return Ok(None);
                };
                if !range_level_is_splittable(range_chunk_sizes[index], level - 1) {
                    return Ok(None);
                }
                level
            }
        };

        let mut counts: HashMap<u64, usize> = HashMap::new();
        for row_idx in 0..row_ids.len() {
            let bucket = match axis {
                AdaptiveSplitAxis::Row => bucket_at_level(
                    row_ids.value(row_idx),
                    row_base_width,
                    target_level,
                ),
                AdaptiveSplitAxis::Local(SplitAxis::Hash(index)) => {
                    crate::catalog::hash_bucket_at_level(
                        raw_hashes[index][row_idx],
                        hash_base_buckets[index],
                        target_level,
                    )?
                }
                AdaptiveSplitAxis::Local(SplitAxis::Range(index)) => {
                    crate::partitioning::range_bucket_at_level(
                        range_values[index][row_idx],
                        range_chunk_sizes[index],
                        target_level,
                    )?
                }
            };
            *counts.entry(bucket).or_insert(0) += 1;
        }

        if counts.len() == 1 {
            continue;
        }
        if counts.len() > 2 {
            return Err(crate::ChunkDbError::Serialization(format!(
                "adaptive split {:?} of {:?} produced {} descendants at one binary level",
                axis,
                parent,
                counts.len()
            )));
        }
        let min_child_rows = *counts.values().min().unwrap();
        let max_child_rows = *counts.values().max().unwrap();
        return Ok(Some(SplitCandidate {
            axis,
            levels_until_partition: depth,
            max_child_rows,
            imbalance: max_child_rows - min_child_rows,
        }));
    }

    Ok(None)
}

fn candidate_sort_key(candidate: &SplitCandidate) -> (usize, u16, usize, u8, usize) {
    let (kind, index) = match candidate.axis {
        AdaptiveSplitAxis::Local(SplitAxis::Range(index)) => (0, index),
        AdaptiveSplitAxis::Local(SplitAxis::Hash(index)) => (1, index),
        AdaptiveSplitAxis::Row => (2, 0),
    };
    (
        candidate.max_child_rows,
        candidate.levels_until_partition,
        candidate.imbalance,
        kind,
        index,
    )
}

#[allow(clippy::too_many_arguments)]
fn child_cell_for_row(
    axis: AdaptiveSplitAxis,
    parent: &CellCoordinate,
    row_id: u64,
    raw_hashes: &[u64],
    hash_base_buckets: &[u64],
    range_values: &[i64],
    range_chunk_sizes: &[u64],
    row_base_width: u64,
) -> Result<CellCoordinate> {
    match axis {
        AdaptiveSplitAxis::Row => {
            let child_bucket = bucket_at_level(
                row_id,
                row_base_width,
                parent.row_level + 1,
            );
            Ok(parent.row_child(child_bucket))
        }
        AdaptiveSplitAxis::Local(axis) => refine_cell(
            parent,
            axis,
            raw_hashes,
            hash_base_buckets,
            range_values,
            range_chunk_sizes,
        ),
    }
}

fn partition_batch_by_assignments(
    batch: &RecordBatch,
    assignments: &HashMap<u64, CellCoordinate>,
) -> Result<Vec<(CellCoordinate, RecordBatch)>> {
    if batch.num_rows() == 0 {
        return Ok(vec![]);
    }
    let row_id_idx = batch.schema().index_of("__row_id")?;
    let row_ids = batch.column(row_id_idx).as_any()
        .downcast_ref::<UInt64Array>()
        .ok_or_else(|| crate::ChunkDbError::Config(
            "__row_id must be UInt64".to_string(),
        ))?;

    let mut groups: HashMap<CellCoordinate, Vec<u32>> = HashMap::new();
    for (row_idx, &row_id) in row_ids.values().iter().enumerate() {
        let child = assignments.get(&row_id).ok_or_else(|| {
            crate::ChunkDbError::Serialization(format!(
                "column groups disagree: __row_id {} has no adaptive child assignment",
                row_id
            ))
        })?;
        groups.entry(child.clone()).or_default().push(row_idx as u32);
    }

    let mut groups: Vec<_> = groups.into_iter().collect();
    groups.sort_by(|(left, _), (right, _)| left.cmp(right));
    groups.into_iter()
        .map(|(cell, indices)| {
            let indices = UInt32Array::from(indices);
            let columns = batch.columns().iter()
                .map(|column| {
                    arrow::compute::take(column.as_ref(), &indices, None)
                        .map_err(crate::ChunkDbError::Arrow)
                })
                .collect::<Result<Vec<_>>>()?;
            Ok((cell, RecordBatch::try_new(batch.schema(), columns)?))
        })
        .collect()
}

fn take_batch_rows(batch: &RecordBatch, indices: &[usize]) -> Result<RecordBatch> {
    let indices = UInt32Array::from_iter_values(indices.iter().map(|&index| index as u32));
    let columns = batch.columns().iter()
        .map(|column| {
            arrow::compute::take(column.as_ref(), &indices, None)
                .map_err(crate::ChunkDbError::Arrow)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

fn composite_row_id(
    batch: &RecordBatch,
    column_names: &[String],
    row_idx: usize,
) -> Result<u64> {
    let mut hash_input = Vec::new();
    for column_name in column_names {
        let column_idx = batch.schema().index_of(column_name)?;
        let column = batch.column(column_idx);
        if column.is_null(row_idx) {
            return Err(crate::ChunkDbError::Config(format!(
                "CompositeHash source column '{}' contains null", column_name
            )));
        }
        match column.data_type() {
            DataType::Utf8 => {
                let array = column.as_any().downcast_ref::<StringArray>().unwrap();
                let bytes = array.value(row_idx).as_bytes();
                hash_input.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                hash_input.extend_from_slice(bytes);
            }
            DataType::Int64 => {
                let array = column.as_any().downcast_ref::<Int64Array>().unwrap();
                hash_input.extend_from_slice(&8u32.to_le_bytes());
                hash_input.extend_from_slice(&array.value(row_idx).to_le_bytes());
            }
            DataType::UInt64 => {
                let array = column.as_any().downcast_ref::<UInt64Array>().unwrap();
                hash_input.extend_from_slice(&8u32.to_le_bytes());
                hash_input.extend_from_slice(&array.value(row_idx).to_le_bytes());
            }
            DataType::Int32 => {
                let array = column.as_any()
                    .downcast_ref::<arrow::array::Int32Array>()
                    .unwrap();
                hash_input.extend_from_slice(&4u32.to_le_bytes());
                hash_input.extend_from_slice(&array.value(row_idx).to_le_bytes());
            }
            DataType::UInt32 => {
                let array = column.as_any().downcast_ref::<UInt32Array>().unwrap();
                hash_input.extend_from_slice(&4u32.to_le_bytes());
                hash_input.extend_from_slice(&array.value(row_idx).to_le_bytes());
            }
            other => {
                return Err(crate::ChunkDbError::Config(format!(
                    "unsupported CompositeHash type {:?} for '{}'",
                    other, column_name
                )));
            }
        }
    }
    Ok(xxhash_rust::xxh3::xxh3_64(&hash_input))
}

fn hash_integer_array<T, F>(
    column: &ArrayRef,
    num_rows: usize,
    to_i64: F,
) -> Vec<u64>
where
    T: ArrowPrimitiveType,
    F: Fn(T::Native) -> i64,
{
    let array = column.as_any()
        .downcast_ref::<arrow::array::PrimitiveArray<T>>()
        .expect("data type and primitive array type must agree");
    (0..num_rows)
        .map(|row_idx| HashRegistry::raw_hash_numeric(to_i64(array.value(row_idx))))
        .collect()
}

/// Partition a batch (must contain a UInt64 `__row_id` column) into its child
/// row cells at `child_level`. Returns only non-empty children — one or two.
fn partition_by_child_bucket(
    batch: &RecordBatch,
    base_width: u64,
    child_level: u16,
) -> Result<Vec<(u64, RecordBatch)>> {
    use arrow::array::BooleanArray;

    if batch.num_rows() == 0 {
        return Ok(vec![]);
    }

    let row_id_idx = batch.schema().index_of("__row_id")?;
    let row_ids = batch.column(row_id_idx).as_any()
        .downcast_ref::<UInt64Array>()
        .ok_or_else(|| crate::ChunkDbError::Config("__row_id must be UInt64".to_string()))?;

    let buckets: Vec<u64> = row_ids.values().iter()
        .map(|&id| bucket_at_level(id, base_width, child_level))
        .collect();

    // A parent cell has exactly two children (2b and 2b+1), so min/max are
    // the only possible values; anything in between would mean the batch was
    // routed inconsistently.
    let min_bucket = *buckets.iter().min().unwrap();
    let max_bucket = *buckets.iter().max().unwrap();
    debug_assert!(buckets.iter().all(|&b| b == min_bucket || b == max_bucket));

    if min_bucket == max_bucket {
        return Ok(vec![(min_bucket, batch.clone())]);
    }

    let left_mask = BooleanArray::from(
        buckets.iter().map(|&b| b == min_bucket).collect::<Vec<bool>>()
    );
    let right_mask = arrow::compute::not(&left_mask)?;
    Ok(vec![
        (min_bucket, filter_batch(batch, &left_mask)?),
        (max_bucket, filter_batch(batch, &right_mask)?),
    ])
}

impl BatchInserter {
    fn update_range_stats(&self, batch: &RecordBatch) -> Result<()> {
        use crate::catalog::RangeDimensionStats;

        if batch.num_rows() == 0 {
            return Ok(());
        }
        for dim in &self.config.partitioning.range_dimensions {
            let col_idx = batch.schema().index_of(&dim.column)?;
            let col = batch.column(col_idx);

            let (batch_min, batch_max) = self.compute_column_min_max(col)?;

            // Get or create stats
            let mut stats = self.catalog
                .get_range_stats(&self.config.name, &dim.column)?
                .unwrap_or_else(|| RangeDimensionStats::new(&dim.column));

            // Update with batch values
            stats.update(batch_min, batch_max, batch.num_rows() as u64);

            // Persist
            self.catalog.update_range_stats(&self.config.name, &dim.column, &stats)?;
        }

        Ok(())
    }

    fn compute_column_min_max(&self, col: &ArrayRef) -> Result<(i64, i64)> {
        use arrow::datatypes::DataType;

        match col.data_type() {
            DataType::Int64 => {
                let arr = col.as_any().downcast_ref::<Int64Array>().unwrap();
                let min = arrow::compute::min(arr).unwrap_or(i64::MAX);
                let max = arrow::compute::max(arr).unwrap_or(i64::MIN);
                Ok((min, max))
            }
            DataType::Timestamp(_, _) => {
                let arr = col.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
                // Convert to seconds for consistency
                let min = arr.iter().flatten().min().map(|v| v / 1_000_000).unwrap_or(i64::MAX);
                let max = arr.iter().flatten().max().map(|v| v / 1_000_000).unwrap_or(i64::MIN);
                Ok((min, max))
            }
            _ => {
                // Unsupported type for range stats
                Ok((i64::MAX, i64::MIN))
            }
        }
    }
}
