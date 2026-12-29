use arrow::array::RecordBatch;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::catalog::{HashRegistry, VersionCatalog};
use crate::concurrency::CompactionLock;
use crate::config::table_config::{RowIdStrategy, TableConfig};
use crate::partitioning::{ColumnGroupMapper, DimensionMap, LevelMap, SplitAxis};
use crate::query::{DirectExecutor, QueryBuilder};
use crate::storage::manifest::MANIFEST_FILE;
use crate::storage::{
    create_dirs, read_format, sync_dir, write_format, ChunkCache, ChunkInfo, Manifest,
};
use crate::write::auto_compaction::{self, CompactionWorker};
use crate::write::{AutoCompactionConfig, CompactionHandle};
use crate::write::{BatchInserter, PatchLog, StreamConfig, StreamInserter};
use crate::{ChunkDbError, Result};

/// Limits of the decoded rows kept in memory for all tables together.
const CACHE_ENTRIES: usize = 1024;
const CACHE_BYTES: usize = 64 << 20;

/// Per-table state (read-only after creation)
struct TableState {
    config: Arc<TableConfig>,
    chunks_id: DirectoryId,
    hash_registries: Arc<Vec<HashRegistry>>,
    column_mapper: Arc<ColumnGroupMapper>,
    /// Adaptive row grid refinement map (empty = pure level-0 fixed grid)
    level_map: Arc<LevelMap>,
    /// Local hash/range refinement tree layered inside each row leaf.
    dimension_map: Arc<DimensionMap>,
    /// Serializes table writes and garbage collection. Queries never take it:
    /// see `VersionCatalog::capture`.
    write_lock: Arc<Mutex<()>>,
    /// The list of current files for programs outside this library.
    manifest: Arc<Manifest>,
}

// On case- or normalization-insensitive volumes distinct catalog names can
// resolve to the same directory. Compare the filesystem's identity.
#[cfg(unix)]
type DirectoryId = (u64, u64);
#[cfg(not(unix))]
type DirectoryId = PathBuf;

fn chunks_id(base: &Path, table: &str) -> Result<DirectoryId> {
    let root = base.join(table);
    let chunks = root.join("chunks");
    let table_meta = std::fs::symlink_metadata(&root)?;
    let meta = std::fs::symlink_metadata(&chunks)?;
    if !table_meta.is_dir() || !meta.is_dir() {
        return Err(ChunkDbError::Config(format!(
            "expected real table and chunk directories for {table:?}"
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok((meta.dev(), meta.ino()))
    }
    #[cfg(not(unix))]
    Ok(chunks.canonicalize()?)
}

/// Main database handle
pub struct ChunkDb {
    base_path: PathBuf,
    version_catalog: Arc<VersionCatalog>,
    tables: HashMap<String, TableState>,
    patch_log: Arc<PatchLog>,
    chunk_cache: Arc<ChunkCache>,
    /// Per-cell mutual exclusion between compaction and cell splits
    compaction_lock: Arc<CompactionLock>,
    /// Background compactions, stopped when the database is dropped.
    compactions: Mutex<Vec<CompactionWorker>>,
}

/// Build the per-table runtime state (hash registries, column mapper, level
/// map) from a persisted config — shared by `open` and `create_table`.
fn build_table_state(version_catalog: &VersionCatalog, config: TableConfig) -> Result<TableState> {
    config.validate()?;
    let chunks_id = chunks_id(Path::new(&config.storage.base_path), &config.name)?;

    let hash_registries: Vec<HashRegistry> = config
        .partitioning
        .hash_dimensions
        .iter()
        .map(|dim| HashRegistry::new(dim.num_buckets))
        .collect();

    let column_mapper = ColumnGroupMapper::new(&config);

    let level_map = Arc::new(LevelMap::from_snapshot(
        config.partitioning.chunk_rows,
        version_catalog.load_level_map(&config.name)?,
    )?);

    let hash_base_buckets: Vec<u64> = config
        .partitioning
        .hash_dimensions
        .iter()
        .map(|dimension| dimension.num_buckets)
        .collect();
    let range_chunk_sizes: Vec<u64> = config
        .partitioning
        .range_dimensions
        .iter()
        .map(|dimension| dimension.chunk_size)
        .collect();
    let dimension_map = Arc::new(DimensionMap::from_snapshot(
        &hash_base_buckets,
        &range_chunk_sizes,
        version_catalog.load_dimension_map(&config.name)?,
    )?);

    Ok(TableState {
        manifest: Arc::new(Manifest::new(&config, &column_mapper)),
        config: Arc::new(config),
        chunks_id,
        hash_registries: Arc::new(hash_registries),
        column_mapper: Arc::new(column_mapper),
        level_map,
        dimension_map,
        write_lock: Arc::new(Mutex::new(())),
    })
}

impl ChunkDb {
    /// Open or create a ChunkDB instance. Fails, without changing anything, on
    /// a database written in a more recent format. A copy without its catalog
    /// or its log is refused too, but a missing Parquet file is only found by
    /// the queries that need it.
    pub fn open(base_path: &str) -> Result<Self> {
        let base_path = PathBuf::from(base_path);
        create_dirs(&base_path)?;
        let base_path = base_path.canonicalize()?;
        let format = read_format(&base_path)?;

        let catalog_path = base_path.join("catalog").join("versions");
        if format.is_some() && !catalog_path.try_exists()? {
            return Err(ChunkDbError::Serialization(format!(
                "missing catalog for an existing database at {}. Restore the complete database \
                 backup",
                catalog_path.display()
            )));
        }
        create_dirs(&catalog_path)?;
        let version_catalog = Arc::new(VersionCatalog::open(&catalog_path)?);

        // Load existing tables from catalog
        let mut tables = HashMap::new();
        let table_names = version_catalog.list_tables()?;

        for table_name in table_names {
            if let Some(mut config) = version_catalog.load_table_config(&table_name)? {
                if config.name != table_name {
                    return Err(ChunkDbError::Serialization(format!(
                        "catalog name {table_name:?} differs from stored table name {:?}", config.name
                    )));
                }
                config.storage.base_path = base_path.to_string_lossy().into_owned();
                let table_state = build_table_state(&version_catalog, config)?;
                tables.insert(table_name, table_state);
            }
        }
        let mut owners = HashMap::new();
        for (name, state) in &tables {
            if let Some(other) = owners.insert(&state.chunks_id, name) {
                return Err(ChunkDbError::Config(format!(
                    "tables {other:?} and {name:?} share the same chunk directory"
                )));
            }
        }

        // Durable patch log: updates/deletes are WAL-backed and survive a
        // crash (replayed here); compaction/splits materialize and clear them.
        let patch_log = Arc::new(PatchLog::recover(
            &base_path.join("wal").join("patches.wal"),
            Some(&version_catalog),
        )?);
        if let Some(newest) = patch_log.newest_tx() {
            version_catalog.observe_transactions(newest)?;
        }
        let chunk_cache = Arc::new(ChunkCache::new(CACHE_ENTRIES, CACHE_BYTES));

        let db = Self {
            base_path,
            version_catalog,
            tables,
            patch_log,
            chunk_cache,
            compaction_lock: Arc::new(CompactionLock::new()),
            compactions: Mutex::default(),
        };
        db.recover_row_ids()?;
        db.patch_log.checkpoint()?;
        // A crash may have come between a publication and its manifest.
        for state in db.tables.values() {
            db.refresh_manifest(state)?;
        }
        // From here on, a missing part means an incomplete copy.
        if format.is_none() {
            sync_dir(&catalog_path)?;
            write_format(&db.base_path)?;
        }
        Ok(db)
    }

    fn recover_row_ids(&self) -> Result<()> {
        // A legacy database needs one pass over the ID columns. On subsequent
        // opens only the live buffered inserts can be ahead of the catalog.
        let scan = self.version_catalog.needs_row_id_scan()?;
        let mut floor = 0;
        for state in self.tables.values() {
            if matches!(state.config.row_id_strategy, RowIdStrategy::Snowflake) {
                floor = floor.max(self.build_inserter(state).recovered_id_floor(scan)?);
            }
        }
        if scan {
            self.version_catalog.finish_row_id_scan(floor)?;
        } else {
            self.version_catalog.observe_buffered_row_ids(floor);
        }
        Ok(())
    }

    /// Create a table from configuration
    pub fn create_table(&mut self, mut config: TableConfig) -> Result<()> {
        config.storage.base_path = self.base_path.to_string_lossy().into_owned();
        config.validate()?;
        let table_name = config.name.clone();
        if let Some(current) = self.tables.get(&table_name) {
            if *current.config == config {
                return Ok(());
            }
            return Err(ChunkDbError::Config(format!(
                "table '{table_name}' already exists with a different configuration"
            )));
        }
        self.claim_directory(&table_name)?;
        let table_state = build_table_state(&self.version_catalog, config.clone())?;
        self.refresh_manifest(&table_state)?;
        self.version_catalog.save_table_config(&config)?;
        self.tables.insert(table_name, table_state);
        Ok(())
    }

    /// Give a new table its own directory. Taking one that holds anything
    /// would let this table's GC remove files owned by another catalog entry.
    /// The only exception is what an interrupted `create_table` leaves behind.
    fn claim_directory(&self, table: &str) -> Result<()> {
        let root = self.base_path.join(table);
        let chunks = root.join("chunks");
        if root.symlink_metadata().is_ok() {
            let leftovers = ["chunks", MANIFEST_FILE, "manifest.json.tmp"];
            let mut unused = true;
            for entry in std::fs::read_dir(&root)? {
                let name = entry?.file_name();
                unused &= leftovers.iter().any(|leftover| name == *leftover);
            }
            if unused && chunks.symlink_metadata().is_ok() {
                let id = chunks_id(&self.base_path, table)?;
                unused = std::fs::read_dir(&chunks)?.next().is_none()
                    && self.tables.values().all(|state| state.chunks_id != id);
            }
            if !unused {
                return Err(ChunkDbError::Config(format!(
                    "table directory already in use for {table:?}"
                )));
            }
        }
        create_dirs(&chunks)
    }

    /// Create a table from YAML config file
    pub fn create_table_from_yaml(&mut self, path: &str) -> Result<()> {
        let config = TableConfig::from_yaml(path)?;
        self.create_table(config)
    }

    /// Get inserter for a table
    pub fn inserter(&self, table_name: &str) -> Result<BatchInserter> {
        let table_state = self.tables.get(table_name).ok_or_else(|| {
            crate::ChunkDbError::Config(format!("Table '{}' not found", table_name))
        })?;

        Ok(self.build_inserter(table_state))
    }

    fn build_inserter(&self, table_state: &TableState) -> BatchInserter {
        BatchInserter::new(
            table_state.config.clone(),
            self.version_catalog.clone(),
            table_state.level_map.clone(),
            table_state.dimension_map.clone(),
            self.patch_log.clone(),
            self.chunk_cache.clone(),
            self.compaction_lock.clone(),
            table_state.write_lock.clone(),
            table_state.manifest.clone(),
        )
    }

    /// List the current files on disk. Fails before the caller relies on it.
    fn refresh_manifest(&self, state: &TableState) -> Result<Arc<[ChunkInfo]>> {
        let (chunks, ()) = self.version_catalog.capture(&state.config.name, || ())?;
        state.manifest.update(&chunks)?;
        Ok(chunks)
    }

    /// Insert a batch into a table
    pub fn insert(&self, table_name: &str, batch: &RecordBatch) -> Result<u64> {
        let inserter = self.inserter(table_name)?;
        inserter.insert(batch)
    }

    /// Buffered insert (hot buffer): the batch is fsynced to the WAL and
    /// immediately visible to queries, but not yet materialized to Parquet.
    /// Buffered IDs must be new. Materialize with `flush_hot_buffer`,
    /// `compact`, or a `stream_inserter` threshold.
    pub fn insert_buffered(&self, table_name: &str, batch: &RecordBatch) -> Result<u64> {
        let inserter = self.inserter(table_name)?;
        inserter.buffer_insert(batch)
    }

    /// Materialize the table's hot buffer into chunk files through the normal
    /// insert path (merge-on-write, adaptive-grid splits included). Returns
    /// the version written, or None if the buffer was empty.
    pub fn flush_hot_buffer(&self, table_name: &str) -> Result<Option<u64>> {
        let inserter = self.inserter(table_name)?;
        inserter.flush_hot()
    }

    /// Capture the current state of a table for one or more reads. It does not
    /// wait for writers, and it sees every write that has already returned.
    pub fn create_executor(&self, table_name: &str) -> Result<DirectExecutor> {
        let table_state = self.tables.get(table_name).ok_or_else(|| {
            crate::ChunkDbError::Config(format!("Table '{}' not found", table_name))
        })?;

        DirectExecutor::new(
            table_state.config.clone(),
            self.version_catalog.clone(),
            &self.patch_log,
            table_state.hash_registries.clone(),
            table_state.column_mapper.clone(),
            self.base_path.clone(),
            self.chunk_cache.clone(),
        )
    }

    /// Start a query with column selection
    pub fn select(&self, columns: &[&str]) -> QueryBuilder<'_> {
        QueryBuilder::new(self).select(columns)
    }

    /// Start a query selecting all columns from a table
    pub fn select_all(&self, table_name: &str) -> QueryBuilder<'_> {
        QueryBuilder::new(self).select_all().from(table_name)
    }

    /// Delete rows by their __row_id values
    pub fn delete_rows(&self, table_name: &str, row_ids: &[u64]) -> Result<u64> {
        self.inserter(table_name)?.delete_rows(row_ids)
    }

    /// The batch must contain __row_id (UInt64) and all columns of the table.
    pub fn update_rows(&self, table_name: &str, batch: &RecordBatch) -> Result<u64> {
        self.inserter(table_name)?.update_rows(batch)
    }

    /// Materialize buffered rows and compact all dirty chunks of a table.
    pub fn compact(&self, table_name: &str) -> Result<crate::write::CompactionResult> {
        self.inserter(table_name)?.compact()
    }

    /// Coalesce underfilled local hash/range siblings without running patch
    /// compaction first. Cells with pending patches are skipped safely.
    pub fn rebalance(&self, table_name: &str) -> Result<crate::write::RebalanceResult> {
        let table_state = self
            .tables
            .get(table_name)
            .ok_or_else(|| ChunkDbError::Config(format!("Table '{}' not found", table_name)))?;
        self.build_inserter(table_state).rebalance_underfilled()
    }

    /// Get a reference to the patch log (for advanced usage). Cloned handles
    /// keep the WAL exclusively locked, even after the database is dropped.
    pub fn patch_log(&self) -> &Arc<PatchLog> {
        &self.patch_log
    }

    /// Filenames of the chunks currently referenced by the catalog (latest
    /// version per live coordinate). Files on disk not in this list are
    /// orphans: superseded versions or pre-split parents.
    pub fn live_chunk_files(&self, table_name: &str) -> Result<Vec<String>> {
        let chunks = self.version_catalog.all_chunks(table_name)?;
        Ok(chunks
            .iter()
            .map(|(coord, version)| crate::storage::format_chunk_filename(coord, *version))
            .collect())
    }

    /// Inspect the currently persisted adaptive-grid shape without scanning
    /// Parquet data.
    pub fn adaptive_grid_stats(&self, table_name: &str) -> Result<AdaptiveGridStats> {
        let table_state = self
            .tables
            .get(table_name)
            .ok_or_else(|| ChunkDbError::Config(format!("Table '{}' not found", table_name)))?;
        let chunks = self.version_catalog.all_chunks(table_name)?;
        let logical_cells: std::collections::HashSet<_> =
            chunks.iter().map(|(coord, _)| coord.cell()).collect();
        let dimension_snapshot = table_state.dimension_map.snapshot();

        let mut stats = AdaptiveGridStats {
            row_internal_cells: table_state.level_map.snapshot().len(),
            local_internal_cells: dimension_snapshot.len(),
            logical_leaf_cells: logical_cells.len(),
            physical_chunks: chunks.len(),
            ..AdaptiveGridStats::default()
        };
        for (cell, axis) in dimension_snapshot {
            match axis {
                SplitAxis::Hash(_) => stats.hash_splits += 1,
                SplitAxis::Range(_) => stats.range_splits += 1,
            }
            stats.max_hash_level = stats
                .max_hash_level
                .max(cell.hash_levels.iter().copied().max().unwrap_or(0));
            stats.max_range_level = stats
                .max_range_level
                .max(cell.range_levels.iter().copied().max().unwrap_or(0));
        }
        stats.max_row_level = chunks
            .iter()
            .map(|(coord, _)| coord.level)
            .max()
            .unwrap_or(0);
        for cell in logical_cells {
            stats.max_hash_level = stats
                .max_hash_level
                .max(cell.hash_levels.iter().copied().max().unwrap_or(0));
            stats.max_range_level = stats
                .max_range_level
                .max(cell.range_levels.iter().copied().max().unwrap_or(0));
        }
        Ok(stats)
    }

    /// Reclaim unreferenced versions. Active executors pin their original
    /// files independently of the minimum retention age.
    ///
    /// `min_age` protects other programs that read the files through
    /// `manifest.json`. It counts from the moment when a file leaves the
    /// manifest, so it must exceed the duration of their longest read.
    pub fn collect_garbage(
        &self,
        table_name: &str,
        min_age: std::time::Duration,
    ) -> Result<GcResult> {
        use std::collections::HashSet;

        let state = self
            .tables
            .get(table_name)
            .ok_or_else(|| ChunkDbError::Config(format!("Table '{table_name}' not found")))?;
        let _guard = state.write_lock.lock().unwrap();
        let chunks_dir = self.base_path.join(table_name).join("chunks");
        if chunks_id(&self.base_path, table_name)? != state.chunks_id {
            return Err(ChunkDbError::Config(format!(
                "chunk directory changed for table {table_name:?}, refusing garbage collection"
            )));
        }

        // No durable manifest may list a file that is about to disappear.
        let current = self.refresh_manifest(state)?;
        state.manifest.sync()?;
        let entries: Vec<_> =
            std::fs::read_dir(&chunks_dir)?.collect::<std::io::Result<Vec<_>>>()?;
        let mut live = HashSet::new();
        for list in [current].into_iter().chain(self.version_catalog.pinned_chunks(table_name)) {
            live.extend(
                list.iter().map(|chunk| {
                    crate::storage::format_chunk_filename(&chunk.coord, chunk.version)
                }),
            );
        }

        let now = std::time::SystemTime::now();
        let mut result = GcResult::default();

        for entry in entries {
            let name = entry.file_name().to_string_lossy().into_owned();
            if live.contains(&name) || crate::storage::parse_chunk_filename(&name).is_err() {
                continue;
            }

            let meta = entry.metadata()?;
            let age = meta
                .modified()
                .ok()
                .and_then(|m| now.duration_since(m).ok())
                .unwrap_or_default();
            if age < min_age {
                result.files_kept_young += 1;
                continue;
            }

            std::fs::remove_file(entry.path())?;
            result.files_removed += 1;
            result.bytes_reclaimed += meta.len();
        }

        Ok(result)
    }

    /// Create a streaming inserter that buffers small batches and flushes
    /// them to disk via BatchInserter (merge-on-write).
    pub fn stream_inserter(
        &self,
        table_name: &str,
        config: StreamConfig,
    ) -> Result<StreamInserter> {
        let table_state = self
            .tables
            .get(table_name)
            .ok_or_else(|| ChunkDbError::Config(format!("Table '{}' not found", table_name)))?;

        // User-facing schema (without __row_id — BatchInserter generates it)
        let full_schema = table_state.config.arrow_schema();
        let user_fields: Vec<_> = full_schema
            .fields()
            .iter()
            .filter(|f| f.name() != "__row_id")
            .cloned()
            .collect();
        let user_schema = Arc::new(arrow::datatypes::Schema::new(user_fields));

        let inserter = self.build_inserter(table_state);

        Ok(StreamInserter::new(user_schema, inserter, config))
    }

    /// Compact a table in the background when its pending changes reach a
    /// threshold. Works without an async runtime. If it cannot start, the
    /// handle is not running and `last_error` tells why.
    ///
    /// Closing the database stops it, after waiting for a compaction in
    /// progress.
    pub fn start_auto_compaction(
        &self,
        table_name: &str,
        config: AutoCompactionConfig,
    ) -> CompactionHandle {
        let inserter = match self.inserter(table_name) {
            Ok(inserter) => inserter,
            Err(error) => return CompactionHandle::failed(error.to_string()),
        };
        let patch_log = self.patch_log.clone();
        let table = table_name.to_string();
        let started = auto_compaction::start(config.check_interval, move || {
            let (total, largest) = patch_log.table_counts(&table);
            config
                .is_due(total, largest)
                .then(|| inserter.compact().map(|_| ()))
        });
        match started {
            Ok((handle, worker)) => {
                let mut workers = self.compactions.lock().unwrap();
                workers.retain(|worker| !worker.is_finished());
                workers.push(worker);
                handle
            }
            Err(error) => CompactionHandle::failed(error.to_string()),
        }
    }
}

/// Outcome of a `collect_garbage` run
#[derive(Debug, Default)]
pub struct GcResult {
    pub files_removed: usize,
    pub bytes_reclaimed: u64,
    /// Unreferenced files skipped because they were younger than `min_age`
    pub files_kept_young: usize,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct AdaptiveGridStats {
    pub row_internal_cells: usize,
    pub local_internal_cells: usize,
    pub hash_splits: usize,
    pub range_splits: usize,
    pub logical_leaf_cells: usize,
    pub physical_chunks: usize,
    pub max_row_level: u16,
    pub max_hash_level: u16,
    pub max_range_level: u16,
}

/// Builder for creating tables programmatically
pub struct TableBuilder {
    name: String,
    columns: Vec<crate::config::table_config::ColumnConfig>,
    partitioning: crate::config::table_config::PartitioningConfig,
    storage_path: String,
    row_id_strategy: Option<crate::config::table_config::RowIdStrategy>,
}

impl TableBuilder {
    pub fn new(name: &str, storage_path: &str) -> Self {
        Self {
            name: name.to_string(),
            columns: vec![],
            partitioning: crate::config::table_config::PartitioningConfig {
                chunk_rows: 100_000,
                max_cell_rows: None,
                range_dimensions: vec![],
                hash_dimensions: vec![],
                column_groups: vec![],
            },
            storage_path: storage_path.to_string(),
            row_id_strategy: None,  // Will be inferred from primary keys
        }
    }

    /// `data_type` is `Int8` to `Int64`, `UInt8` to `UInt64`, `Float32`,
    /// `Float64`, `Utf8`, `Bool`, `Date32` or `Timestamp`, in microseconds.
    pub fn add_column(mut self, name: &str, data_type: &str, nullable: bool) -> Self {
        self.columns.push(crate::config::table_config::ColumnConfig {
            name: name.to_string(),
            data_type: data_type.to_string(),
            nullable,
            primary_key: false,
        });
        self
    }

    /// Add a column that identifies the rows, alone or with the other primary
    /// keys. One integer column is used as in
    /// [`Self::with_primary_key_as_row_id`], anything else as in
    /// [`Self::with_composite_key_as_row_id`].
    pub fn add_primary_key(mut self, name: &str, data_type: &str) -> Self {
        self.columns.push(crate::config::table_config::ColumnConfig {
            name: name.to_string(),
            data_type: data_type.to_string(),
            nullable: false,
            primary_key: true,
        });
        self
    }

    /// Start a new file every `rows` consecutive row identifiers, 100,000 by
    /// default. With hashed identifiers use `u64::MAX`.
    pub fn chunk_rows(mut self, rows: u64) -> Self {
        self.partitioning.chunk_rows = rows;
        self
    }

    /// Enable the adaptive row grid: split a row cell when a chunk file
    /// exceeds `rows`. Pair with a coarse `chunk_rows` base width.
    pub fn max_cell_rows(mut self, rows: u64) -> Self {
        self.partitioning.max_cell_rows = Some(rows);
        self
    }

    /// Keep every interval of an `Int64` or `Timestamp` column in files of its
    /// own. `chunk_size` is in the unit of the column, except for `Timestamp`,
    /// where it is in seconds.
    pub fn add_range_dimension(mut self, column: &str, chunk_size: u64) -> Self {
        self.partitioning.range_dimensions.push(
            crate::config::table_config::RangeDimensionConfig {
                column: column.to_string(),
                chunk_size,
            }
        );
        self
    }

    /// Divide the rows into `num_buckets` groups by the hash of a column. Rows
    /// with the same value are always in the same group.
    pub fn add_hash_dimension(mut self, column: &str, num_buckets: u64) -> Self {
        self.partitioning.hash_dimensions.push(
            crate::config::table_config::HashDimensionConfig {
                column: column.to_string(),
                num_buckets,
                strategy: crate::config::table_config::HashStrategy::PureHash,
            }
        );
        self
    }

    /// Keep these columns in files of their own. The columns that no group
    /// mentions form one more group.
    pub fn add_column_group(mut self, columns: Vec<&str>) -> Self {
        self.partitioning.column_groups.push(
            columns.into_iter().map(String::from).collect()
        );
        self
    }

    /// Number the rows. This is the default without primary keys.
    pub fn with_snowflake_id(mut self) -> Self {
        self.row_id_strategy = Some(crate::config::table_config::RowIdStrategy::Snowflake);
        self
    }

    /// Identify the rows by a column that is unique in the table: by its value
    /// if it is an integer, by its hash if it is a text.
    ///
    /// With a text also set `chunk_rows(u64::MAX)`. Hashes are spread over all
    /// the 64-bit numbers, and with the default nearly every row would get a
    /// file of its own.
    pub fn with_primary_key_as_row_id(mut self, column: &str) -> Self {
        self.row_id_strategy = Some(crate::config::table_config::RowIdStrategy::SingleColumn(column.to_string()));
        self
    }

    /// Identify the rows by the hash of columns that are unique together. Also
    /// set `chunk_rows(u64::MAX)`, see [`Self::with_primary_key_as_row_id`].
    pub fn with_composite_key_as_row_id(mut self, columns: Vec<&str>) -> Self {
        self.row_id_strategy = Some(crate::config::table_config::RowIdStrategy::CompositeHash(
            columns.into_iter().map(String::from).collect()
        ));
        self
    }

    pub fn build(self) -> TableConfig {
        let mut config = TableConfig {
            name: self.name,
            columns: self.columns,
            partitioning: self.partitioning,
            storage: crate::config::table_config::StorageConfig {
                base_path: self.storage_path,
            },
            row_id_strategy: crate::config::table_config::RowIdStrategy::Snowflake,  // Default
        };

        // Apply explicit strategy or infer from primary keys
        if let Some(strategy) = self.row_id_strategy {
            config.row_id_strategy = strategy;
        } else {
            config.infer_row_id_strategy();
        }

        config
    }
}

/// Build a patch key from table name and row cell (level + bucket)
pub(crate) fn patch_key(table_name: &str, level: u16, row_bucket: u64) -> Vec<u8> {
    format!("patch:{}:{}:{}", table_name, level, row_bucket).into_bytes()
}

/// Patch-log key holding a table's hot buffer (WAL-backed buffered inserts).
/// Deliberately outside the `patch:` namespace: the compactor's per-cell walk
/// skips it, and no cell scan ever applies it as a chunk patch.
pub(crate) fn hot_buffer_key(table_name: &str) -> Vec<u8> {
    format!("hot:{}", table_name).into_bytes()
}
