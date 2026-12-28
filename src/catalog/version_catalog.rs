use crate::storage::ChunkInfo;
use serde::{Deserialize, Serialize};
use sled::Db;
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use std::time::{Duration, Instant};

use crate::catalog::range_stats::RangeDimensionStats;
use crate::config::table_config::TableConfig;
use crate::partitioning::DimensionMapSnapshot;
use crate::storage::chunk_coord::{CellCoordinate, ChunkCoordinate};
use crate::write::PatchLog;
use crate::Result;

const NEXT_ROW_ID: &str = "__next_row_id__";
const ROW_IDS_RECONCILED: &str = "__snowflake_reconciled_v1__";

/// Tracks the latest version for each chunk coordinate
#[derive(Debug)]
pub struct VersionCatalog {
    db: Db,
    /// After an ambiguous catalog I/O failure the in-memory topology can
    /// disagree with durable storage. Do not write or collect files until reopen.
    recovery_required: AtomicBool,
    /// Serialize allocation and persistence across writers on different tables.
    allocation: Mutex<()>,
    /// Every file list still held by a reader, or by the index as current.
    /// It keeps old file versions alive, even across a zero-age GC.
    pins: Mutex<HashMap<String, Vec<Weak<[ChunkInfo]>>>>,
    /// Global transaction counter
    next_txn_id: AtomicU64,
    /// Global row ID counter (Snowflake-like)
    next_row_id: AtomicU64,
    /// In-memory coordinate index per table, loaded lazily from sled and kept
    /// in sync by every version update. Serves all_chunks() without the
    /// per-query O(n) sled scan.
    ///
    /// This lock is also the visibility boundary for readers. A publication
    /// replaces files and retires the patches they contain under one write
    /// guard; `capture` takes both under one read guard. No guard is held
    /// during disk I/O, except to load a table for the first time.
    chunk_index: RwLock<HashMap<String, TableIndex>>,
}

/// Live files of one table.
#[derive(Debug, Default)]
struct TableIndex {
    versions: HashMap<ChunkCoordinate, u64>,
    /// The same files as a list that readers share. The first reader after
    /// each publication builds it.
    view: OnceLock<Arc<[ChunkInfo]>>,
}

/// Coordinate encoding written before local hash/range levels existed. It is
/// retained solely for transparent catalog-key migration on first rewrite.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct LegacyChunkCoordinate {
    row_bucket: u64,
    level: u16,
    col_group: u16,
    hash_buckets: Vec<u64>,
    range_buckets: Vec<u64>,
}

impl From<LegacyChunkCoordinate> for ChunkCoordinate {
    fn from(legacy: LegacyChunkCoordinate) -> Self {
        ChunkCoordinate {
            row_bucket: legacy.row_bucket,
            level: legacy.level,
            col_group: legacy.col_group,
            hash_levels: vec![0; legacy.hash_buckets.len()],
            range_levels: vec![0; legacy.range_buckets.len()],
            hash_buckets: legacy.hash_buckets,
            range_buckets: legacy.range_buckets,
        }
    }
}

/// How long to wait for the lock of a catalog before reporting it as in use.
const LOCK_PATIENCE: Duration = Duration::from_secs(5);

/// Closing sled does not wait for the threads that write and truncate its
/// file. They keep it locked until they end, so a database that is opened
/// again at once can still find the lock taken.
fn open_sled(path: &Path, patience: Duration) -> sled::Result<Db> {
    let start = Instant::now();
    loop {
        match sled::open(path) {
            // The message is all that tells this error from the others.
            Err(sled::Error::Io(error))
                if error.to_string().starts_with("could not acquire lock")
                    && start.elapsed() < patience =>
            {
                std::thread::sleep(Duration::from_millis(2))
            }
            opened => return opened,
        }
    }
}

impl VersionCatalog {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self> {
        let db = open_sled(path.as_ref(), LOCK_PATIENCE)?;

        let load = |key: &str, initial| -> Result<_> {
            let value = db
                .get(key)?
                .map(|v| decode_version(&v))
                .transpose()?
                .unwrap_or(initial);
            Ok(AtomicU64::new(value))
        };
        let next_txn_id = load("__next_txn_id__", 1)?;
        let next_row_id = load(NEXT_ROW_ID, 0)?;
        Ok(Self {
            recovery_required: AtomicBool::new(false),
            allocation: Mutex::new(()),
            pins: Mutex::new(HashMap::new()),
            db,
            next_txn_id,
            next_row_id,
            chunk_index: RwLock::new(HashMap::new()),
        })
    }

    pub(crate) fn is_uninitialized(&self) -> Result<bool> {
        Ok(self.db.first()?.is_none())
    }

    pub(crate) fn needs_row_id_scan(&self) -> Result<bool> {
        Ok(!self.db.contains_key(ROW_IDS_RECONCILED)? || !self.db.contains_key(NEXT_ROW_ID)?)
    }

    /// Old writers accepted explicit IDs without advancing the allocator.
    /// Mark the one-time scan complete in the very same batch as the counter.
    pub(crate) fn finish_row_id_scan(&self, floor: u64) -> Result<()> {
        let _guard = self.allocation.lock().unwrap();
        let next = self.next_row_id.load(Ordering::SeqCst).max(floor);
        let mut batch = sled::Batch::default();
        batch.insert(NEXT_ROW_ID, &next.to_be_bytes());
        batch.insert(ROW_IDS_RECONCILED, &[1u8]);
        self.install(batch)?;
        self.next_row_id.store(next, Ordering::SeqCst);
        Ok(())
    }

    pub(crate) fn ensure_ready(&self) -> Result<()> {
        if self.recovery_required.load(Ordering::Acquire) {
            return Err(crate::ChunkDbError::Serialization(
                "catalog commit outcome unknown, reopen the database before continuing".into(),
            ));
        }
        Ok(())
    }

    fn install(&self, batch: sled::Batch) -> Result<()> {
        self.ensure_ready()?;
        if let Err(error) = self.db.apply_batch(batch).and_then(|_| self.db.flush()) {
            self.recovery_required.store(true, Ordering::Release);
            return Err(error.into());
        }
        Ok(())
    }

    /// Generate next transaction ID (monotonically increasing).
    ///
    /// The counter reaches the disk with the next catalog publication, which
    /// syncs everything written before it. An ID used only by the WAL is
    /// recovered from its frame (see `observe_transactions`), and one that
    /// reached neither was never acknowledged. Allocation needs no sync.
    pub fn next_transaction_id(&self) -> Result<u64> {
        let _guard = self.allocation.lock().unwrap();
        self.ensure_ready()?;
        let txn_id = self.next_txn_id.load(Ordering::SeqCst);
        let next = txn_id
            .checked_add(1)
            .ok_or_else(|| crate::ChunkDbError::Config("transaction ID space exhausted".into()))?;
        self.db.insert("__next_txn_id__", &next.to_be_bytes())?;
        self.next_txn_id.store(next, Ordering::SeqCst);
        Ok(txn_id)
    }

    /// Recovery must number new transactions after every replayed WAL frame.
    pub(crate) fn observe_transactions(&self, newest: u64) -> Result<()> {
        let next = newest
            .checked_add(1)
            .ok_or_else(|| crate::ChunkDbError::Config("transaction ID space exhausted".into()))?;
        let _guard = self.allocation.lock().unwrap();
        self.next_txn_id.fetch_max(next, Ordering::SeqCst);
        Ok(())
    }

    /// Get current transaction ID (for reads)
    pub fn current_transaction_id(&self) -> u64 {
        self.next_txn_id.load(Ordering::SeqCst).saturating_sub(1)
    }

    /// Get latest version for a coordinate in a specific table
    pub fn get_latest_version(
        &self,
        table_name: &str,
        coord: &ChunkCoordinate,
    ) -> Result<Option<u64>> {
        let key = self.coord_to_key(table_name, coord)?;
        if let Some(bytes) = self.db.get(&key)? {
            return Ok(Some(decode_version(&bytes)?));
        }

        // A pre-adaptive coordinate has a different bincode key. Fall back
        // only for a fully level-zero coordinate; refined cells never had a
        // legacy representation.
        if let Some(legacy_key) = self.legacy_coord_to_key(table_name, coord)? {
            if let Some(bytes) = self.db.get(legacy_key)? {
                return Ok(Some(decode_version(&bytes)?));
            }
        }
        Ok(None)
    }

    /// Update version for a coordinate in a specific table
    pub fn update_version(
        &self,
        table_name: &str,
        coord: &ChunkCoordinate,
        version: u64,
    ) -> Result<()> {
        let version = [(coord.clone(), version)];
        self.commit_grid_change(table_name, &[], &version, None, None, Default::default(), || ())
    }

    /// Install all physical groups and their WAL retirement points in one
    /// durable catalog transaction. All corresponding files are synced first.
    pub(crate) fn publish_chunks(
        &self,
        table_name: &str,
        versions: &[(ChunkCoordinate, u64)],
        patch_log: &PatchLog,
        retired: &[(Vec<u8>, u64)],
    ) -> Result<()> {
        self.publish_insert(table_name, versions, patch_log, retired, None)
    }

    /// A direct insert or flush that introduces explicit Snowflake IDs must
    /// publish the allocator floor together with the files that contain them.
    pub(crate) fn publish_insert(
        &self,
        table_name: &str,
        versions: &[(ChunkCoordinate, u64)],
        patch_log: &PatchLog,
        retired: &[(Vec<u8>, u64)],
        row_id_floor: Option<u64>,
    ) -> Result<()> {
        let mut batch = sled::Batch::default();
        for (key, tx) in retired {
            batch.insert(materialized_key(key), &tx.to_be_bytes());
        }
        let guard = row_id_floor.map(|_| self.allocation.lock().unwrap());
        let next = row_id_floor.map(|floor| self.next_row_id.load(Ordering::SeqCst).max(floor));
        if let Some(next) = next {
            batch.insert(NEXT_ROW_ID, &next.to_be_bytes());
        }
        self.commit_grid_change(table_name, &[], versions, None, None, batch, || {
            patch_log.retire(retired)
        })?;
        if let Some(next) = next {
            self.next_row_id.store(next, Ordering::SeqCst);
        }
        drop(guard);
        if !retired.is_empty() {
            patch_log.trim();
        }
        Ok(())
    }

    pub(crate) fn materialized_through(&self, key: &[u8]) -> Result<Option<u64>> {
        self.db
            .get(materialized_key(key))?
            .map(|v| decode_version(&v))
            .transpose()
    }

    /// Load a table's coordinates from sled into the in-memory index (once).
    ///
    /// Every commit loads the index before it writes to sled. A reader that
    /// arrives during the commit thus finds the old files in memory, instead
    /// of the new ones in sled next to the patches they already contain.
    fn ensure_index_loaded(&self, table_name: &str) -> Result<()> {
        self.ensure_ready()?;
        {
            let index = self.chunk_index.read().unwrap();
            if index.contains_key(table_name) {
                return Ok(());
            }
        }

        let mut index = self.chunk_index.write().unwrap();
        if index.contains_key(table_name) {
            return Ok(()); // another thread loaded it while we waited
        }

        let mut versions: HashMap<ChunkCoordinate, u64> = HashMap::new();
        let prefix = format!("__chunk__{}__", table_name);
        // Old catalog keys join table and binary coordinate with "__".
        // A registered table with a longer name can share this exact prefix.
        // Match a full, valid coordinate suffix before skipping another table.
        let nested: Vec<_> = self
            .list_tables()?
            .into_iter()
            .map(|name| format!("__chunk__{name}__"))
            .filter(|other| other.len() > prefix.len() && other.starts_with(&prefix))
            .collect();

        for item in self.db.scan_prefix(prefix.as_bytes()) {
            let (key, value) = item?;
            if nested.iter().any(|other| {
                key.strip_prefix(other.as_bytes())
                    .is_some_and(|tail| decode_coordinate(tail).is_ok())
            }) {
                continue;
            }
            let coord_bytes = &key[prefix.len()..];
            let coord = decode_coordinate(coord_bytes).map_err(|e| {
                crate::ChunkDbError::Serialization(format!(
                    "undecodable chunk coordinate key for table '{}': {}",
                    table_name, e
                ))
            })?;
            let version = decode_version(&value)?;
            versions
                .entry(coord)
                .and_modify(|existing| *existing = (*existing).max(version))
                .or_insert(version);
        }

        let table_index = TableIndex {
            versions,
            view: OnceLock::new(),
        };
        index.insert(table_name.to_string(), table_index);
        Ok(())
    }

    /// The files of a table and whatever `pending` reads, both as of one
    /// instant between two publications. Holding the list pins its files.
    pub(crate) fn capture<P>(
        &self,
        table_name: &str,
        pending: impl FnOnce() -> P,
    ) -> Result<(Arc<[ChunkInfo]>, P)> {
        self.ensure_index_loaded(table_name)?;
        let index = self.chunk_index.read().unwrap();
        let files = &index[table_name];
        let view = files.view.get_or_init(|| {
            let view: Arc<[ChunkInfo]> = files
                .versions
                .iter()
                .map(|(coord, &version)| ChunkInfo {
                    coord: coord.clone(),
                    version,
                })
                .collect();
            // Register it before any reader can outlive the publication that
            // replaces these files. GC reads the pins afterwards.
            let mut pins = self.pins.lock().unwrap();
            let lists = pins.entry(table_name.to_owned()).or_default();
            lists.retain(|list| list.strong_count() > 0);
            lists.push(Arc::downgrade(&view));
            view
        });
        Ok((view.clone(), pending()))
    }

    /// List all chunk coordinates with their latest versions for a specific table.
    /// Served from the in-memory index (sled is scanned once, at first access).
    pub fn all_chunks(&self, table_name: &str) -> Result<Vec<(ChunkCoordinate, u64)>> {
        self.ensure_index_loaded(table_name)?;
        let index = self.chunk_index.read().unwrap();
        Ok(index
            .get(table_name)
            .map(|files| files.versions.iter().map(|(c, &v)| (c.clone(), v)).collect())
            .unwrap_or_default())
    }

    /// Called with the table writer lock held, by GC. The weak registry does
    /// not prolong a snapshot after the last executor is dropped.
    pub(crate) fn pinned_chunks(&self, table: &str) -> Vec<Arc<[ChunkInfo]>> {
        let mut pins = self.pins.lock().unwrap();
        let readers = pins.entry(table.to_owned()).or_default();
        readers.retain(|reader| reader.strong_count() > 0);
        readers.iter().filter_map(Weak::upgrade).collect()
    }

    /// Coordinates (with versions) of one row cell — every hash/range/column
    /// group combination sharing `(level, row_bucket)`. Same freshness as
    /// all_chunks() without cloning the whole table index.
    pub fn chunks_for_cell(
        &self,
        table_name: &str,
        level: u16,
        row_bucket: u64,
    ) -> Result<Vec<(ChunkCoordinate, u64)>> {
        self.ensure_index_loaded(table_name)?;
        let index = self.chunk_index.read().unwrap();
        Ok(index
            .get(table_name)
            .map(|files| {
                files
                    .versions
                    .iter()
                    .filter(|(c, _)| c.level == level && c.row_bucket == row_bucket)
                    .map(|(c, &v)| (c.clone(), v))
                    .collect()
            })
            .unwrap_or_default())
    }

    /// Physical column-group chunks for exactly one logical adaptive leaf.
    pub fn chunks_for_logical_cell(
        &self,
        table_name: &str,
        cell: &CellCoordinate,
    ) -> Result<Vec<(ChunkCoordinate, u64)>> {
        self.ensure_index_loaded(table_name)?;
        let index = self.chunk_index.read().unwrap();
        Ok(index
            .get(table_name)
            .map(|files| {
                files
                    .versions
                    .iter()
                    .filter(|(coord, _)| coord.cell() == *cell)
                    .map(|(coord, &version)| (coord.clone(), version))
                    .collect()
            })
            .unwrap_or_default())
    }

    /// Atomically commit a row-cell split: children become visible, parent
    /// coordinates disappear, and the level-map snapshot is persisted — all in
    /// one sled batch. This is the crash-consistency point of the split: a
    /// crash before leaves the parent intact (orphan child files are
    /// harmless), a crash after is fully consistent.
    pub fn commit_split(
        &self,
        table_name: &str,
        parents: &[ChunkCoordinate],
        children: &[(ChunkCoordinate, u64)],
        level_map_snapshot: &[(u16, u64)],
    ) -> Result<()> {
        self.commit_grid_change(
            table_name,
            parents,
            children,
            Some(level_map_snapshot),
            None,
            sled::Batch::default(),
            || (),
        )
    }

    /// Atomically commit a global row split together with both adaptive-grid
    /// snapshots. Child files are written before this point and are harmless
    /// orphans if the batch does not commit.
    pub fn commit_row_split(
        &self,
        table_name: &str,
        parents: &[ChunkCoordinate],
        children: &[(ChunkCoordinate, u64)],
        level_map_snapshot: &[(u16, u64)],
        dimension_map_snapshot: &DimensionMapSnapshot,
    ) -> Result<()> {
        self.commit_grid_change(
            table_name,
            parents,
            children,
            Some(level_map_snapshot),
            Some(dimension_map_snapshot),
            sled::Batch::default(),
            || (),
        )
    }

    /// Atomically replace one logical leaf with locally refined hash/range
    /// children and persist the corresponding dimension-map internal node.
    pub fn commit_dimension_split(
        &self,
        table_name: &str,
        parents: &[ChunkCoordinate],
        children: &[(ChunkCoordinate, u64)],
        dimension_map_snapshot: &DimensionMapSnapshot,
    ) -> Result<()> {
        self.commit_grid_change(
            table_name,
            parents,
            children,
            None,
            Some(dimension_map_snapshot),
            sled::Batch::default(),
            || (),
        )
    }

    /// Same atomic leaf replacement used in the reverse direction when
    /// underfilled local siblings are coalesced into their parent.
    pub fn commit_dimension_merge(
        &self,
        table_name: &str,
        children: &[ChunkCoordinate],
        parents: &[(ChunkCoordinate, u64)],
        dimension_map_snapshot: &DimensionMapSnapshot,
    ) -> Result<()> {
        self.commit_grid_change(
            table_name,
            children,
            parents,
            None,
            Some(dimension_map_snapshot),
            sled::Batch::default(),
            || (),
        )
    }

    /// `retire` runs at the instant when readers start to see the new files.
    #[allow(clippy::too_many_arguments)]
    fn commit_grid_change(
        &self,
        table_name: &str,
        parents: &[ChunkCoordinate],
        children: &[(ChunkCoordinate, u64)],
        level_map_snapshot: Option<&[(u16, u64)]>,
        dimension_map_snapshot: Option<&DimensionMapSnapshot>,
        mut batch: sled::Batch,
        retire: impl FnOnce(),
    ) -> Result<()> {
        self.ensure_index_loaded(table_name)?;
        for parent in parents {
            batch.remove(self.coord_to_key(table_name, parent)?);
            if let Some(legacy_key) = self.legacy_coord_to_key(table_name, parent)? {
                batch.remove(legacy_key);
            }
        }
        for (child, version) in children {
            batch.insert(
                self.coord_to_key(table_name, child)?,
                &version.to_be_bytes(),
            );
            if let Some(legacy_key) = self.legacy_coord_to_key(table_name, child)? {
                batch.remove(legacy_key);
            }
        }

        if let Some(snapshot) = level_map_snapshot {
            let lm_key = format!("__level_map__{}", table_name);
            let lm_bytes = bincode::serialize(snapshot)
                .map_err(|e| crate::ChunkDbError::Serialization(e.to_string()))?;
            batch.insert(lm_key.as_bytes(), lm_bytes);
        }
        if let Some(snapshot) = dimension_map_snapshot {
            let dm_key = format!("__dimension_map__{}", table_name);
            let dm_bytes = bincode::serialize(snapshot)
                .map_err(|e| crate::ChunkDbError::Serialization(e.to_string()))?;
            batch.insert(dm_key.as_bytes(), dm_bytes);
        }

        #[cfg(test)]
        crate::write::crash_tests::stop_at("before_catalog");
        self.install(batch)?;
        #[cfg(test)]
        crate::write::crash_tests::stop_at("catalog_durable");

        let mut index = self.chunk_index.write().unwrap();
        let files = index.get_mut(table_name).expect("loaded above");
        files.view.take();
        for parent in parents {
            files.versions.remove(parent);
        }
        for (child, version) in children {
            files.versions.insert(child.clone(), *version);
        }
        retire();
        Ok(())
    }

    /// Load the persisted level-map snapshot for a table (empty if absent).
    pub fn load_level_map(&self, table_name: &str) -> Result<Vec<(u16, u64)>> {
        let key = format!("__level_map__{}", table_name);
        match self.db.get(key.as_bytes())? {
            Some(bytes) => bincode::deserialize(&bytes)
                .map_err(|e| crate::ChunkDbError::Serialization(e.to_string())),
            None => Ok(vec![]),
        }
    }

    /// Load the local hash/range refinement map (empty for legacy tables).
    pub fn load_dimension_map(&self, table_name: &str) -> Result<DimensionMapSnapshot> {
        let key = format!("__dimension_map__{}", table_name);
        match self.db.get(key.as_bytes())? {
            Some(bytes) => bincode::deserialize(&bytes)
                .map_err(|e| crate::ChunkDbError::Serialization(e.to_string())),
            None => Ok(vec![]),
        }
    }

    fn coord_to_key(&self, table_name: &str, coord: &ChunkCoordinate) -> Result<Vec<u8>> {
        // Create key with table name prefix: __chunk__{table}__[coord_bytes]
        let coord_bytes = bincode::serialize(coord)
            .map_err(|e| crate::ChunkDbError::Serialization(e.to_string()))?;

        let prefix = format!("__chunk__{}__", table_name);
        let mut key = prefix.into_bytes();
        key.extend_from_slice(&coord_bytes);

        Ok(key)
    }

    fn legacy_coord_to_key(
        &self,
        table_name: &str,
        coord: &ChunkCoordinate,
    ) -> Result<Option<Vec<u8>>> {
        if coord.hash_levels.iter().any(|&level| level != 0)
            || coord.range_levels.iter().any(|&level| level != 0)
        {
            return Ok(None);
        }
        let legacy = LegacyChunkCoordinate {
            row_bucket: coord.row_bucket,
            level: coord.level,
            col_group: coord.col_group,
            hash_buckets: coord.hash_buckets.clone(),
            range_buckets: coord.range_buckets.clone(),
        };
        let coord_bytes = bincode::serialize(&legacy)
            .map_err(|e| crate::ChunkDbError::Serialization(e.to_string()))?;
        let prefix = format!("__chunk__{}__", table_name);
        let mut key = prefix.into_bytes();
        key.extend_from_slice(&coord_bytes);
        Ok(Some(key))
    }

    /// Get range statistics for a table/column
    pub fn get_range_stats(
        &self,
        table: &str,
        column: &str,
    ) -> Result<Option<RangeDimensionStats>> {
        let key = format!("__range_v2__{}:{table}:{column}", table.len());
        match self.db.get(key.as_bytes())? {
            Some(bytes) => {
                let stats: RangeDimensionStats = bincode::deserialize(&bytes)
                    .map_err(|e| crate::ChunkDbError::Serialization(e.to_string()))?;
                Ok(Some(stats))
            }
            None => Ok(None),
        }
    }

    /// Update range statistics for a table/column
    pub fn update_range_stats(
        &self,
        table: &str,
        column: &str,
        stats: &RangeDimensionStats,
    ) -> Result<()> {
        let key = format!("__range_v2__{}:{table}:{column}", table.len());
        let bytes = bincode::serialize(stats)
            .map_err(|e| crate::ChunkDbError::Serialization(e.to_string()))?;
        self.db.insert(key.as_bytes(), bytes)?;
        Ok(())
    }

    /// Get all range stats for a table
    pub fn get_all_range_stats(&self, table: &str) -> Result<Vec<RangeDimensionStats>> {
        let prefix = format!("__range_v2__{}:{table}:", table.len());
        let mut results = vec![];

        for item in self.db.scan_prefix(prefix.as_bytes()) {
            let (_, value) = item?;
            if let Ok(stats) = bincode::deserialize::<RangeDimensionStats>(&value) {
                results.push(stats);
            }
        }

        Ok(results)
    }

    /// List all tables
    pub fn list_tables(&self) -> Result<Vec<String>> {
        let mut tables = vec![];
        let prefix = "__table_config__";

        for item in self.db.scan_prefix(prefix.as_bytes()) {
            let (key, _) = item?;
            if let Ok(key_str) = std::str::from_utf8(&key) {
                if let Some(table_name) = key_str.strip_prefix(prefix) {
                    tables.push(table_name.to_string());
                }
            }
        }

        Ok(tables)
    }

    /// Save table configuration
    pub fn save_table_config(&self, config: &TableConfig) -> Result<()> {
        let key = format!("__table_config__{}", config.name);
        let bytes = bincode::serialize(config)
            .map_err(|e| crate::ChunkDbError::Serialization(e.to_string()))?;
        let mut batch = sled::Batch::default();
        batch.insert(key.as_bytes(), bytes);
        self.install(batch)
    }

    /// Load table configuration
    pub fn load_table_config(&self, table_name: &str) -> Result<Option<TableConfig>> {
        let key = format!("__table_config__{}", table_name);
        match self.db.get(key.as_bytes())? {
            Some(bytes) => {
                let config: TableConfig = bincode::deserialize(&bytes)
                    .map_err(|e| crate::ChunkDbError::Serialization(e.to_string()))?;
                Ok(Some(config))
            }
            None => Ok(None),
        }
    }

    pub fn flush(&self) -> Result<()> {
        self.db.flush()?;
        Ok(())
    }

    /// Allocate a batch of sequential row IDs (Snowflake strategy).
    ///
    /// Persists the counter to disk after every allocation, ensuring
    /// crash safety: no IDs can be reused after recovery.
    pub fn allocate_row_ids(&self, count: u64) -> Result<u64> {
        let _guard = self.allocation.lock().unwrap();
        self.ensure_ready()?;
        let start_id = self.next_row_id.load(Ordering::SeqCst);
        let next = start_id
            .checked_add(count)
            .ok_or_else(|| crate::ChunkDbError::Config("row ID space exhausted".into()))?;
        self.advance_row_id(next)?;
        Ok(start_id)
    }

    /// Buffered IDs are durable in the hot WAL until publish_insert moves
    /// their floor into the catalog. Replay restores this bound on every open.
    pub(crate) fn observe_buffered_row_ids(&self, floor: u64) {
        let _guard = self.allocation.lock().unwrap();
        self.next_row_id.fetch_max(floor, Ordering::SeqCst);
    }

    fn advance_row_id(&self, next: u64) -> Result<()> {
        self.db.insert(NEXT_ROW_ID, &next.to_be_bytes())?;
        self.next_row_id.store(next, Ordering::SeqCst);
        self.db.flush()?;
        Ok(())
    }
}

fn materialized_key(key: &[u8]) -> Vec<u8> {
    [b"__materialized__".as_slice(), key].concat()
}

fn decode_coordinate(bytes: &[u8]) -> std::result::Result<ChunkCoordinate, bincode::Error> {
    use bincode::Options;
    let options = bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .reject_trailing_bytes();
    match options.deserialize::<ChunkCoordinate>(bytes) {
        Ok(coord) => Ok(coord),
        Err(new_error) => match options.deserialize::<LegacyChunkCoordinate>(bytes) {
            Ok(legacy) => Ok(legacy.into()),
            Err(_) => Err(new_error),
        },
    }
}

fn decode_version(bytes: &[u8]) -> Result<u64> {
    let arr = bytes.try_into().map_err(|_| {
        crate::ChunkDbError::Serialization("invalid catalog version or counter".into())
    })?;
    Ok(u64::from_be_bytes(arr))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opening_waits_for_a_lock_about_to_be_released() {
        let dir = tempfile::tempdir().unwrap();
        drop(VersionCatalog::open(dir.path()).unwrap());
        let hold = || {
            let file = std::fs::File::open(dir.path().join("db")).unwrap();
            file.lock().unwrap();
            file
        };
        let held = hold();
        std::thread::scope(|scope| {
            scope.spawn(move || {
                std::thread::sleep(Duration::from_millis(100));
                drop(held);
            });
            VersionCatalog::open(dir.path()).unwrap();
        });
        let _held = hold();
        let error = open_sled(dir.path(), Duration::from_millis(20)).unwrap_err();
        assert!(error.to_string().contains("could not acquire lock"), "{error}");
    }

    #[test]
    fn legacy_coordinate_keys_are_read_and_migrated_on_write() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = VersionCatalog::open(dir.path()).unwrap();
        let coord = ChunkCoordinate::new(3, 1, vec![7], vec![9]);
        let legacy_key = catalog.legacy_coord_to_key("events", &coord)
            .unwrap()
            .unwrap();
        catalog.db.insert(&legacy_key, &4u64.to_be_bytes()).unwrap();

        assert_eq!(catalog.get_latest_version("events", &coord).unwrap(), Some(4));
        let chunks = catalog.all_chunks("events").unwrap();
        assert_eq!(chunks, vec![(coord.clone(), 4)]);

        catalog.update_version("events", &coord, 5).unwrap();
        assert!(catalog.db.get(legacy_key).unwrap().is_none());
        assert_eq!(catalog.get_latest_version("events", &coord).unwrap(), Some(5));
    }

    #[test]
    fn new_coordinate_encoding_preserves_local_levels() {
        let coord = ChunkCoordinate {
            row_bucket: 2,
            level: 1,
            col_group: 0,
            hash_buckets: vec![5],
            range_buckets: vec![8],
            hash_levels: vec![3],
            range_levels: vec![2],
        };
        let bytes = bincode::serialize(&coord).unwrap();
        assert_eq!(decode_coordinate(&bytes).unwrap(), coord);
    }
}
