use arrow::record_batch::RecordBatch;
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, RwLock};

use super::patch_wal::{PatchWal, WalRecord};

#[derive(Debug, Clone)]
pub enum PatchOp {
    Insert(RecordBatch),
    Update(RecordBatch),
    Delete(Vec<u64>),
}

#[derive(Debug, Clone)]
pub struct PatchEntry {
    pub tx_id: u64,
    pub op: PatchOp,
}

type ChunkKey = Vec<u8>;
pub(crate) type PatchMap = HashMap<ChunkKey, Vec<PatchEntry>>;

pub struct PatchLog {
    /// Held only to change or copy the map, never during disk I/O.
    patches: RwLock<PatchMap>,
    /// Entries from old WALs or the low-level record API may predate the
    /// writer's identity and existence checks. Never infer rows from them.
    unchecked_through: AtomicU64,
    /// Patch appends and explicit clears are synced before publication.
    /// File materialization retires patches in the catalog transaction.
    /// None selects a volatile log for tests and in-memory use.
    ///
    /// Lock order is always `wal` then `patches`. The WAL stays locked from
    /// an append to its publication in the map, so a rewrite cannot drop a
    /// durable record that the map does not hold yet.
    wal: Option<Mutex<PatchWal>>,
}

impl Default for PatchLog {
    fn default() -> Self {
        Self::new()
    }
}

fn table_key(key: &[u8], prefix: &[u8], hot: &[u8]) -> bool {
    key == hot
        || key
            .strip_prefix(prefix)
            .is_some_and(|suffix| suffix.iter().filter(|&&byte| byte == b':').count() == 1)
}

impl PatchLog {
    /// Volatile log: patches are lost on crash. Kept for tests and embedded
    /// use cases that explicitly opt out of durability.
    pub fn new() -> Self {
        Self {
            patches: RwLock::new(HashMap::new()),
            unchecked_through: AtomicU64::new(0),
            wal: None,
        }
    }

    /// Open an exclusively owned standalone WAL, creating it if needed.
    /// The lock survives checkpoints and is released on drop.
    pub fn with_wal(path: &Path) -> crate::Result<Self> {
        let log = Self::recover(path, None)?;
        log.checkpoint()?;
        Ok(log)
    }

    /// Replay without changing the existing file. Database recovery must
    /// validate the catalog and legacy IDs before rewriting the WAL.
    pub(crate) fn recover(
        path: &Path,
        catalog: Option<&crate::VersionCatalog>,
    ) -> crate::Result<Self> {
        let create = match catalog {
            Some(catalog) => catalog.is_uninitialized()?,
            None => true,
        };
        let (wal, records) = PatchWal::open(path, create)?;

        let mut map = PatchMap::new();
        for record in records {
            match record {
                WalRecord::Patch { key, entry } => {
                    let entries = map.entry(key).or_default();
                    let pos = entries.partition_point(|e| e.tx_id <= entry.tx_id);
                    entries.insert(pos, entry);
                }
                WalRecord::Clear { key } => {
                    map.remove(&key);
                }
                WalRecord::ClearUpTo { key, max_tx } => {
                    if let Some(entries) = map.get_mut(&key) {
                        entries.retain(|e| e.tx_id > max_tx);
                        if entries.is_empty() {
                            map.remove(&key);
                        }
                    }
                }
            }
        }

        // A crash between publishing files and trimming the WAL must not
        // expose a buffered row both in Parquet and in the hot buffer.
        if let Some(catalog) = catalog {
            for (key, entries) in &mut map {
                if let Some(tx) = catalog.materialized_through(key)? {
                    entries.retain(|entry| entry.tx_id > tx);
                }
            }
            map.retain(|_, entries| !entries.is_empty());
        }

        Ok(Self {
            unchecked_through: AtomicU64::new(
                map.values().flatten().map(|e| e.tx_id).max().unwrap_or(0),
            ),
            patches: RwLock::new(map),
            wal: Some(Mutex::new(wal)),
        })
    }

    /// Rewrite the WAL from the live in-memory entries (drops superseded
    /// records). No-op for volatile logs.
    pub fn checkpoint(&self) -> crate::Result<()> {
        match self.lock_wal() {
            Some(mut wal) => self.rewrite(&mut wal),
            None => Ok(()),
        }
    }

    fn lock_wal(&self) -> Option<MutexGuard<'_, PatchWal>> {
        self.wal.as_ref().map(|wal| wal.lock().unwrap())
    }

    fn rewrite(&self, wal: &mut PatchWal) -> crate::Result<()> {
        // Batches share their buffers, so this copies no rows.
        let map = self.patches.read().unwrap().clone();
        let live = map
            .iter()
            .flat_map(|(key, entries)| entries.iter().map(move |e| (key.as_slice(), e)));
        wal.rewrite(live)
    }

    /// Drop the records that are no longer pending: at once when nothing is
    /// left, otherwise when the file has doubled. Without the second case one
    /// change that is never compacted would keep the log of all later ones.
    ///
    /// A failure is not one of the caller, whose work is already durable. It
    /// only leaves extra bytes, and recovery skips what they contain.
    fn reclaim(&self, wal: &mut PatchWal) {
        if self.patches.read().unwrap().is_empty() || wal.has_doubled() {
            if let Err(error) = self.rewrite(wal) {
                tracing::warn!(%error, "log of pending changes not shortened");
            }
        }
    }

    pub fn record(&self, chunk_key: &[u8], tx_id: u64, op: PatchOp) -> crate::Result<()> {
        // Publish this bound before making the entry visible under the map lock.
        self.unchecked_through.fetch_max(tx_id, Ordering::Relaxed);
        self.record_batch(tx_id, vec![(chunk_key.to_vec(), op)])
    }

    /// Read after copying the snapshot under the map lock. A later raw append
    /// can only cause a conservative fallback to the ordinary scan.
    pub(crate) fn unchecked_through(&self) -> u64 {
        self.unchecked_through.load(Ordering::Relaxed)
    }

    /// The transaction is one WAL frame and enters the map under one guard,
    /// after the sync. Readers see all of it or, while it syncs, nothing.
    pub(crate) fn record_batch(
        &self,
        tx_id: u64,
        ops: Vec<(ChunkKey, PatchOp)>,
    ) -> crate::Result<()> {
        if ops.is_empty() {
            return Ok(());
        }
        let mut wal = self.lock_wal();
        if let Some(wal) = &mut wal {
            wal.append_batch(tx_id, &ops)?;
            #[cfg(test)]
            super::crash_tests::stop_at("wal_durable");
        }
        let mut map = self.patches.write().unwrap();
        for (key, op) in ops {
            let entries = map.entry(key).or_default();
            let pos = entries.partition_point(|entry| entry.tx_id <= tx_id);
            entries.insert(pos, PatchEntry { tx_id, op });
        }
        Ok(())
    }

    /// Forget changes that files now contain. The durable retirement point
    /// lives in the same catalog batch as the versions, so the publication
    /// only calls this to update the memory, together with its file index.
    pub(crate) fn retire(&self, retired: &[(ChunkKey, u64)]) {
        let mut map = self.patches.write().unwrap();
        for (key, tx) in retired {
            if let Some(entries) = map.get_mut(key) {
                entries.retain(|e| e.tx_id > *tx);
                if entries.is_empty() {
                    map.remove(key);
                }
            }
        }
    }

    /// Reclaim the WAL after a publication.
    pub(crate) fn trim(&self) {
        if let Some(mut wal) = self.lock_wal() {
            self.reclaim(&mut wal);
        }
    }

    /// The pending changes under these keys and all those linked to them by a
    /// call, since one call can change rows under several keys. They must
    /// reach the files together: other programs do not read the log, and
    /// would find only a part of the call.
    pub(crate) fn linked(&self, table: &str, keys: &[ChunkKey]) -> PatchMap {
        let map = self.patches.read().unwrap();
        let mut queue: Vec<_> = keys.iter().filter(|key| map.contains_key(*key)).collect();
        let mut linked = PatchMap::new();
        if queue.is_empty() {
            return linked;
        }
        let prefix = format!("patch:{table}:");
        let hot = crate::api::database::hot_buffer_key(table);
        let mut calls: HashMap<u64, Vec<&ChunkKey>> = HashMap::new();
        for (key, entries) in &*map {
            if table_key(key, prefix.as_bytes(), &hot) {
                for entry in entries {
                    calls.entry(entry.tx_id).or_default().push(key);
                }
            }
        }
        while let Some(key) = queue.pop() {
            if linked.contains_key(key) {
                continue;
            }
            let entries = &map[key];
            for entry in entries {
                queue.extend(calls.remove(&entry.tx_id).unwrap_or_default());
            }
            linked.insert(key.clone(), entries.clone());
        }
        linked
    }

    /// Every pending change of one table.
    pub(crate) fn snapshot(&self, table: &str) -> PatchMap {
        let prefix = format!("patch:{table}:");
        let hot = crate::api::database::hot_buffer_key(table);
        self.patches
            .read()
            .unwrap()
            .iter()
            .filter(|(k, _)| table_key(k, prefix.as_bytes(), &hot))
            .map(|(k, entries)| (k.clone(), entries.clone()))
            .collect()
    }

    pub(crate) fn table_counts(&self, table: &str) -> (usize, usize) {
        let prefix = format!("patch:{table}:");
        let hot = crate::api::database::hot_buffer_key(table);
        self.patches
            .read()
            .unwrap()
            .iter()
            .filter(|(k, _)| table_key(k, prefix.as_bytes(), &hot))
            .fold((0, 0), |(sum, max), (_, entries)| {
                (sum + entries.len(), max.max(entries.len()))
            })
    }

    pub fn get_patches(&self, chunk_key: &[u8]) -> Vec<PatchEntry> {
        let map = self.patches.read().unwrap();
        map.get(chunk_key).cloned().unwrap_or_default()
    }

    pub fn get_patches_up_to(&self, chunk_key: &[u8], max_tx_id: u64) -> Vec<PatchEntry> {
        let map = self.patches.read().unwrap();
        map.get(chunk_key)
            .map(|entries| {
                entries
                    .iter()
                    .filter(|e| e.tx_id <= max_tx_id)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn get_patches_after(&self, chunk_key: &[u8], after_tx_id: u64) -> Vec<PatchEntry> {
        let map = self.patches.read().unwrap();
        map.get(chunk_key)
            .map(|entries| {
                entries
                    .iter()
                    .filter(|e| e.tx_id > after_tx_id)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Get patches with tx_id in (after_tx, up_to_tx] — used for stale cache delta
    pub fn get_patches_between(
        &self,
        chunk_key: &[u8],
        after_tx: u64,
        up_to_tx: u64,
    ) -> Vec<PatchEntry> {
        let map = self.patches.read().unwrap();
        map.get(chunk_key)
            .map(|entries| {
                entries
                    .iter()
                    .filter(|e| e.tx_id > after_tx && e.tx_id <= up_to_tx)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn has_patches(&self, chunk_key: &[u8]) -> bool {
        let map = self.patches.read().unwrap();
        map.get(chunk_key).is_some_and(|v| !v.is_empty())
    }

    pub fn max_tx_id(&self, chunk_key: &[u8]) -> Option<u64> {
        let map = self.patches.read().unwrap();
        map.get(chunk_key)
            .and_then(|entries| entries.iter().map(|e| e.tx_id).max())
    }

    pub fn clear_patches(&self, chunk_key: &[u8]) -> crate::Result<()> {
        self.drain(chunk_key).map(|_| ())
    }

    /// Remove and return the patches only after the clear is durable.
    pub fn drain(&self, chunk_key: &[u8]) -> crate::Result<Vec<PatchEntry>> {
        let mut wal = self.lock_wal();
        if !self.has_patches(chunk_key) {
            return Ok(vec![]);
        }
        if let Some(wal) = &mut wal {
            wal.append_clear(chunk_key)?;
        }
        let removed = self.patches.write().unwrap().remove(chunk_key);
        if let Some(wal) = &mut wal {
            self.reclaim(wal);
        }
        Ok(removed.unwrap_or_default())
    }

    pub fn clear_patches_up_to(&self, chunk_key: &[u8], max_tx: u64) -> crate::Result<()> {
        let mut wal = self.lock_wal();
        if !self.has_patches(chunk_key) {
            return Ok(());
        }
        if let Some(wal) = &mut wal {
            wal.append_clear_up_to(chunk_key, max_tx)?;
        }
        self.retire(&[(chunk_key.to_vec(), max_tx)]);
        if let Some(wal) = &mut wal {
            self.reclaim(wal);
        }
        Ok(())
    }

    pub(crate) fn newest_tx(&self) -> Option<u64> {
        let map = self.patches.read().unwrap();
        map.values().flatten().map(|entry| entry.tx_id).max()
    }

    pub fn dirty_chunks(&self) -> Vec<ChunkKey> {
        let map = self.patches.read().unwrap();
        map.keys().cloned().collect()
    }

    pub fn total_entries(&self) -> usize {
        let map = self.patches.read().unwrap();
        map.values().map(|v| v.len()).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, UInt64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    fn make_test_batch(row_ids: Vec<u64>, values: Vec<i64>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("__row_id", DataType::UInt64, false),
            Field::new("value", DataType::Int64, false),
        ]));
        RecordBatch::try_new(schema, vec![
            Arc::new(UInt64Array::from(row_ids)),
            Arc::new(Int64Array::from(values)),
        ]).unwrap()
    }

    #[test]
    fn test_empty_log() {
        let log = PatchLog::new();
        assert!(!log.has_patches(b"chunk_1"));
        assert!(log.get_patches(b"chunk_1").is_empty());
        assert!(log.dirty_chunks().is_empty());
        assert_eq!(log.total_entries(), 0);
        assert_eq!(log.max_tx_id(b"chunk_1"), None);
    }

    #[test]
    fn test_record_insert() {
        let log = PatchLog::new();
        let batch = make_test_batch(vec![1, 2], vec![10, 20]);
        log.record(b"chunk_1", 1, PatchOp::Insert(batch)).unwrap();
        assert!(log.has_patches(b"chunk_1"));
        let patches = log.get_patches(b"chunk_1");
        assert_eq!(patches.len(), 1);
        assert!(matches!(patches[0].op, PatchOp::Insert(_)));
        assert_eq!(patches[0].tx_id, 1);
        assert_eq!(log.max_tx_id(b"chunk_1"), Some(1));
    }

    #[test]
    fn test_record_update() {
        let log = PatchLog::new();
        let batch = make_test_batch(vec![1], vec![999]);
        log.record(b"chunk_1", 2, PatchOp::Update(batch)).unwrap();
        let patches = log.get_patches(b"chunk_1");
        assert_eq!(patches.len(), 1);
        assert!(matches!(patches[0].op, PatchOp::Update(_)));
    }

    #[test]
    fn test_record_delete() {
        let log = PatchLog::new();
        log.record(b"chunk_1", 3, PatchOp::Delete(vec![5, 10])).unwrap();
        let patches = log.get_patches(b"chunk_1");
        assert_eq!(patches.len(), 1);
        assert!(matches!(patches[0].op, PatchOp::Delete(ref ids) if ids == &vec![5, 10]));
    }

    #[test]
    fn test_mixed_ops_ordered() {
        let log = PatchLog::new();
        let batch1 = make_test_batch(vec![1], vec![10]);
        let batch2 = make_test_batch(vec![1], vec![99]);
        log.record(b"c1", 3, PatchOp::Delete(vec![5])).unwrap();
        log.record(b"c1", 1, PatchOp::Insert(batch1)).unwrap();
        log.record(b"c1", 2, PatchOp::Update(batch2)).unwrap();
        let patches = log.get_patches(b"c1");
        assert_eq!(patches.len(), 3);
        assert_eq!(patches[0].tx_id, 1);
        assert_eq!(patches[1].tx_id, 2);
        assert_eq!(patches[2].tx_id, 3);
        assert_eq!(log.max_tx_id(b"c1"), Some(3));
    }

    #[test]
    fn test_get_patches_up_to() {
        let log = PatchLog::new();
        let b1 = make_test_batch(vec![1], vec![10]);
        let b2 = make_test_batch(vec![1], vec![20]);
        log.record(b"c1", 1, PatchOp::Insert(b1)).unwrap();
        log.record(b"c1", 5, PatchOp::Update(b2)).unwrap();
        log.record(b"c1", 10, PatchOp::Delete(vec![1])).unwrap();
        let patches = log.get_patches_up_to(b"c1", 5);
        assert_eq!(patches.len(), 2);
        assert_eq!(patches[0].tx_id, 1);
        assert_eq!(patches[1].tx_id, 5);
    }

    #[test]
    fn test_separate_chunks() {
        let log = PatchLog::new();
        log.record(b"c1", 1, PatchOp::Delete(vec![1])).unwrap();
        log.record(b"c2", 2, PatchOp::Delete(vec![2])).unwrap();
        assert_eq!(log.get_patches(b"c1").len(), 1);
        assert_eq!(log.get_patches(b"c2").len(), 1);
        assert_eq!(log.dirty_chunks().len(), 2);
        assert_eq!(log.total_entries(), 2);
    }

    #[test]
    fn test_clear_patches() {
        let log = PatchLog::new();
        log.record(b"c1", 1, PatchOp::Delete(vec![1])).unwrap();
        log.record(b"c2", 2, PatchOp::Delete(vec![2])).unwrap();
        log.record(b"c2", 5, PatchOp::Delete(vec![3])).unwrap();

        log.clear_patches(b"c1").unwrap();
        assert!(!log.has_patches(b"c1"));
        assert!(log.has_patches(b"c2"));
        assert_eq!(log.max_tx_id(b"c1"), None);

        // clear_patches_up_to
        log.clear_patches_up_to(b"c2", 2).unwrap();
        let patches = log.get_patches(b"c2");
        assert_eq!(patches.len(), 1);
        assert_eq!(patches[0].tx_id, 5);
    }

    /// Shortening the file is only maintenance. The changes were already
    /// removed, so an error would hide them from the caller for good.
    #[test]
    fn a_log_that_cannot_be_shortened_still_removes_and_records() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("patches.wal");
        let log = PatchLog::with_wal(&path).unwrap();
        log.record(b"c1", 1, PatchOp::Delete(vec![7])).unwrap();
        // The new file starts with this name.
        let obstacle = dir.path().join("patches.wal.tmp");
        std::fs::create_dir(&obstacle).unwrap();
        assert!(log.checkpoint().is_err());
        let removed = log.drain(b"c1").unwrap();
        assert!(matches!(&removed[0].op, PatchOp::Delete(ids) if ids == &[7]));
        log.record(b"c2", 2, PatchOp::Delete(vec![8])).unwrap();
        log.clear_patches_up_to(b"c2", 2).unwrap();
        log.record(b"c3", 3, PatchOp::Delete(vec![9])).unwrap();
        drop(log);
        std::fs::remove_dir(&obstacle).unwrap();
        let log = PatchLog::with_wal(&path).unwrap();
        assert_eq!(log.dirty_chunks(), [b"c3"]);
    }

    fn assert_same_entries(a: &[PatchEntry], b: &[PatchEntry]) {
        assert_eq!(a.len(), b.len());
        for (x, y) in a.iter().zip(b) {
            assert_eq!(x.tx_id, y.tx_id);
            match (&x.op, &y.op) {
                (PatchOp::Delete(i), PatchOp::Delete(j)) => assert_eq!(i, j),
                (PatchOp::Update(p), PatchOp::Update(q))
                | (PatchOp::Insert(p), PatchOp::Insert(q)) => assert_eq!(p, q),
                _ => panic!("op kind mismatch"),
            }
        }
    }

    #[test]
    fn test_wal_replay_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("patches.wal");

        let log = PatchLog::with_wal(&wal_path).unwrap();
        log.record(b"c1", 1, PatchOp::Update(make_test_batch(vec![1], vec![10]))).unwrap();
        log.record(b"c1", 2, PatchOp::Delete(vec![7, 9])).unwrap();
        log.record(b"c2", 3, PatchOp::Insert(make_test_batch(vec![4], vec![40]))).unwrap();
        let before_c1 = log.get_patches(b"c1");
        let before_c2 = log.get_patches(b"c2");
        drop(log);

        let reopened = PatchLog::with_wal(&wal_path).unwrap();
        assert_same_entries(&reopened.get_patches(b"c1"), &before_c1);
        assert_same_entries(&reopened.get_patches(b"c2"), &before_c2);
        assert_eq!(reopened.total_entries(), 3);
    }

    #[test]
    fn test_wal_replays_clears() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("patches.wal");

        let log = PatchLog::with_wal(&wal_path).unwrap();
        log.record(b"c1", 1, PatchOp::Delete(vec![1])).unwrap();
        log.record(b"c1", 5, PatchOp::Delete(vec![2])).unwrap();
        log.record(b"c2", 2, PatchOp::Delete(vec![3])).unwrap();
        log.clear_patches_up_to(b"c1", 1).unwrap();
        log.clear_patches(b"c2").unwrap();
        drop(log);

        let reopened = PatchLog::with_wal(&wal_path).unwrap();
        let c1 = reopened.get_patches(b"c1");
        assert_eq!(c1.len(), 1);
        assert_eq!(c1[0].tx_id, 5);
        assert!(!reopened.has_patches(b"c2"));
    }

    #[test]
    fn test_wal_truncates_when_emptied_and_survives_corrupt_tail() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("patches.wal");

        let log = PatchLog::with_wal(&wal_path).unwrap();
        log.record(b"c1", 1, PatchOp::Delete(vec![1])).unwrap();
        log.clear_patches(b"c1").unwrap();
        assert_eq!(
            std::fs::metadata(&wal_path).unwrap().len(), 0,
            "WAL must be truncated once the log is empty"
        );

        // Simulate a crash-truncated tail: valid record + garbage suffix.
        log.record(b"c1", 2, PatchOp::Delete(vec![9])).unwrap();
        drop(log);
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new().append(true).open(&wal_path).unwrap();
        f.write_all(&[42u8, 7, 0, 99]).unwrap();
        drop(f);

        let reopened = PatchLog::with_wal(&wal_path).unwrap();
        let c1 = reopened.get_patches(b"c1");
        assert_eq!(c1.len(), 1, "records before the corrupt tail must survive");
        assert_eq!(c1[0].tx_id, 2);
    }
}
