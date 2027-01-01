use arrow::record_batch::RecordBatch;
use std::collections::HashMap;
use std::sync::Mutex;

struct CacheEntry {
    batch: RecordBatch,
    /// What the batch was built from: file versions and pending changes.
    source: Vec<u64>,
    bytes: usize,
    last_used: u64,
}

#[derive(Default)]
struct CacheState {
    entries: HashMap<Vec<u8>, CacheEntry>,
    bytes: usize,
    clock: u64,
}

/// Decoded rows shared by queries and writers. A reader on an older snapshot
/// can store its batch after a newer one was published, so an entry is valid
/// only for the exact source that it declares. Both limits evict the least
/// recently used entries.
pub struct ChunkCache {
    state: Mutex<CacheState>,
    max_entries: usize,
    max_bytes: usize,
}

impl ChunkCache {
    /// Skip optional key verification when the IDs alone cannot fit in cache.
    pub(crate) fn can_hold_ids(&self, rows: i64) -> bool {
        self.max_entries > 0
            && usize::try_from(rows).is_ok_and(|n| n <= self.max_bytes / size_of::<u64>())
    }

    pub fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            state: Mutex::default(),
            max_entries,
            max_bytes,
        }
    }

    pub fn get(&self, key: &[u8], source: &[u64]) -> Option<RecordBatch> {
        let state = &mut *self.state.lock().unwrap();
        let entry = state.entries.get_mut(key).filter(|e| e.source == source)?;
        state.clock += 1;
        entry.last_used = state.clock;
        Some(entry.batch.clone())
    }

    pub fn put(&self, key: Vec<u8>, source: Vec<u64>, batch: RecordBatch) {
        let bytes = batch.get_array_memory_size();
        let state = &mut *self.state.lock().unwrap();
        state.remove(&key);
        if bytes > self.max_bytes || self.max_entries == 0 {
            return;
        }
        while state.entries.len() >= self.max_entries || state.bytes + bytes > self.max_bytes {
            let oldest = state.entries.iter().min_by_key(|(_, entry)| entry.last_used);
            let oldest = oldest.expect("limits exceeded without entries").0.clone();
            state.remove(&oldest);
        }
        state.clock += 1;
        state.bytes += bytes;
        let last_used = state.clock;
        state.entries.insert(key, CacheEntry { batch, source, bytes, last_used });
    }

    pub fn invalidate(&self, key: &[u8]) {
        self.state.lock().unwrap().remove(key);
    }

    pub fn clear(&self) {
        *self.state.lock().unwrap() = CacheState::default();
    }

    pub fn len(&self) -> usize {
        self.state.lock().unwrap().entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl CacheState {
    fn remove(&mut self, key: &[u8]) {
        if let Some(entry) = self.entries.remove(key) {
            self.bytes -= entry.bytes;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Int64Array};
    use std::sync::Arc;

    fn batch(rows: i64) -> RecordBatch {
        let values: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows));
        RecordBatch::try_from_iter([("v", values)]).unwrap()
    }

    fn key(n: u64) -> Vec<u8> {
        n.to_be_bytes().to_vec()
    }

    #[test]
    fn only_the_exact_source_matches() {
        let cache = ChunkCache::new(10, usize::MAX);
        assert!(cache.get(b"c", &[1, 5]).is_none());
        cache.put(b"c".to_vec(), vec![1, 5], batch(3));
        assert_eq!(cache.get(b"c", &[1, 5]).unwrap(), batch(3));
        for other in [&[1, 6][..], &[2, 5], &[1], &[1, 5, 0]] {
            assert!(cache.get(b"c", other).is_none(), "{other:?}");
        }
        cache.put(b"c".to_vec(), vec![2, 6], batch(4));
        assert!(cache.get(b"c", &[1, 5]).is_none());
        assert_eq!(cache.len(), 1);
        cache.invalidate(b"c");
        assert!(cache.is_empty());
    }

    #[test]
    fn both_limits_evict_the_least_recently_used() {
        let cache = ChunkCache::new(3, usize::MAX);
        for n in 0..3 {
            cache.put(key(n), vec![n], batch(1));
        }
        assert!(cache.get(&key(0), &[0]).is_some());
        cache.put(key(3), vec![3], batch(1));
        assert!(cache.get(&key(1), &[1]).is_none());
        for n in [0, 2, 3] {
            assert!(cache.get(&key(n), &[n]).is_some(), "{n}");
        }

        let size = batch(1000).get_array_memory_size();
        let cache = ChunkCache::new(100, 3 * size);
        for n in 0..50 {
            cache.put(key(n), vec![n], batch(1000));
            assert!(cache.state.lock().unwrap().bytes <= 3 * size);
        }
        assert_eq!(cache.len(), 3);
        // A batch over the limit is not stored, and evicts nothing.
        cache.put(key(99), vec![99], batch(4000));
        assert_eq!(cache.len(), 3);
        // Replacing an entry releases its previous size.
        for _ in 0..10 {
            cache.put(key(49), vec![49], batch(1000));
        }
        assert_eq!(cache.len(), 3);
        cache.clear();
        assert_eq!(cache.state.lock().unwrap().bytes, 0);
    }
}
