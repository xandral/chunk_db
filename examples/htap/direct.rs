//! In-memory HTAP experiment. A snapshot pins one immutable directory.
//! Only the directory and touched rectangles are copied on commit.
use std::sync::{Arc, Mutex, RwLock};

const SENSORS: usize = 17;
const HEIGHT: usize = 8;
const GROUPS: usize = SENSORS.div_ceil(HEIGHT);
const WIDTH: usize = 256;
const SLOTS: usize = HEIGHT * WIDTH;
const FANOUT: usize = 4;
// Two bytes for a sparse offset. The dense form adds one presence bit per cell.
const DENSE_AT: usize = (8 * SLOTS + SLOTS / 8) / 10;

#[derive(Clone, Default)]
struct Sparse {
    keys: Vec<u16>,
    values: Vec<i64>,
}

impl Sparse {
    fn put(&mut self, slot: usize, value: i64) {
        let k = slot as u16;
        if self.keys.last().is_none_or(|&last| last < k) {
            self.keys.push(k);
            self.values.push(value);
        } else {
            match self.keys.binary_search(&k) {
                Ok(i) => self.values[i] = value,
                Err(i) => {
                    self.keys.insert(i, k);
                    self.values.insert(i, value);
                }
            }
        }
    }

    fn get(&self, slot: usize) -> Option<i64> {
        self.keys
            .binary_search(&(slot as u16))
            .ok()
            .map(|i| self.values[i])
    }

    fn sum(&self, lo: usize, hi: usize) -> i64 {
        let start = self.keys.partition_point(|&k| (k as usize) < lo);
        let end = self.keys.partition_point(|&k| (k as usize) < hi);
        self.values[start..end].iter().sum()
    }
}

#[derive(Clone)]
enum Leaf {
    Sparse(Sparse),
    Dense {
        mask: Box<[u64; SLOTS / 64]>,
        values: Box<[i64; SLOTS]>,
    },
}

impl Leaf {
    fn empty() -> Self {
        Self::Sparse(Sparse::default())
    }

    fn put(&mut self, slot: usize, value: i64) {
        match self {
            Self::Sparse(s) => {
                s.put(slot, value);
                if s.keys.len() >= DENSE_AT {
                    let mut mask = Box::new([0; SLOTS / 64]);
                    let mut values = Box::new([0; SLOTS]);
                    for (&k, &v) in s.keys.iter().zip(&s.values) {
                        values[k as usize] = v;
                        mask[k as usize / 64] |= 1 << (k % 64);
                    }
                    *self = Self::Dense { mask, values };
                }
            }
            Self::Dense { mask, values } => {
                mask[slot / 64] |= 1 << (slot % 64);
                values[slot] = value;
            }
        }
    }

    fn get(&self, slot: usize) -> Option<i64> {
        match self {
            Self::Sparse(s) => s.get(slot),
            Self::Dense { mask, values } => {
                (mask[slot / 64] & (1 << (slot % 64)) != 0).then(|| values[slot])
            }
        }
    }

    fn sum(&self, lo: usize, hi: usize) -> i64 {
        match self {
            Self::Sparse(s) => s.sum(lo, hi),
            // Dense holes are zeroed. Point reads still test the mask.
            Self::Dense { values, .. } => values[lo..hi].iter().sum(),
        }
    }
}

#[derive(Clone)]
enum Tile {
    Fixed(Leaf),
    Wide(Sparse),
    Split([Arc<Leaf>; FANOUT]),
}

impl Tile {
    fn put(&mut self, slot: usize, value: i64) {
        match self {
            Self::Fixed(leaf) => leaf.put(slot, value),
            Self::Wide(s) => {
                s.put(slot, value);
                if s.keys.len() > SLOTS {
                    let mut children: [Leaf; FANOUT] = std::array::from_fn(|_| Leaf::empty());
                    for (&k, &v) in s.keys.iter().zip(&s.values) {
                        let i = k as usize;
                        children[i / SLOTS].put(i % SLOTS, v);
                    }
                    *self = Self::Split(children.map(Arc::new));
                }
            }
            Self::Split(children) => {
                Arc::make_mut(&mut children[slot / SLOTS]).put(slot % SLOTS, value)
            }
        }
    }

    fn sum(&self, lo: usize, hi: usize) -> i64 {
        match self {
            Self::Fixed(leaf) => leaf.sum(lo, hi),
            Self::Wide(s) => s.sum(lo, hi),
            Self::Split(children) => (lo / SLOTS..hi.div_ceil(SLOTS))
                .map(|i| {
                    let base = i * SLOTS;
                    children[i].sum(lo.saturating_sub(base), (hi - base).min(SLOTS))
                })
                .sum(),
        }
    }
}

#[derive(Clone)]
struct Directory {
    width: usize,
    ticks: usize,
    tiles: Vec<Arc<Tile>>,
}

impl Directory {
    // All slots for a tick are contiguous, so an all-sensor sum visits slices.
    fn address(&self, sensor: usize, tick: usize) -> (usize, usize) {
        (
            (tick / self.width) * GROUPS + sensor / HEIGHT,
            (tick % self.width) * HEIGHT + sensor % HEIGHT,
        )
    }
}

pub struct Grid {
    writer: Mutex<()>,
    root: RwLock<Arc<Directory>>,
}

pub struct Snapshot(Arc<Directory>);

impl Grid {
    pub fn new(ticks: usize, adaptive: bool) -> Self {
        let (width, empty) = if adaptive {
            (WIDTH * FANOUT, Tile::Wide(Sparse::default()))
        } else {
            (WIDTH, Tile::Fixed(Leaf::empty()))
        };
        Self::with_shape(ticks, width, empty)
    }

    // Same directory size as the adaptive model, but every parent starts
    // subdivided. This controls for the cost of copying the directory.
    pub fn grouped(ticks: usize) -> Self {
        let empty = Tile::Split(std::array::from_fn(|_| Arc::new(Leaf::empty())));
        Self::with_shape(ticks, WIDTH * FANOUT, empty)
    }

    fn with_shape(ticks: usize, width: usize, empty: Tile) -> Self {
        // Empty tiles are shared until the first write through Arc::make_mut.
        let empty = Arc::new(empty);
        let tiles = vec![empty; ticks.div_ceil(width) * GROUPS];
        Self {
            writer: Mutex::new(()),
            root: RwLock::new(Arc::new(Directory {
                width,
                ticks,
                tiles,
            })),
        }
    }

    pub fn snapshot(&self) -> Snapshot {
        Snapshot(self.root.read().unwrap().clone())
    }

    /// Last change to a coordinate wins. Publish the entire batch in one swap.
    pub fn commit(&self, changes: &[(usize, usize, i64)]) {
        let _writer = self.writer.lock().unwrap();
        let mut next = (*self.snapshot().0).clone();
        for &(sensor, tick, value) in changes {
            assert!(sensor < SENSORS && tick < next.ticks);
            let (id, slot) = next.address(sensor, tick);
            Arc::make_mut(&mut next.tiles[id]).put(slot, value);
        }
        let next = Arc::new(next);
        // Release the old directory after dropping the publication lock.
        let old = std::mem::replace(&mut *self.root.write().unwrap(), next);
        drop(old);
    }
}

impl Snapshot {
    pub(super) fn tile_index(&self, sensor: usize, tick: usize) -> usize {
        self.0.address(sensor, tick).0
    }

    pub fn get(&self, sensor: usize, tick: usize) -> Option<i64> {
        if sensor >= SENSORS || tick >= self.0.ticks {
            return None;
        }
        let (id, slot) = self.0.address(sensor, tick);
        match self.0.tiles[id].as_ref() {
            Tile::Fixed(leaf) => leaf.get(slot),
            Tile::Wide(s) => s.get(slot),
            Tile::Split(children) => children[slot / SLOTS].get(slot % SLOTS),
        }
    }

    /// SUM over all sensors for the half-open interval [lo, hi).
    pub fn sum(&self, lo: usize, hi: usize) -> i64 {
        assert!(lo <= hi && hi <= self.0.ticks);
        let width = self.0.width;
        let mut total = 0;
        for bin in lo / width..hi.div_ceil(width) {
            let base = bin * width;
            let a = lo.saturating_sub(base) * HEIGHT;
            let b = (hi - base).min(width) * HEIGHT;
            for tile in &self.0.tiles[bin * GROUPS..(bin + 1) * GROUPS] {
                total += tile.sum(a, b);
            }
        }
        total
    }

    /// Nonempty leaves, split parents, dense leaves.
    pub fn stats(&self) -> (usize, usize, usize) {
        let (mut count, mut splits, mut dense) = (0, 0, 0);
        for tile in &self.0.tiles {
            let mut visit = |leaf: &Leaf| match leaf {
                Leaf::Dense { .. } => {
                    count += 1;
                    dense += 1;
                }
                Leaf::Sparse(s) => count += usize::from(!s.keys.is_empty()),
            };
            match tile.as_ref() {
                Tile::Wide(s) => count += usize::from(!s.keys.is_empty()),
                Tile::Fixed(leaf) => visit(leaf),
                Tile::Split(c) => {
                    splits += 1;
                    for leaf in c {
                        visit(leaf);
                    }
                }
            }
        }
        (count, splits, dense)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_counts_unique_slots_and_preserves_a_pinned_parent() {
        let grid = Grid::new(1024, true);
        let full: Vec<_> = (0..SLOTS)
            .map(|i| (i % HEIGHT, i / HEIGHT, i as i64))
            .collect();
        grid.commit(&full);
        grid.commit(&[(0, 0, 9), (0, 0, 0)]);
        let old = grid.snapshot();
        assert_eq!(old.stats(), (1, 0, 0));
        grid.commit(&[(2, 256, -2), (7, 255, 42)]);
        let new = grid.snapshot();
        assert_eq!(new.stats(), (2, 1, 1));
        assert_eq!(old.get(2, 256), None);
        assert_eq!(new.get(0, 0), Some(0));
        assert_eq!(new.get(2, 256), Some(-2));
        assert_eq!(new.get(7, 255), Some(42));
        assert_eq!(old.get(7, 255), Some(2047));
        assert_eq!(new.sum(0, 1024), old.sum(0, 1024) - 2047 + 42 - 2);
    }

    #[test]
    fn both_grids_match_reference_across_boundaries_and_partial_tiles() {
        for adaptive in [false, true] {
            let ticks = 2051;
            let grid = Grid::new(ticks, adaptive);
            let mut truth = vec![None; ticks * SENSORS];
            for pass in 0..3 {
                let mut writes = Vec::new();
                for tick in 0..ticks {
                    for sensor in 0..SENSORS {
                        let i = tick * SENSORS + sensor;
                        if (pass == 0 && sensor < 7 && tick % 25 != 0) || (i + pass) % 67 == 0 {
                            let value = (i % 21) as i64 - 10 + pass as i64;
                            writes.push((sensor, tick, value));
                            truth[i] = Some(value);
                        }
                    }
                }
                if pass == 1 {
                    writes.reverse();
                }
                grid.commit(&writes);
                let snap = grid.snapshot();
                for (i, &v) in truth.iter().enumerate() {
                    assert_eq!(snap.get(i % SENSORS, i / SENSORS), v);
                }
                assert_eq!(snap.get(17, 0), None);
                assert_eq!(snap.get(0, ticks), None);
                for lo in [0, 1, 255, 256, 257, 1023, 1024, 1025, 2048, ticks] {
                    for len in [0, 1, 2, 255, 256, 1024, ticks] {
                        let hi = (lo + len).min(ticks);
                        assert_eq!(
                            snap.sum(lo, hi),
                            truth[lo * SENSORS..hi * SENSORS]
                                .iter()
                                .flatten()
                                .sum::<i64>()
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn paired_updates_are_visible_together() {
        for adaptive in [false, true] {
            let grid = Grid::new(2048, adaptive);
            grid.commit(&[(0, 0, 0), (16, 2047, 0)]);
            let before = grid.snapshot();
            let barrier = std::sync::Barrier::new(2);
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    barrier.wait();
                    for i in 1..=1000 {
                        grid.commit(&[(0, 0, i), (16, 2047, -i)]);
                    }
                });
                barrier.wait();
                for _ in 0..1000 {
                    let snapshot = grid.snapshot();
                    assert_eq!(snapshot.sum(0, 2048), 0);
                    assert_eq!(
                        snapshot.get(0, 0).unwrap(),
                        -snapshot.get(16, 2047).unwrap()
                    );
                }
            });
            assert_eq!(before.get(0, 0), Some(0));
            assert_eq!(grid.snapshot().get(0, 0), Some(1000));
        }
    }
}
