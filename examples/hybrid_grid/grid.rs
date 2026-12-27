//! A bounded sensor × tick domain. Every cell holds at most one i64.
//! The block address and slot never change when the encoding changes.
use std::collections::BTreeMap;

#[path = "ranked.rs"]
mod ranked;
use ranked::Ranked;

pub const HEIGHT: usize = 16;
pub const WIDTH: usize = 256;
pub const SLOTS: usize = HEIGHT * WIDTH;
pub const TICKS: usize = 16 * WIDTH;
const PROMOTE: usize = SLOTS * 3 / 4;
const DEMOTE: usize = SLOTS / 2;

#[derive(Clone, Copy, Debug)]
pub struct Point {
    pub sensor: usize,
    pub tick: usize,
}

impl Point {
    fn address(self) -> (usize, u16) {
        let block = (self.sensor / HEIGHT) * (TICKS / WIDTH) + self.tick / WIDTH;
        let slot = (self.sensor % HEIGHT) * WIDTH + self.tick % WIDTH;
        (block, slot as u16)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Layout {
    Dense,
    Tree,
    Hybrid,
    IndexedHybrid,
    Sorted,
    HybridSorted,
    Ranked,
}

impl Layout {
    pub const ALL: [Self; 7] = [
        Self::Dense,
        Self::Tree,
        Self::Hybrid,
        Self::IndexedHybrid,
        Self::Sorted,
        Self::HybridSorted,
        Self::Ranked,
    ];

    fn use_dense(self, count: usize, was_dense: bool) -> bool {
        match self {
            Self::Dense => true,
            Self::Tree | Self::Sorted | Self::Ranked => false,
            _ if was_dense => count > DEMOTE,
            _ => count >= PROMOTE,
        }
    }
}

struct Dense {
    values: Box<[i64]>,
    present: Box<[u64]>,
    count: usize,
}

impl Dense {
    fn empty() -> Self {
        Self {
            values: vec![0; SLOTS].into_boxed_slice(),
            present: vec![0; SLOTS / 64].into_boxed_slice(),
            count: 0,
        }
    }

    fn has(&self, i: usize) -> bool {
        self.present[i / 64] & (1 << (i % 64)) != 0
    }

    fn set(&mut self, i: usize, value: Option<i64>) {
        let bit = 1 << (i % 64);
        if let Some(value) = value {
            self.count += usize::from(!self.has(i));
            self.present[i / 64] |= bit;
            self.values[i] = value;
        } else {
            self.count -= usize::from(self.has(i));
            self.present[i / 64] &= !bit;
            self.values[i] = 0; // SUM can include holes. A stored zero still has its bit set.
        }
    }
}

enum Block {
    Empty,
    Dense(Dense),
    Tree(BTreeMap<u16, i64>),
    Ranked(Ranked),
    Sorted { offsets: Vec<u16>, values: Vec<i64> },
}

impl Block {
    // All layouts bulk-load the same unique, sorted slots.
    fn build(layout: Layout, entries: &[(u16, i64)]) -> Self {
        if entries.is_empty() {
            return Self::Empty;
        }
        if layout.use_dense(entries.len(), false) {
            let mut dense = Dense::empty();
            for &(slot, value) in entries {
                dense.set(slot as usize, Some(value));
            }
            Self::Dense(dense)
        } else if layout == Layout::Ranked {
            Self::Ranked(Ranked::build(entries))
        } else if matches!(layout, Layout::Sorted | Layout::HybridSorted) {
            let (offsets, values) = entries.iter().copied().unzip();
            Self::Sorted { offsets, values }
        } else {
            Self::Tree(entries.iter().copied().collect())
        }
    }

    fn get(&self, slot: u16) -> Option<i64> {
        match self {
            Self::Empty => None,
            Self::Dense(d) => d.has(slot as usize).then(|| d.values[slot as usize]),
            Self::Tree(t) => t.get(&slot).copied(),
            Self::Ranked(r) => r.get(slot),
            Self::Sorted { offsets, values } => {
                offsets.binary_search(&slot).ok().map(|i| values[i])
            }
        }
    }

    fn increment(&mut self, slot: u16) {
        let value = match self {
            Self::Empty => None,
            Self::Dense(d) => d.has(slot as usize).then(|| &mut d.values[slot as usize]),
            Self::Tree(t) => t.get_mut(&slot),
            Self::Ranked(r) => r.get_mut(slot),
            Self::Sorted { offsets, values } => {
                offsets.binary_search(&slot).ok().map(|i| &mut values[i])
            }
        };
        *value.expect("update must hit an existing coordinate") += 1;
    }

    fn sum(&self) -> i64 {
        match self {
            Self::Empty => 0,
            Self::Dense(d) => d.values.iter().sum(),
            Self::Tree(t) => t.values().sum(),
            Self::Ranked(r) => r.sum(),
            Self::Sorted { values, .. } => values.iter().sum(),
        }
    }

    fn range_sum(&self, lo: u16, hi: u16) -> i64 {
        match self {
            Self::Empty => 0,
            Self::Dense(d) => d.values[lo as usize..hi as usize].iter().sum(),
            Self::Tree(t) => t.range(lo..hi).map(|(_, v)| *v).sum(),
            Self::Ranked(r) => r.range_sum(lo, hi),
            Self::Sorted { offsets, values } => {
                let left = offsets.partition_point(|&x| x < lo);
                let right = offsets.partition_point(|&x| x < hi);
                values[left..right].iter().sum()
            }
        }
    }

    fn change(&mut self, layout: Layout, slot: u16, value: Option<i64>) {
        match self {
            Self::Empty => {
                if let Some(v) = value {
                    *self = Self::build(layout, &[(slot, v)]);
                }
            }
            Self::Tree(tree) => {
                if let Some(v) = value {
                    tree.insert(slot, v);
                } else {
                    tree.remove(&slot);
                }
            }
            Self::Dense(d) => d.set(slot as usize, value),
            Self::Ranked(r) => r.change(slot, value),
            Self::Sorted { offsets, values } => match (offsets.binary_search(&slot), value) {
                (Ok(i), Some(v)) => values[i] = v,
                (Ok(i), None) => {
                    offsets.remove(i);
                    values.remove(i);
                }
                (Err(i), Some(v)) => {
                    offsets.insert(i, slot);
                    values.insert(i, v);
                }
                (Err(_), None) => {}
            },
        }
    }

    fn rebalance(&mut self, layout: Layout) -> bool {
        let n = match self {
            Self::Empty => return false,
            Self::Dense(d) => d.count,
            Self::Tree(t) => t.len(),
            Self::Ranked(r) => r.len(),
            Self::Sorted { offsets, .. } => offsets.len(),
        };
        let dense = matches!(self, Self::Dense(_));
        if n == 0 {
            *self = Self::Empty;
        } else if dense == layout.use_dense(n, dense) {
            return false;
        } else {
            *self = match self {
                Self::Dense(d) => {
                    let mut entries = Vec::with_capacity(n);
                    for i in 0..SLOTS {
                        if d.has(i) {
                            entries.push((i as u16, d.values[i]));
                        }
                    }
                    Self::build(layout, &entries)
                }
                Self::Tree(t) => {
                    let mut d = Dense::empty();
                    for (&s, &value) in t.iter() {
                        d.set(s as usize, Some(value));
                    }
                    Self::Dense(d)
                }
                Self::Sorted { offsets, values } => {
                    let mut d = Dense::empty();
                    for (&s, &v) in offsets.iter().zip(values.iter()) {
                        d.set(s as usize, Some(v));
                    }
                    Self::Dense(d)
                }
                Self::Empty | Self::Ranked(_) => unreachable!(),
            };
        }
        true
    }
}

enum Directory {
    Direct(Vec<Block>),
    Indexed(BTreeMap<usize, Block>),
}

pub struct Grid(Directory);

impl Grid {
    pub fn build(layout: Layout, blocks: &[Vec<(u16, i64)>]) -> Self {
        let entries = blocks.iter().map(|b| Block::build(layout, b));
        if layout == Layout::IndexedHybrid {
            Self(Directory::Indexed(
                entries
                    .enumerate()
                    .filter(|(_, b)| !matches!(b, Block::Empty))
                    .collect(),
            ))
        } else {
            Self(Directory::Direct(entries.collect()))
        }
    }

    fn block(&self, id: usize) -> &Block {
        match &self.0 {
            Directory::Direct(v) => &v[id],
            Directory::Indexed(t) => t.get(&id).unwrap_or(&Block::Empty),
        }
    }

    pub fn dense_count(&self) -> usize {
        let is_dense = |b: &&Block| matches!(b, Block::Dense(_));
        match &self.0 {
            Directory::Direct(v) => v.iter().filter(is_dense).count(),
            Directory::Indexed(t) => t.values().filter(is_dense).count(),
        }
    }

    pub fn get(&self, point: Point) -> Option<i64> {
        let (id, slot) = point.address();
        self.block(id).get(slot)
    }

    pub fn increment(&mut self, point: Point) {
        let (id, slot) = point.address();
        match &mut self.0 {
            Directory::Direct(v) => v[id].increment(slot),
            Directory::Indexed(t) => t.get_mut(&id).unwrap().increment(slot),
        }
    }

    pub fn sum(&self) -> i64 {
        match &self.0 {
            Directory::Direct(v) => v.iter().map(Block::sum).sum(),
            Directory::Indexed(t) => t.values().map(Block::sum).sum(),
        }
    }

    pub fn window_sum(&self, mut point: Point, length: usize) -> i64 {
        let end = point.tick + length;
        let mut sum = 0;
        while point.tick < end {
            let (id, slot) = point.address();
            let n = (end - point.tick).min(WIDTH - point.tick % WIDTH);
            sum += self.block(id).range_sum(slot, slot + n as u16);
            point.tick += n;
        }
        sum
    }
}

#[path = "transitions.rs"]
mod transitions;
pub use transitions::measure_transitions;

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
