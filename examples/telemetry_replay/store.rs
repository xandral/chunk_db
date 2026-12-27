use super::ranked::Ranked;
use super::{Order, Sample, PAGES, SLOTS, WINDOW};
use std::io::Write;

// At most two expanded blocks. Decisions only see the stream so far.
const HOT_LIMIT: usize = 2;
const PROMOTE: usize = 64;
type Bits = Box<[u64; SLOTS / 64]>;

enum Block {
    Compact(Ranked),
    Dense { bits: Bits, values: Box<[i64]> },
}

// Streaming point reads consult the prefix only for a set bit. Initialize
// counts for new words as we reach them, including any skipped words needed
// for late inserts. We never use range_sum on an unfinished page.
fn append(b: &mut Ranked, end: usize, slot: usize, value: i64) {
    let word = slot / 64;
    let first = end.div_ceil(64);
    if first <= word {
        b.prefix[first..=word].fill(b.values.len() as u16);
    }
    b.bitmap[word] |= 1 << (slot % 64);
    b.values.push(value);
}

fn slots(bits: &[u64]) -> impl Iterator<Item = usize> + '_ {
    bits.iter().enumerate().flat_map(|(i, &word)| {
        let mut left = word;
        std::iter::from_fn(move || {
            if left == 0 {
                return None;
            }
            let bit = left.trailing_zeros() as usize;
            left &= left - 1;
            Some(i * 64 + bit)
        })
    })
}

impl Block {
    fn expand(&mut self) {
        let Self::Compact(b) = self else {
            unreachable!()
        };
        let mut values = vec![0; SLOTS].into_boxed_slice();
        for (i, &v) in slots(b.bitmap.as_slice()).zip(&b.values) {
            values[i] = v;
        }
        *self = Self::Dense {
            bits: b.bitmap.clone(),
            values,
        };
    }

    fn pack(&mut self) {
        let Self::Dense { bits, values } = self else {
            return;
        };
        let count = bits.iter().map(|w| w.count_ones() as usize).sum::<usize>();
        let mut compact = Vec::with_capacity(count.next_power_of_two());
        compact.extend(slots(bits.as_slice()).map(|i| values[i]));
        *self = Self::Compact(Ranked::from_parts(bits.clone(), compact));
    }

    fn put<const APPEND: bool>(&mut self, slot: usize, value: i64, end: &mut usize) {
        match self {
            Self::Compact(b) if APPEND && slot >= *end => {
                append(b, *end, slot, value);
                *end = slot + 1;
            }
            Self::Compact(b) => b.change(slot as u16, Some(value)),
            Self::Dense { bits, values } => {
                bits[slot / 64] |= 1 << (slot % 64);
                values[slot] = value;
            }
        }
    }

    fn get(&self, slot: usize) -> Option<i64> {
        match self {
            Self::Compact(b) => b.get(slot as u16),
            Self::Dense { bits, values } => {
                (bits[slot / 64] & (1 << (slot % 64)) != 0).then(|| values[slot])
            }
        }
    }
}

struct Page {
    block: Block,
    end: usize,
    writes: usize,
    last: usize,
}

pub struct Store {
    pages: Vec<Page>,
    residents: usize,
    pub promotions: usize,
    pub evictions: usize,
}

impl Store {
    pub fn new() -> Self {
        let pages = (0..PAGES)
            .map(|_| Page {
                block: Block::Compact(Ranked::build(&[])),
                end: 0,
                writes: 0,
                last: 0,
            })
            .collect();
        Self {
            pages,
            residents: 0,
            promotions: 0,
            evictions: 0,
        }
    }

    fn promote(&mut self, id: usize) {
        if self.residents == HOT_LIMIT {
            let victim = self
                .pages
                .iter_mut()
                .filter(|p| matches!(p.block, Block::Dense { .. }))
                .min_by_key(|p| p.last)
                .unwrap();
            victim.block.pack();
            // Dense writes skip endpoint tracking. Restore it only on eviction.
            if let Block::Compact(b) = &victim.block {
                victim.end = b
                    .bitmap
                    .iter()
                    .enumerate()
                    .rev()
                    .find(|(_, word)| **word != 0)
                    .map_or(0, |(i, word)| (i + 1) * 64 - word.leading_zeros() as usize);
            }
            victim.writes = 0;
            self.evictions += 1;
        } else {
            self.residents += 1;
        }
        self.pages[id].block.expand();
        self.promotions += 1;
    }

    pub fn write<const HOT: bool, const APPEND: bool>(
        &mut self,
        order: Order,
        s: Sample,
        seq: usize,
    ) {
        let (page, slot) = order.address(s.sensor, s.tick);
        if HOT {
            let p = &mut self.pages[page];
            p.last = seq;
            p.writes += 1;
            if p.writes == PROMOTE {
                self.promote(page);
            }
        }
        let p = &mut self.pages[page];
        p.block.put::<APPEND>(slot, s.value, &mut p.end);
    }

    pub fn query(&self, order: Order, s: Sample) -> (usize, i64) {
        let mut count = 0;
        let mut sum = 0;
        for tick in (s.tick + 1).saturating_sub(WINDOW)..=s.tick {
            let (page, slot) = order.address(s.sensor, tick);
            if let Some(value) = self.pages[page].block.get(slot) {
                count += 1;
                sum += value;
            }
        }
        (count, sum)
    }

    pub fn seal(mut self, out: &mut impl Write) -> std::io::Result<()> {
        for p in &mut self.pages {
            p.block.pack();
            let Block::Compact(b) = &p.block else {
                unreachable!()
            };
            for &word in b.bitmap.iter() {
                out.write_all(&word.to_le_bytes())?;
            }
            for &value in &b.values {
                out.write_all(&value.to_le_bytes())?;
            }
        }
        Ok(())
    }
}
