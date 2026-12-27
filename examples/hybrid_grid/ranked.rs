//! Store only present values, in slot order. Rank maps a slot to its vector index.
use super::SLOTS;

const WORDS: usize = SLOTS / 64;

pub(super) struct Ranked {
    pub(super) bitmap: Box<[u64; WORDS]>,
    pub(super) prefix: Box<[u16; WORDS]>, // Number of present slots before each word.
    pub(super) values: Vec<i64>,
}

impl Ranked {
    pub(super) fn build(entries: &[(u16, i64)]) -> Self {
        debug_assert!(entries.windows(2).all(|pair| pair[0].0 < pair[1].0));
        let mut bitmap = Box::new([0u64; WORDS]);
        let mut values = Vec::with_capacity(entries.len());
        for &(slot, value) in entries {
            bitmap[slot as usize / 64] |= 1u64 << (slot % 64);
            values.push(value);
        }
        Self::from_parts(bitmap, values)
    }

    pub(super) fn from_parts(bitmap: Box<[u64; WORDS]>, values: Vec<i64>) -> Self {
        debug_assert_eq!(
            bitmap
                .iter()
                .map(|w| w.count_ones() as usize)
                .sum::<usize>(),
            values.len()
        );
        let mut prefix = Box::new([0u16; WORDS]);
        for i in 1..WORDS {
            prefix[i] = prefix[i - 1] + bitmap[i - 1].count_ones() as u16;
        }
        Self {
            bitmap,
            prefix,
            values,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.values.len()
    }

    // Number of occupied slots strictly below this boundary.
    fn rank(&self, slot: u16) -> usize {
        if slot as usize == SLOTS {
            return self.len();
        }
        let word = slot as usize / 64;
        let lower = (1u64 << (slot % 64)) - 1;
        self.prefix[word] as usize + (self.bitmap[word] & lower).count_ones() as usize
    }

    fn index(&self, slot: u16) -> Option<usize> {
        let word = self.bitmap[slot as usize / 64];
        (word & (1u64 << (slot % 64)) != 0).then(|| self.rank(slot))
    }

    pub(super) fn get(&self, slot: u16) -> Option<i64> {
        self.index(slot).map(|i| self.values[i])
    }

    pub(super) fn get_mut(&mut self, slot: u16) -> Option<&mut i64> {
        self.index(slot).map(|i| &mut self.values[i])
    }

    pub(super) fn sum(&self) -> i64 {
        self.values.iter().sum()
    }

    pub(super) fn range_sum(&self, lo: u16, hi: u16) -> i64 {
        self.values[self.rank(lo)..self.rank(hi)].iter().sum()
    }

    pub(super) fn change(&mut self, slot: u16, value: Option<i64>) {
        let word = slot as usize / 64;
        let bit = 1u64 << (slot % 64);
        match (self.index(slot), value) {
            (Some(i), Some(v)) => self.values[i] = v,
            (Some(i), None) => {
                self.values.remove(i);
                self.bitmap[word] &= !bit;
                for count in &mut self.prefix[word + 1..] {
                    *count -= 1;
                }
            }
            (None, Some(v)) => {
                self.values.insert(self.rank(slot), v);
                self.bitmap[word] |= bit;
                for count in &mut self.prefix[word + 1..] {
                    *count += 1;
                }
            }
            (None, None) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn half_open_ranges_include_the_last_word_and_preserve_zero() {
        let end = SLOTS as u16;
        let entries = [(0, 0), (63, 4), (64, -1), (end - 1, 9)];
        let mut block = Ranked::build(&entries);
        assert!(std::mem::size_of::<Ranked>() <= 48);
        assert_eq!(block.values.capacity(), entries.len());
        assert_eq!(block.get(0), Some(0));
        assert!(block.get_mut(62).is_none());
        *block.get_mut(64).unwrap() += 2;
        assert_eq!(block.range_sum(0, 64), 4);
        assert_eq!(block.range_sum(63, 65), 5);
        assert_eq!(block.range_sum(65, end), 9);
        assert_eq!(block.range_sum(end, end), 0);
        assert_eq!(block.sum(), 14);
    }

    #[test]
    fn changing_earlier_words_keeps_later_positions_addressable() {
        let mut block = Ranked::build(&[]);
        for slot in (0..SLOTS as u16).rev() {
            block.change(slot, Some(i64::from(slot)));
        }
        for slot in (0..SLOTS as u16).step_by(2) {
            block.change(slot, None);
            block.change(slot, None);
            block.change(slot + 1, Some(-1));
        }
        assert_eq!(block.len(), SLOTS / 2);
        for slot in 0..SLOTS as u16 {
            assert_eq!(block.get(slot), (slot % 2 == 1).then_some(-1));
            assert_eq!(block.range_sum(0, slot), -i64::from(slot / 2));
        }
    }
}
