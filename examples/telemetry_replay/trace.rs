//! Input and independent sensor-major reference. All of this runs outside the timers.
pub use super::hydraulic::{load, Cycle, Sample};
use super::{Order, CHANNELS, PAGES, SLOTS, TICKS, WINDOW};

pub struct Trace {
    pub writes: Vec<Sample>,
    pub answers: Vec<(usize, i64)>,
    pub late: usize,
    pub corrections: usize,
}
pub const BATCH: usize = 256;

fn random(state: &mut u64) -> usize {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    (*state >> 16) as usize
}

impl Cycle {
    pub fn replay(&self, disturbed: bool) -> Trace {
        let mut seed = self.id as u64 + 42;
        let mut late = 0;
        let mut corrections = 0;
        let mut events = Vec::new();
        for &s in &self.samples {
            let mut arrival = s.tick;
            if disturbed && random(&mut seed).is_multiple_of(10) {
                late += 1;
                arrival += 1 + random(&mut seed) % 1000;
            }
            if disturbed && random(&mut seed).is_multiple_of(100) {
                corrections += 1;
                events.push((
                    arrival,
                    Sample {
                        value: s.value + 1_000_000,
                        ..s
                    },
                ));
                arrival += 1 + random(&mut seed) % 1000;
            }
            events.push((arrival, s));
        }
        events.sort_by_key(|e| e.0);
        let writes: Vec<_> = events.into_iter().map(|(_, sample)| sample).collect();
        let mut truth = vec![None; CHANNELS * TICKS];
        let mut answers = Vec::new();
        for group in writes.chunks(BATCH) {
            for s in group {
                truth[s.sensor * TICKS + s.tick] = Some(s.value);
            }
            let last = group.last().unwrap();
            let end = last.sensor * TICKS + last.tick + 1;
            let start = end - WINDOW.min(last.tick + 1);
            let present = truth[start..end].iter().flatten();
            answers.push((present.clone().count(), present.sum()));
        }
        for s in &self.samples {
            assert_eq!(truth[s.sensor * TICKS + s.tick], Some(s.value));
        }
        Trace {
            writes,
            answers,
            late,
            corrections,
        }
    }

    /// Build the expected file independently, without using the store's address function.
    pub fn expected(&self, order: Order, out: &mut Vec<u8>) {
        let mut truth = vec![None; CHANNELS * TICKS];
        for s in &self.samples {
            assert!(truth[s.sensor * TICKS + s.tick].replace(s.value).is_none());
        }
        for page in 0..PAGES {
            let mut bits = [0u64; SLOTS / 64];
            let mut values = Vec::new();
            for slot in 0..SLOTS {
                let (row, col) = match order {
                    Order::Sensor => (slot / 256, slot % 256),
                    Order::Time => (slot % 16, slot / 16),
                };
                let sensor = page % 2 * 16 + row;
                let tick = page / 2 * 256 + col;
                if sensor < CHANNELS && tick < TICKS {
                    if let Some(value) = truth[sensor * TICKS + tick] {
                        bits[slot / 64] |= 1 << (slot % 64);
                        values.push(value);
                    }
                }
            }
            for word in bits {
                out.extend_from_slice(&word.to_le_bytes());
            }
            for value in values {
                out.extend_from_slice(&value.to_le_bytes());
            }
        }
    }
}
