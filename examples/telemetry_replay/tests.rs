use super::*;
use trace::Cycle;

#[test]
fn append_skips_words_and_handles_late_inserts_and_overwrites() {
    let order = Order::Sensor;
    let mut store = Store::new();
    let mut truth = vec![None; SLOTS];
    for (seq, (slot, value)) in [
        (63, 0),
        (64, 3),
        (249, 4),
        (70, 5),
        (135, -2),
        (4095, 8),
        (3, 7),
        (63, -1),
        (260, 0),
        (4080, 15),
        (4095, 0),
    ]
    .into_iter()
    .enumerate()
    {
        truth[slot] = Some(value);
        let sample = Sample {
            sensor: slot / 256,
            tick: slot % 256,
            value,
        };
        store.write::<false, true>(order, sample, seq);
        for sensor in 0..16 {
            for tick in [63, 70, 135, 200, 249, 255] {
                let left = sensor * 256 + (tick + 1usize).saturating_sub(WINDOW);
                let present = truth[left..=sensor * 256 + tick].iter().flatten();
                let endpoint = Sample {
                    sensor,
                    tick,
                    value: 0,
                };
                assert_eq!(
                    store.query(order, endpoint),
                    (present.clone().count(), present.sum())
                );
            }
        }
    }
}

fn verify<const HOT: bool, const APPEND: bool>(order: Order, trace: &Trace, expected: &[u8]) {
    let mut store = Store::new();
    let mut seq = 0;
    for (batch, answer) in trace.writes.chunks(BATCH).zip(&trace.answers) {
        for &s in batch {
            store.write::<HOT, APPEND>(order, s, seq);
            seq += 1;
        }
        assert_eq!(store.query(order, *batch.last().unwrap()), *answer);
    }
    if HOT {
        assert!(store.evictions > 0);
        assert_eq!(store.promotions, store.evictions + 2);
    } else {
        assert_eq!((store.promotions, store.evictions), (0, 0));
    }
    let mut bytes = Vec::new();
    store.seal(&mut bytes).unwrap();
    assert_eq!(bytes.len(), expected.len());
    assert!(bytes == expected);
}

#[test]
fn same_archive_after_evictions_delays_and_corrections() {
    let mut c = Cycle {
        id: 7,
        samples: Vec::new(),
    };
    for tick in 0..TICKS {
        for sensor in [0, 1, 15, 16] {
            if sensor != 16 || tick % 100 == 0 {
                c.samples.push(Sample {
                    sensor,
                    tick,
                    value: tick as i64 - 100,
                });
            }
        }
    }
    for order in [Order::Time, Order::Sensor] {
        let mut bytes = Vec::new();
        c.expected(order, &mut bytes);
        for disturbed in [false, true] {
            let t = c.replay(disturbed);
            assert_eq!(t.late > 0, disturbed);
            assert_eq!(t.corrections > 0, disturbed);
            assert_eq!(t.writes.len(), c.samples.len() + t.corrections);
            verify::<false, false>(order, &t, &bytes);
            verify::<true, false>(order, &t, &bytes);
            verify::<false, true>(order, &t, &bytes);
            verify::<true, true>(order, &t, &bytes);
        }
    }
}
