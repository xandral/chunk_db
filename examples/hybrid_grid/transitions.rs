use super::{Block, Layout, SLOTS};
use crate::{median, time, Rng};

/// Change the same slots for each layout. Check every slot
/// against an independent bitmap outside the timers, including stored zeros.
fn cycle(layout: Layout, early: bool, slots: &[u16], low: usize, high: usize) -> [f64; 4] {
    let mut initial: Vec<_> = slots[..low].iter().map(|&s| (s, i64::from(s))).collect();
    initial.sort_unstable_by_key(|r| r.0);
    let mut block = Block::build(layout, &initial);

    let check = |block: &Block, n: usize| {
        let mut expected = [false; SLOTS];
        for &s in &slots[..n] {
            expected[s as usize] = true;
        }
        for (i, &present) in expected.iter().enumerate() {
            assert_eq!(block.get(i as u16), present.then_some(i as i64));
        }
    };
    let changes = &slots[low..high];
    // A hot block may pay to expand once before the first write. The
    // conversion is timed even if the writes never cross the threshold.
    let expand = |block: &mut Block| {
        let (elapsed, changed) = time(|| block.rebalance(Layout::Dense));
        assert!(changed);
        elapsed
    };
    let mut up = if early { expand(&mut block) } else { 0.0 };
    let (insert, ()) = time(|| {
        for &s in changes {
            block.change(layout, s, Some(i64::from(s)));
        }
    });
    let switches = early || layout.use_dense(high, false) && layout != Layout::Dense;
    if !early {
        let (elapsed, changed) = time(|| block.rebalance(layout));
        assert_eq!(changed, switches);
        up = elapsed;
    }
    check(&block, high);

    let (delete, ()) = time(|| {
        for &s in changes {
            block.change(layout, s, None);
        }
    });
    let (down, changed) = time(|| block.rebalance(layout));
    assert_eq!(changed, switches);
    check(&block, low);
    [insert, up, delete, down]
}

/// The directory is deliberately excluded. The hot variants start and finish
/// with the same sparse representation as their threshold-based counterparts.
pub fn measure_transitions(seed: u64, rounds: usize) {
    let mut rng = Rng(seed);
    let mut slots: Vec<_> = (0..SLOTS as u16).collect();
    let layouts = [
        ("Dense", Layout::Dense, false),
        ("Tree", Layout::Tree, false),
        ("Hybrid", Layout::Hybrid, false),
        ("Sorted", Layout::Sorted, false),
        ("HybridSorted", Layout::HybridSorted, false),
        ("Ranked", Layout::Ranked, false),
        ("HotTree", Layout::Hybrid, true),
        ("HotSorted", Layout::HybridSorted, true),
    ];
    let runs = rounds * 16;
    eprintln!("seed,order,layout,cycles,insert_us,promote_us,delete_us,demote_us,cycle_us");
    for (order, low, high) in [
        ("append", SLOTS / 4, SLOTS * 7 / 8),
        ("random", SLOTS / 4, SLOTS * 7 / 8),
        ("sparse32", SLOTS / 20, SLOTS / 20 + 32),
    ] {
        let mut samples = layouts.map(|plan| (plan, Vec::new()));
        for run in 0..=runs {
            if order != "append" {
                rng.shuffle(&mut slots);
            }
            // Balanced order for an even number of plans: 0, 1, n-1, 2,
            // n-2, ... shifted by one each run. Each plan immediately
            // follows every other plan once per group of n runs.
            let n = samples.len();
            for position in 0..n {
                let offset = if position % 2 == 0 {
                    n - position / 2
                } else {
                    position.div_ceil(2)
                };
                let ((_, layout, early), timings) = &mut samples[(run + offset) % n];
                let result = cycle(*layout, *early, &slots, low, high);
                if run > 0 {
                    timings.push(result);
                }
            }
        }
        for plan in &layouts {
            let (_, times) = samples.iter().find(|(kind, _)| kind == plan).unwrap();
            let [insert, up, delete, down] =
                std::array::from_fn(|i| median(times.iter().map(|x| x[i]).collect()) / 1000.);
            let total = median(times.iter().map(|x| x.iter().sum::<f64>()).collect()) / 1000.;
            eprintln!(
                "{seed},{order},{},{runs},{insert:.2},{up:.2},{delete:.2},{down:.2},{total:.2}",
                plan.0
            );
        }
    }
}

#[cfg(test)]
#[test]
fn early_expansion_preserves_both_small_and_large_batches() {
    let mut slots: Vec<_> = (0..SLOTS as u16).collect();
    Rng(42).shuffle(&mut slots);
    for layout in [Layout::Hybrid, Layout::HybridSorted] {
        for early in [true, false] {
            cycle(layout, early, &slots, SLOTS / 20, SLOTS / 20 + 32);
            cycle(layout, early, &slots, SLOTS / 4, SLOTS * 7 / 8);
        }
    }
}
