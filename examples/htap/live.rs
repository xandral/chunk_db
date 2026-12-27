//! Growing grids. Every scan must match some full prefix of the committed batches.
use super::{Row, Stop, Work};
use std::sync::{
    atomic::{AtomicUsize, Ordering::SeqCst},
    Barrier,
};

pub(super) const BATCH: usize = 512;
pub(super) fn check(
    label: &str,
    w: &Work,
    append: impl Fn(usize, &[Row]),
    sum: impl Fn() -> Option<i64> + Sync,
) -> usize {
    let chunks: Vec<_> = w.base.chunks(BATCH).collect();
    let mut totals = vec![0i64];
    for chunk in &chunks {
        let delta = chunk.iter().map(|r| r.2).sum::<i64>();
        totals.push(totals.last().unwrap() + delta);
    }
    assert_eq!(totals.last(), Some(&w.initial));
    assert_eq!(sum(), Some(totals[1]));
    let started = AtomicUsize::new(1);
    let completed = AtomicUsize::new(1);
    let stop = AtomicUsize::new(0);
    let barrier = Barrier::new(2);
    let (reads, advanced, bad) = std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let (mut reads, mut advanced, mut bad) = (0, 0, 0);
            barrier.wait();
            loop {
                let lo = completed.load(SeqCst);
                let observed = sum();
                let after = completed.load(SeqCst);
                let hi = started.load(SeqCst);
                reads += 1;
                advanced += usize::from(after > lo);
                if !observed.is_some_and(|x| totals[lo..=hi].contains(&x)) {
                    if bad == 0 {
                        eprintln!("{label} first_mismatch lo={lo} hi={hi} observed={observed:?}");
                    }
                    bad += 1;
                }
                if stop.load(SeqCst) != 0 {
                    break;
                }
            }
            (reads, advanced, bad)
        });
        let finish = Stop(&stop, 1);
        barrier.wait();
        for (i, chunk) in chunks.iter().enumerate().skip(1) {
            started.store(i + 1, SeqCst);
            append(i, chunk);
            completed.store(i + 1, SeqCst);
        }
        drop(finish);
        reader.join().unwrap()
    });
    eprintln!(
        "growing {label} batches={} reads={reads} advanced={advanced} invalid={bad}",
        chunks.len()
    );
    assert_eq!(sum(), Some(w.initial));
    assert!(
        advanced > 0,
        "reader did not observe a concurrent insertion"
    );
    bad
}
