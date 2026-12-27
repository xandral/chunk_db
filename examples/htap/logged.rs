//! Experimental COW grid with a single WAL record for each whole transaction.
//! The base is the first record. Reopening always rebuilds it from the log.
use super::direct::{Grid, Snapshot};
use crate::{measure, Engine, Row, Work};
use arrow::array::{ArrayRef, Int64Array};
use chunk_db::{
    write::{PatchLog, PatchOp},
    RecordBatch,
};
use std::{
    path::Path,
    sync::{Arc, Mutex},
};

const KEY: &[u8] = b"direct";

fn batch(rows: &[Row]) -> RecordBatch {
    let col =
        |f: fn(&Row) -> i64| Arc::new(Int64Array::from_iter_values(rows.iter().map(f))) as ArrayRef;
    RecordBatch::try_from_iter([
        ("sensor", col(|r| r.0 as i64)),
        ("tick", col(|r| r.1 as i64)),
        ("v", col(|r| r.2)),
    ])
    .unwrap()
}

struct Logged<'a> {
    grid: Grid,
    ticks: usize,
    log: PatchLog,
    sequence: Mutex<u64>,
    changes: &'a [RecordBatch],
}

impl<'a> Logged<'a> {
    fn open(path: &Path, ticks: usize, adaptive: bool, changes: &'a [RecordBatch]) -> Self {
        let grid = if adaptive {
            Grid::new(ticks, true)
        } else {
            Grid::grouped(ticks)
        };
        let log = PatchLog::with_wal(path).unwrap();
        let mut seq = 0;
        for entry in log.get_patches(KEY) {
            assert_eq!(entry.tx_id, seq + 1);
            let b = match entry.op {
                PatchOp::Insert(b) if seq == 0 => b,
                PatchOp::Update(b) if seq > 0 => b,
                _ => panic!("invalid direct-grid WAL sequence"),
            };
            let [s, t, v] =
                [0, 1, 2].map(|i| b.column(i).as_any().downcast_ref::<Int64Array>().unwrap());
            let rows: Vec<_> = (0..b.num_rows())
                .map(|i| (s.value(i) as usize, t.value(i) as usize, v.value(i)))
                .collect();
            grid.commit(&rows);
            seq = entry.tx_id;
        }
        Self {
            grid,
            ticks,
            log,
            sequence: Mutex::new(seq),
            changes,
        }
    }

    fn commit(&self, rows: &[Row], b: RecordBatch) {
        let mut seq = self.sequence.lock().unwrap();
        let op = if *seq == 0 {
            PatchOp::Insert(b)
        } else {
            PatchOp::Update(b)
        };
        self.log.record(KEY, *seq + 1, op).unwrap();
        self.grid.commit(rows);
        *seq += 1;
    }
}

impl Engine for Logged<'_> {
    fn write(&self, index: usize, change: Row) {
        self.commit(&[change], self.changes[index].clone());
    }
    fn point(&self, s: usize, t: usize) -> i64 {
        self.grid.snapshot().get(s, t).unwrap()
    }
    fn sum(&self) -> i64 {
        self.grid.snapshot().sum(0, self.ticks)
    }
}

fn verify(view: Snapshot, ticks: usize, expected: &[Row]) {
    let mut rows = expected.iter().peekable();
    for t in 0..ticks {
        for s in 0..crate::CHANNELS {
            let item = rows.next_if(|r| (r.0, r.1) == (s, t));
            assert_eq!(view.get(s, t), item.map(|r| r.2));
        }
    }
    assert!(rows.next().is_none());
}

// Same invariant as htap_atomic. Every nonempty proper subset of the
// 64 changes alters the checksum. Use distinct top-level rectangles.
fn transfers(db: &Logged<'_>, rows: &mut [Row]) -> (usize, usize) {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    let old = db.grid.snapshot();
    let sum = old.sum(0, db.ticks);
    let mut seen = std::collections::BTreeSet::new();
    let indices: Vec<_> = rows
        .iter()
        .enumerate()
        .filter_map(|(i, &(s, t, _))| seen.insert(old.tile_index(s, t)).then_some(i))
        .take(64)
        .collect();
    assert_eq!(indices.len(), 64);
    let done = AtomicUsize::new(0);
    let start = std::sync::Barrier::new(2);
    let (s, t, v) = rows[indices[0]];
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            start.wait();
            for _ in 0..32 {
                let changes: Vec<_> = indices
                    .iter()
                    .enumerate()
                    .map(|(i, &j)| {
                        rows[j].2 += if i == 63 { -63 } else { 1 };
                        rows[j]
                    })
                    .collect();
                db.commit(&changes, batch(&changes));
                done.fetch_add(1, SeqCst);
            }
        });
        start.wait();
        let (mut scans, mut advanced) = (0, 0);
        while !writer.is_finished() {
            let lo = done.load(SeqCst);
            assert_eq!(db.sum(), sum);
            advanced += usize::from(done.load(SeqCst) > lo);
            scans += 1;
        }
        writer.join().unwrap();
        assert!(advanced > 0, "no scan spanned a transfer");
        assert_eq!(db.sum(), sum);
        assert_eq!(old.get(s, t), Some(v));
        assert_eq!(db.point(s, t), v + 32);
        (scans, advanced)
    })
}

pub(crate) fn run(w: &Work, rounds: usize, n: usize) {
    let changes: Vec<_> = w.ops[..n].iter().map(|&r| batch(&[r])).collect();
    let base = batch(&w.base);
    let mut layouts = [("logged_fixed_grouped", false), ("logged_adaptive", true)];
    for round in 1..=rounds {
        for (layout, adaptive) in layouts {
            for mixed in [round % 2 == 0, round % 2 == 1] {
                let tmp = tempfile::tempdir().unwrap();
                let path = tmp.path().join("direct.wal");
                let open = || Logged::open(&path, w.ticks, adaptive, &changes);
                let db = open();
                db.commit(&w.base, base.clone());
                let old = db.grid.snapshot();
                let base_bytes = path.metadata().unwrap().len();
                measure(&db, w, n, layout, round, mixed);
                let mut expected = w.expected(n);
                let delta_bytes = path.metadata().unwrap().len() - base_bytes;
                verify(old, w.ticks, &w.base);
                verify(db.grid.snapshot(), w.ticks, &expected);
                drop(db);
                let db = open();
                assert_eq!(db.log.total_entries(), n + 1);
                verify(db.grid.snapshot(), w.ticks, &expected);
                eprintln!("{layout} round={round} mixed={mixed} base_bytes={base_bytes} delta_bytes={delta_bytes} old_snapshot=ok reopen=ok");
                if mixed && round == 1 {
                    let (scans, advanced) = transfers(&db, &mut expected);
                    verify(db.grid.snapshot(), w.ticks, &expected);
                    drop(db);
                    let db = open();
                    assert_eq!(db.log.total_entries(), n + 33);
                    verify(db.grid.snapshot(), w.ticks, &expected);
                    eprintln!("{layout} transfers=32 tiles=64 scans={scans} advanced={advanced} reopen=ok");
                }
            }
        }
        layouts.rotate_left(1);
    }
}
