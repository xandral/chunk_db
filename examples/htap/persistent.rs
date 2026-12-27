//! Exercise the real persistent ChunkDb APIs, including the WAL and Parquet.
use super::{key, measure, Engine, Row, Work};
use arrow::array::{Int64Array, UInt64Array};
use chunk_db::{ChunkDb, Filter, RecordBatch, TableBuilder};
use futures::executor::block_on;
use std::{path::Path, sync::Arc, time::Instant};

const TABLE: &str = "samples";

fn batch(rows: &[Row]) -> RecordBatch {
    let ids = rows.iter().map(|&(s, t, _)| key(s, t));
    let a = Int64Array::from_iter_values(ids.clone());
    let keys = UInt64Array::from_iter_values(ids.map(chunk_db::partitioning::i64_to_ordered_u64));
    RecordBatch::try_from_iter(vec![
        ("__row_id", Arc::new(keys) as _),
        ("id", Arc::new(a) as _),
        (
            "sensor",
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|r| r.0 as i64),
            )) as _,
        ),
        (
            "tick",
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|r| r.1 as i64),
            )) as _,
        ),
        (
            "v",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))) as _,
        ),
    ])
    .unwrap()
}

struct Disk<'a> {
    db: ChunkDb,
    changes: &'a [RecordBatch],
}

impl Engine for Disk<'_> {
    fn write(&self, index: usize, _: Row) {
        self.db.update_rows(TABLE, &self.changes[index]).unwrap();
    }
    fn point(&self, s: usize, t: usize) -> i64 {
        let q = self
            .db
            .select(&["v"])
            .from(TABLE)
            .filter(Filter::eq("id", key(s, t)))
            .filter(Filter::eq("sensor", s as i64))
            .filter(Filter::eq("tick", t as i64));
        let result = block_on(q.execute()).unwrap();
        assert_eq!(result.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        result
            .iter()
            .find(|b| b.num_rows() > 0)
            .unwrap()
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0)
    }
    fn sum(&self) -> i64 {
        block_on(self.db.select_all(TABLE).sum("v")).unwrap()
    }
}

fn verify(db: &ChunkDb, expected: &[Row]) {
    let result = block_on(
        db.select(&["id", "sensor", "tick", "v"])
            .from(TABLE)
            .execute(),
    )
    .unwrap();
    let mut got = Vec::new();
    for b in result {
        let [id, s, t, v] = ["id", "sensor", "tick", "v"].map(|name| {
            b.column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
        });
        for i in 0..b.num_rows() {
            let r = (s.value(i) as usize, t.value(i) as usize, v.value(i));
            assert_eq!(id.value(i), key(r.0, r.1));
            got.push(r);
        }
    }
    got.sort_unstable_by_key(|r| (r.1, r.0));
    assert_eq!(got.len(), expected.len());
    for (a, b) in got.iter().zip(expected) {
        assert_eq!(a, b);
    }
}

fn setup(path: &str, layout: &str, base: &RecordBatch) -> ChunkDb {
    let mut db = ChunkDb::open(path).unwrap();
    let mut t = TableBuilder::new(TABLE, path)
        .add_column("id", "Int64", false)
        .add_column("sensor", "Int64", false)
        .add_column("tick", "Int64", false)
        .add_column("v", "Int64", false)
        .with_primary_key_as_row_id("id")
        .chunk_rows(4096 * 32)
        .add_range_dimension("tick", if layout == "fine" { 1024 } else { 4096 })
        .add_range_dimension("sensor", 8);
    if layout == "adaptive" {
        t = t.max_cell_rows(8192);
    }
    db.create_table(t.build()).unwrap();
    db.insert(TABLE, base).unwrap();
    db
}

pub(super) fn run(w: &Work, rounds: usize, n: usize) {
    let changes: Vec<_> = w.ops[..n]
        .iter()
        .map(|r| batch(std::slice::from_ref(r)))
        .collect();
    let expected = w.expected(n);
    let base = batch(&w.base);
    let mut layouts = ["coarse", "adaptive", "fine"];
    for round in 1..=rounds {
        for layout in layouts {
            for mixed in [round % 2 == 0, round % 2 == 1] {
                let tmp = tempfile::tempdir().unwrap();
                let path = tmp.path().to_str().unwrap();
                let db = setup(path, layout, &base);
                let stats = db.adaptive_grid_stats(TABLE).unwrap();
                let live: u64 = db
                    .live_chunk_files(TABLE)
                    .unwrap()
                    .iter()
                    .map(|file| {
                        tmp.path()
                            .join(TABLE)
                            .join("chunks")
                            .join(file)
                            .metadata()
                            .unwrap()
                            .len()
                    })
                    .sum();
                assert_eq!(stats.range_splits > 0, layout == "adaptive");
                let disk = Disk {
                    db,
                    changes: &changes,
                };
                measure(&disk, w, n, layout, round, mixed);
                let wal = Path::new(path)
                    .join("wal/patches.wal")
                    .metadata()
                    .unwrap()
                    .len();
                drop(disk);
                // Identical logical values, with and without a patch backlog.
                // Both states are freshly reopened, verified and warmed.
                let reopen = |mode: &str| {
                    let disk = Disk {
                        db: ChunkDb::open(path).unwrap(),
                        changes: &changes,
                    };
                    verify(&disk.db, &expected);
                    if !mixed {
                        let total = w.initial + n as i64;
                        assert_eq!(disk.sum(), total);
                        super::stable_scans(&disk, total, layout, round, mode);
                    }
                    disk.db
                };
                let db = reopen("sum_pending");
                assert_eq!(db.adaptive_grid_stats(TABLE).unwrap(), stats);
                let start = Instant::now();
                db.compact(TABLE).unwrap();
                let ms = start.elapsed().as_secs_f64() * 1000.;
                drop(db);
                drop(reopen("sum_compacted"));
                eprintln!("{layout} round={round} mixed={mixed} leaves={} range_splits={} row_splits={} live_bytes={live} wal_bytes={wal} compact_ms={ms:.3} reopen=ok",
                    stats.logical_leaf_cells,stats.range_splits,stats.row_internal_cells);
            }
        }
        layouts.rotate_left(1);
    }
}

// A changed measure can fall outside the Parquet statistics of its original row group.
pub(super) fn changed_predicate(w: &Work) -> bool {
    let base = batch(&w.base);
    let tmp = tempfile::tempdir().unwrap();
    let db = setup(tmp.path().to_str().unwrap(), "adaptive", &base);
    let (s, t, _) = w.ops[0];
    let marker = w.base.iter().map(|r| r.2).max().unwrap() + 100;
    db.update_rows(TABLE, &batch(&[(s, t, marker)])).unwrap();
    let probe = || block_on(db.select_all(TABLE).filter(Filter::eq("v", marker)).count()).unwrap();
    let before = probe();
    db.compact(TABLE).unwrap();
    let after = probe();
    eprintln!("changed_predicate expected=1 pending={before} compacted={after}");
    before == 1 && after == 1
}

pub(super) fn live(w: &Work) -> usize {
    use super::live::{self, BATCH};
    let mut invalid = 0;
    for label in ["coarse", "adaptive"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let db = setup(path, label, &batch(&w.base[..BATCH]));
        let initial = db.adaptive_grid_stats(TABLE).unwrap();
        invalid += live::check(
            label,
            w,
            |i, rows| {
                db.insert_buffered(TABLE, &batch(rows)).unwrap();
                if i % 64 == 0 {
                    db.flush_hot_buffer(TABLE).unwrap();
                }
            },
            || block_on(db.select_all(TABLE).sum("v")).ok(),
        );
        verify(&db, &w.base);
        db.flush_hot_buffer(TABLE).unwrap();
        let after = db.adaptive_grid_stats(TABLE).unwrap();
        assert_eq!(
            after.range_splits > initial.range_splits,
            label == "adaptive"
        );
        drop(db);
        verify(&ChunkDb::open(path).unwrap(), &w.base);
        eprintln!(
            "growing {label} initial_leaves={} final_leaves={} splits={} reopen=ok",
            initial.logical_leaf_cells, after.logical_leaf_cells, after.range_splits
        );
    }
    invalid
}
