//! Small, independent probes: are reads right after writes, compaction and an abrupt exit?
//! All files belong to fresh temporary databases. No UCI input is needed.
//! Pass --strict to fail on a partial batch, an invalid restart or any read mismatch.
use arrow::array::{Int64Array, UInt64Array};
use chunk_db::{
    partitioning::i64_to_ordered_u64 as rid, ChunkDb, Filter, RecordBatch, TableBuilder,
};
use futures::executor::block_on;
use std::path::Path;
use std::process::{self, Command, ExitCode};
use std::sync::Arc;

const TABLE: &str = "samples";
const N: usize = 16;
const INTERRUPTED: i32 = 42;
const FINISHED: i32 = 43;

fn rows(input: &[(i64, i64)]) -> RecordBatch {
    let ids = input.iter().map(|r| r.0);
    let internal = UInt64Array::from_iter_values(ids.clone().map(rid));
    let values = Int64Array::from_iter_values(input.iter().map(|r| r.1));
    RecordBatch::try_from_iter([
        ("__row_id", Arc::new(internal) as _),
        ("id", Arc::new(Int64Array::from_iter_values(ids)) as _),
        ("v", Arc::new(values) as _),
    ])
    .unwrap()
}

fn insert(db: &ChunkDb, input: &[(i64, i64)]) {
    db.insert(TABLE, &rows(input).project(&[1, 2]).unwrap())
        .unwrap();
}

fn setup(path: &Path, width: u64, partition_v: bool, input: &[(i64, i64)]) -> ChunkDb {
    let path = path.to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    let mut table = TableBuilder::new(TABLE, path)
        .add_column("id", "Int64", false)
        .add_column("v", "Int64", false)
        .with_primary_key_as_row_id("id")
        .chunk_rows(width);
    if partition_v {
        table = table.add_range_dimension("v", 10);
    }
    db.create_table(table.build()).unwrap();
    insert(&db, input);
    db
}

fn totals(db: &ChunkDb) -> (i64, i64) {
    let count = block_on(db.select_all(TABLE).count()).unwrap();
    let sum = block_on(db.select_all(TABLE).sum("v")).unwrap();
    (count, sum)
}

// An empty result is correct here. It must not be cached as the entire cell.
fn empty_filter(warm: bool) -> bool {
    let dir = tempfile::tempdir().unwrap();
    let db = setup(dir.path(), 64, false, &[(0, 10), (1, 20)]);
    db.update_rows(TABLE, &rows(&[(0, 11)])).unwrap();
    if warm {
        assert_eq!(
            block_on(db.select_all(TABLE).execute())
                .unwrap()
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            2
        );
    }
    let result = block_on(
        db.select_all(TABLE)
            .filter(Filter::eq("v", 999i64))
            .execute(),
    )
    .unwrap();
    let hits: usize = result.iter().map(RecordBatch::num_rows).sum();
    let full = block_on(db.select_all(TABLE).execute()).unwrap();
    let got = (
        full.iter().map(|b| b.num_rows() as i64).sum::<i64>(),
        full.iter()
            .map(|b| {
                b.column_by_name("v")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .iter()
                    .flatten()
                    .sum::<i64>()
            })
            .sum::<i64>(),
    );
    println!("empty_filter warm={warm} hits={hits} totals={got:?} expected_hits=0 expected_totals=(2, 31)");
    hits == 0 && got == (2, 31)
}

fn old_view() -> bool {
    let dir = tempfile::tempdir().unwrap();
    let db = setup(dir.path(), 64, false, &[(0, 10)]);
    let old = db.create_executor(TABLE).unwrap();
    db.insert_buffered(TABLE, &rows(&[(1, 35)]).project(&[1, 2]).unwrap())
        .unwrap();
    let before = block_on(old.sum(&[], "v")).unwrap();
    db.flush_hot_buffer(TABLE).unwrap();
    let after = block_on(old.sum(&[], "v")).unwrap();
    let current = totals(&db);
    println!("flush old=({before}, {after}) expected_old=(10, 10) current={current:?} expected_current=(2, 45)");
    before == 10 && after == 10 && current == (2, 45)
}

// Follow the delete + insert advice for a move between two range buckets.
fn reinsert() -> bool {
    let dir = tempfile::tempdir().unwrap();
    let db = setup(dir.path(), 64, true, &[(0, 10)]);
    assert!(db.update_rows(TABLE, &rows(&[(0, 35)])).is_err());
    db.delete_rows(TABLE, &[rid(0)]).unwrap();
    insert(&db, &[(0, 35)]);
    let before = totals(&db);
    db.compact(TABLE).unwrap();
    drop(db);
    let reopened = ChunkDb::open(dir.path().to_str().unwrap()).unwrap();
    let after = totals(&reopened);
    println!("reinsert before={before:?} compacted_reopened={after:?} expected_each=(1, 35)");
    before == (1, 35) && after == (1, 35)
}

// Only the child exits abruptly. Never open an existing database in this mode.
fn worker(path: &Path) -> ! {
    std::fs::create_dir(path).unwrap();
    let mut balances: Vec<_> = (0..N as i64).map(|id| (id, 0)).collect();
    let db = Arc::new(setup(path, 1, false, &balances));
    assert_eq!(db.live_chunk_files(TABLE).unwrap().len(), N);
    assert_eq!(db.patch_log().total_entries(), 0);
    for row in &mut balances {
        row.1 = 1;
    }
    balances[N - 1].1 = 1 - N as i64;
    let writer = Arc::clone(&db);
    let join = std::thread::spawn(move || writer.update_rows(TABLE, &rows(&balances)).unwrap());
    while !join.is_finished() {
        if (1..N).contains(&db.patch_log().total_entries()) {
            process::exit(INTERRUPTED);
        }
        std::thread::yield_now();
    }
    join.join().unwrap();
    process::exit(FINISHED);
}

fn recovery() -> bool {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fresh");
    let status = Command::new(std::env::current_exe().unwrap())
        .arg("--worker")
        .arg(&path)
        .status()
        .unwrap();
    let interrupted = status.code() == Some(INTERRUPTED);
    assert!(interrupted || status.code() == Some(FINISHED));
    let wal = path.join("wal/patches.wal");
    let bytes = std::fs::read(&wal).unwrap();
    assert!(!bytes.is_empty());
    let check = |committed: bool| {
        let db = ChunkDb::open(path.to_str().unwrap()).unwrap();
        let expected = if committed { N } else { 0 };
        let entries = db.patch_log().total_entries();
        let got = totals(&db);
        let mut balances = Vec::new();
        for b in block_on(db.select_all(TABLE).execute()).unwrap() {
            let column = |name| {
                b.column_by_name(name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
            };
            balances
                .extend((0..b.num_rows()).map(|i| (column("id").value(i), column("v").value(i))));
        }
        balances.sort_unstable();
        let exact = balances.iter().enumerate().all(|(i, &(id, v))| {
            let value = if !committed {
                0
            } else if i == N - 1 {
                1 - N as i64
            } else {
                1
            };
            id == i as i64 && v == value
        });
        println!("recovery patches={entries} expected={expected} totals={got:?} all_rows={exact}");
        entries == expected && got == (N as i64, 0) && exact
    };
    // First check the actual abrupt exit with the original log. Then
    // reproduce short writes in this disposable database at known offsets.
    let mut ok = check(true) && !interrupted;
    for end in [0, 1, bytes.len() / 2, bytes.len() - 1] {
        std::fs::write(&wal, &bytes[..end]).unwrap();
        ok &= check(false);
    }
    std::fs::write(&wal, bytes).unwrap();
    ok && check(true)
}

fn main() -> ExitCode {
    let mut args = std::env::args_os().skip(1);
    let strict = match args.next() {
        Some(flag) if flag == "--worker" => worker(Path::new(&args.next().unwrap())),
        Some(flag) if flag == "--strict" => true,
        None => false,
        _ => panic!("usage: htap_counterexamples [--strict]"),
    };
    let checks = [
        empty_filter(false),
        empty_filter(true),
        old_view(),
        reinsert(),
        recovery(),
    ];
    if strict && checks.contains(&false) {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}
