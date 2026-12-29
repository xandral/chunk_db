//! Deterministic interruption points compiled only into the library test binary.
//! A child process exits there without running destructors, or another thread
//! reads the database while the writer is stopped.
use std::cell::RefCell;
use std::process::{self, Command};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use crate::{partitioning::i64_to_ordered_u64 as key, ChunkDb, RecordBatch, TableBuilder};
use arrow::array::{Int64Array, UInt64Array};
use futures::executor::block_on;

const CHILD: &str = "CHUNKDB_CRASH_TEST_SCENARIO";
const EXIT: i32 = 73;
const TABLE: &str = "ledger";
const HOUR: Duration = Duration::from_secs(3600);

type Probe = Box<dyn Fn(&str)>;

thread_local! {
    static STOP: RefCell<Option<String>> = const { RefCell::new(None) };
    static PROBE: RefCell<Option<Probe>> = const { RefCell::new(None) };
}

pub(crate) fn stop_at(phase: &str) {
    if STOP.with(|stop| stop.borrow().as_deref() == Some(phase)) {
        process::exit(EXIT);
    }
    PROBE.with(|probe| {
        if let Some(probe) = &*probe.borrow() {
            probe(phase);
        }
    });
}

fn batch(values: &[(i64, i64)]) -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "__row_id",
            Arc::new(UInt64Array::from_iter_values(
                values.iter().map(|r| key(r.0)),
            )) as _,
        ),
        (
            "id",
            Arc::new(Int64Array::from_iter_values(values.iter().map(|r| r.0))) as _,
        ),
        (
            "v",
            Arc::new(Int64Array::from_iter_values(values.iter().map(|r| r.1))) as _,
        ),
    ])
    .unwrap()
}

const BASE: &[(i64, i64)] = &[(0, 0), (1, 10), (2, 0), (3, 30)];
const TRANSFER: &[(i64, i64)] = &[(0, 1), (2, -1)];
const EXTRA: &[(i64, i64)] = &[(4, 40), (6, 60)];
/// One call that touches a materialized row and a buffered one.
const AMEND: &[(i64, i64)] = &[(0, 5), (4, 41)];

/// The state on which `run` performs its write.
fn prepare(path: &str, op: &str, max_cell_rows: Option<u64>) -> ChunkDb {
    let mut db = ChunkDb::open(path).unwrap();
    let mut table = TableBuilder::new(TABLE, path)
        .add_column("id", "Int64", false)
        .add_column("v", "Int64", false)
        .chunk_rows(2)
        .with_primary_key_as_row_id("id")
        .add_column_group(vec!["id"])
        .add_column_group(vec!["v"]);
    if let Some(rows) = max_cell_rows {
        table = table.chunk_rows(1 << 20).max_cell_rows(rows);
    }
    db.create_table(table.build()).unwrap();
    db.insert(TABLE, &batch(BASE)).unwrap();
    match op {
        "compact" => {
            db.update_rows(TABLE, &batch(TRANSFER)).unwrap();
            db.delete_rows(TABLE, &[key(1), key(3)]).unwrap();
        }
        "flush" | "amend" | "retract" => {
            db.insert_buffered(TABLE, &batch(EXTRA)).unwrap();
        }
        "flush_amended" => {
            db.insert_buffered(TABLE, &batch(EXTRA)).unwrap();
            db.update_rows(TABLE, &batch(AMEND)).unwrap();
            db.delete_rows(TABLE, &[key(1), key(6)]).unwrap();
        }
        _ => {}
    }
    db
}

fn run(db: &ChunkDb, op: &str) {
    match op {
        "update" => drop(db.update_rows(TABLE, &batch(TRANSFER)).unwrap()),
        "amend" => drop(db.update_rows(TABLE, &batch(AMEND)).unwrap()),
        "delete" => drop(db.delete_rows(TABLE, &[key(1), key(3)]).unwrap()),
        "retract" => drop(db.delete_rows(TABLE, &[key(1), key(6)]).unwrap()),
        "compact" => drop(db.compact(TABLE).unwrap()),
        "flush" | "flush_amended" => drop(db.flush_hot_buffer(TABLE).unwrap()),
        "insert" => drop(db.insert(TABLE, &batch(EXTRA)).unwrap()),
        "buffer" => drop(db.insert_buffered(TABLE, &batch(EXTRA)).unwrap()),
        _ => unreachable!(),
    }
}

/// The rows after `op`, or before it when it did not commit.
fn rows_after(op: &str, committed: bool) -> Vec<(i64, i64)> {
    let mut expected = BASE.to_vec();
    match op {
        "update" if committed => {
            expected[0] = TRANSFER[0];
            expected[2] = TRANSFER[1];
        }
        "delete" if committed => expected.retain(|r| r.0 % 2 == 0),
        "compact" => expected = TRANSFER.to_vec(),
        "flush" => expected.extend_from_slice(EXTRA),
        "amend" | "retract" => {
            expected.extend_from_slice(EXTRA);
            if committed && op == "amend" {
                expected[0] = AMEND[0];
                expected[4] = AMEND[1];
            } else if committed {
                expected.retain(|r| r.0 != 1 && r.0 != 6);
            }
        }
        "flush_amended" => {
            expected = vec![AMEND[0], BASE[2], BASE[3], AMEND[1]];
        }
        "insert" | "buffer" if committed => expected.extend_from_slice(EXTRA),
        _ => {}
    }
    expected
}

/// The rows that another program would read from the listed files.
fn listed_rows(table: &std::path::Path) -> Vec<(i64, i64)> {
    use arrow::array::AsArray;
    use arrow::datatypes::{Int64Type, UInt64Type};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
    let manifest = std::fs::read(table.join("manifest.json")).unwrap();
    let manifest: serde_json::Value = serde_json::from_slice(&manifest).unwrap();
    assert_eq!(manifest["column_groups"], serde_json::json!([["id"], ["v"]]));
    let mut groups = [const { std::collections::BTreeMap::new() }; 2];
    for file in manifest["files"].as_array().unwrap() {
        let path = table.join(file["path"].as_str().unwrap());
        let reader = ParquetRecordBatchReader::try_new(std::fs::File::open(path).unwrap(), 1024);
        for batch in reader.unwrap() {
            let batch = batch.unwrap();
            let ids = batch.column(0).as_primitive::<UInt64Type>().values();
            let values = batch.column(1).as_primitive::<Int64Type>().values();
            for (id, value) in ids.iter().zip(values) {
                let group = &mut groups[file["column_group"].as_u64().unwrap() as usize];
                assert_eq!(group.insert(*id, *value), None, "row {id} is listed twice");
            }
        }
    }
    let [ids, values] = groups;
    assert!(ids.keys().eq(values.keys()));
    ids.into_values().zip(values.into_values()).collect()
}

fn worker(op: &str, phase: &str) -> ! {
    std::fs::create_dir("fresh").unwrap();
    let db = prepare("fresh", op, None);
    // The files were written long ago, and are current until now.
    for file in std::fs::read_dir(format!("fresh/{TABLE}/chunks")).unwrap() {
        let file = std::fs::File::options().write(true).open(file.unwrap().path()).unwrap();
        file.set_modified(SystemTime::now() - 48 * HOUR).unwrap();
    }
    STOP.with(|stop| *stop.borrow_mut() = Some(phase.into()));
    run(&db, op);
    stop_at("ack");
    db.collect_garbage(TABLE, Duration::ZERO).unwrap();
    stop_at("gc");
    panic!("interruption at {op}/{phase} was not reached");
}

fn rows(db: &ChunkDb) -> Vec<(i64, i64)> {
    let batches = block_on(db.select_all(TABLE).execute()).unwrap();
    let mut rows = Vec::new();
    for b in batches {
        let col = |name| {
            b.column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
        };
        rows.extend((0..b.num_rows()).map(|i| (col("id").value(i), col("v").value(i))));
    }
    rows.sort_unstable();
    rows
}

fn verify(db: &ChunkDb, expected: &[(i64, i64)]) {
    assert_eq!(rows(db), expected);
    for column in ["id", "v"] {
        let projection = block_on(db.select(&[column]).from(TABLE).execute()).unwrap();
        assert_eq!(
            projection.iter().map(RecordBatch::num_rows).sum::<usize>(),
            expected.len()
        );
    }
}

#[test]
fn interrupted_writes_publish_whole_batches() {
    if let Ok(scenario) = std::env::var(CHILD) {
        let (op, phase) = scenario.split_once('/').unwrap();
        worker(op, phase);
    }
    let wal = &["wal_header", "wal_durable", "ack"][..];
    let files = &[
        "first_file",
        "before_catalog",
        "catalog_durable",
        "manifest",
        "listed",
        "ack",
        "gc",
    ][..];
    for (op, phases) in [
        ("update", wal),
        ("delete", wal),
        ("amend", wal),
        ("retract", wal),
        ("compact", files),
        ("flush", files),
        ("flush_amended", files),
        ("insert", files),
    ] {
        for &phase in phases {
            let dir = tempfile::tempdir().unwrap();
            let scenario = format!("{op}/{phase}");
            let output = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "write::crash_tests::interrupted_writes_publish_whole_batches",
                ])
                .current_dir(dir.path())
                .env(CHILD, &scenario)
                .output()
                .unwrap();
            assert_eq!(output.status.code(), Some(EXIT), "{scenario}: {output:?}");
            let path = dir.path().join("fresh");
            let path = path.to_str().unwrap();
            let committed = !matches!(phase, "first_file" | "before_catalog" | "wal_header");
            let expected = rows_after(op, committed);
            // Even before recovery the manifest lists one state of the files:
            // the new one only when the write also had the time to list it.
            let table = dir.path().join("fresh").join(TABLE);
            let publishes = matches!(op, "compact" | "flush" | "flush_amended" | "insert");
            let listed = matches!(phase, "listed" | "ack" | "gc") && publishes;
            let stored = if listed { &expected[..] } else { BASE };
            assert_eq!(listed_rows(&table), stored, "{scenario}");
            let db = ChunkDb::open(path).unwrap();
            verify(&db, &expected);
            if committed && publishes {
                assert_eq!(listed_rows(&table), expected, "{scenario}");
            }
            // The flush also writes the changes to stored rows, because calls
            // on both kinds of rows link them to the buffer.
            if publishes && op != "insert" {
                assert_eq!(db.patch_log().total_entries() == 0, committed, "{scenario}");
            }
            // Programs that read the previous list have their hour, although
            // the replaced files are old.
            let kept = db.collect_garbage(TABLE, HOUR).unwrap();
            assert_eq!(kept.files_removed, 0, "{scenario}");
            db.compact(TABLE).unwrap();
            db.collect_garbage(TABLE, Duration::ZERO).unwrap();
            drop(db);
            verify(&ChunkDb::open(path).unwrap(), &expected);
        }
    }
}

/// Every write stops at each of its phases while another thread reads. The
/// read must return, although the writer holds the table, and must see all of
/// the write or none of it. It never goes back to the state before.
#[test]
fn reads_during_a_write_do_not_wait_and_see_it_whole() {
    use std::sync::mpsc;
    for op in [
        "update", "delete", "amend", "retract", "buffer", "compact", "flush", "flush_amended",
        "insert",
    ] {
        for max_cell_rows in [None, Some(4), Some(2)] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().to_str().unwrap();
            let last = match op {
                "compact" | "flush" | "flush_amended" | "insert" => "catalog_durable",
                _ => "wal_durable",
            };
            // After a reopen the file index is not in memory, and the first
            // read arrives when the write is durable but not yet visible.
            for reopened in [false, true] {
                let path = format!("{path}/{reopened}");
                let mut db = prepare(&path, op, max_cell_rows);
                if reopened {
                    drop(db);
                    db = ChunkDb::open(&path).unwrap();
                }
                let db = Arc::new(db);
                let (before, after) = (rows_after(op, false), rows_after(op, true));
                let reader = db.clone();
                let seen = std::rc::Rc::new(RefCell::new(vec![]));
                let log = seen.clone();
                let whole = after.clone();
                let probe = move |phase: &str| {
                    if reopened && phase != last {
                        return;
                    }
                    let (tx, rx) = mpsc::channel();
                    let reader = reader.clone();
                    std::thread::spawn(move || tx.send(rows(&reader)));
                    let found = rx
                        .recv_timeout(Duration::from_secs(20))
                        .unwrap_or_else(|_| panic!("{op}: a read waits at {phase}"));
                    let mut log = log.borrow_mut();
                    let started = log.iter().any(|(_, new)| *new);
                    let new = found == whole;
                    assert!(new || (found == before && !started), "{op} at {phase}: {found:?}");
                    log.push((phase.to_owned(), new));
                };
                PROBE.with(|slot| *slot.borrow_mut() = Some(Box::new(probe)));
                run(&db, op);
                PROBE.with(|slot| slot.borrow_mut().take());
                let phases: Vec<_> = seen.borrow().iter().map(|(phase, _)| phase.clone()).collect();
                assert!(phases.iter().any(|phase| phase == last), "{op}: {phases:?}");
                verify(&db, &after);
                db.collect_garbage(TABLE, Duration::ZERO).unwrap();
                verify(&db, &after);
            }
        }
    }
}
