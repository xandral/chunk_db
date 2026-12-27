//! Deterministic interruption points compiled only into the library test binary.
//! Each child owns a new directory and exits without running destructors.
use std::cell::RefCell;
use std::process::{self, Command};
use std::sync::Arc;

use crate::{partitioning::i64_to_ordered_u64 as key, ChunkDb, RecordBatch, TableBuilder};
use arrow::array::{Int64Array, UInt64Array};
use futures::executor::block_on;

const CHILD: &str = "CHUNKDB_CRASH_TEST_SCENARIO";
const EXIT: i32 = 73;
const TABLE: &str = "ledger";

thread_local! {
    static STOP: RefCell<Option<String>> = const { RefCell::new(None) };
}

pub(crate) fn stop_at(phase: &str) {
    if STOP.with(|stop| stop.borrow().as_deref() == Some(phase)) {
        process::exit(EXIT);
    }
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

fn worker(op: &str, phase: &str) -> ! {
    std::fs::create_dir("fresh").unwrap();
    let mut db = ChunkDb::open("fresh").unwrap();
    db.create_table(
        TableBuilder::new(TABLE, "fresh")
            .add_column("id", "Int64", false)
            .add_column("v", "Int64", false)
            .chunk_rows(2)
            .with_primary_key_as_row_id("id")
            .add_column_group(vec!["id"])
            .add_column_group(vec!["v"])
            .build(),
    )
    .unwrap();
    db.insert(TABLE, &batch(BASE)).unwrap();
    assert_eq!(db.live_chunk_files(TABLE).unwrap().len(), 4);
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
    STOP.with(|stop| *stop.borrow_mut() = Some(phase.into()));
    match op {
        "update" => {
            db.update_rows(TABLE, &batch(TRANSFER)).unwrap();
        }
        "amend" => {
            db.update_rows(TABLE, &batch(AMEND)).unwrap();
        }
        "delete" => {
            db.delete_rows(TABLE, &[key(1), key(3)]).unwrap();
        }
        "retract" => {
            db.delete_rows(TABLE, &[key(1), key(6)]).unwrap();
        }
        "compact" => {
            db.compact(TABLE).unwrap();
        }
        "flush" | "flush_amended" => {
            db.flush_hot_buffer(TABLE).unwrap();
        }
        "insert" => {
            db.insert(TABLE, &batch(EXTRA)).unwrap();
        }
        _ => unreachable!(),
    }
    stop_at("ack");
    db.collect_garbage(TABLE, std::time::Duration::ZERO)
        .unwrap();
    stop_at("gc");
    panic!("interruption at {op}/{phase} was not reached");
}

fn verify(db: &ChunkDb, expected: &[(i64, i64)]) {
    let batches = block_on(db.select_all(TABLE).execute()).unwrap();
    let mut actual = Vec::new();
    for b in batches {
        let col = |name| {
            b.column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
        };
        actual.extend((0..b.num_rows()).map(|i| (col("id").value(i), col("v").value(i))));
    }
    actual.sort_unstable();
    assert_eq!(actual, expected);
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
            let mut expected = BASE.to_vec();
            let committed = !matches!(phase, "first_file" | "before_catalog" | "wal_header");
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
                "insert" if committed => expected.extend_from_slice(EXTRA),
                _ => {}
            }
            let db = ChunkDb::open(path).unwrap();
            verify(&db, &expected);
            if matches!(op, "flush" | "compact") {
                assert_eq!(db.patch_log().total_entries() == 0, committed, "{scenario}");
            }
            if op == "flush_amended" {
                // Changes to materialized rows stay pending. The buffer, with
                // its insert, correction and delete, is retired as a whole.
                let hot = crate::api::database::hot_buffer_key(TABLE);
                assert_eq!(db.patch_log().has_patches(&hot), !committed, "{scenario}");
            }
            db.compact(TABLE).unwrap();
            db.collect_garbage(TABLE, std::time::Duration::ZERO)
                .unwrap();
            drop(db);
            verify(&ChunkDb::open(path).unwrap(), &expected);
        }
    }
}
