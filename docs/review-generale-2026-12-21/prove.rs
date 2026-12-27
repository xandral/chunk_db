//! Contract checks for the 2026-12-21 review. All data is temporary.
use arrow::array::{ArrayRef, Float64Array, Int32Array, Int64Array, UInt64Array};
use arrow::buffer::NullBuffer;
use chunk_db::{
    partitioning::i64_to_ordered_u64 as key, ChunkDb, Filter, RecordBatch, TableBuilder,
};
use std::{fs, path::Path, sync::Arc};
use tempfile::tempdir;

const T: &str = "misure";

fn open(root: &Path) -> ChunkDb {
    ChunkDb::open(root.to_str().unwrap()).unwrap()
}

fn schema(root: &Path, table: &str, value: &str, nullable: bool) -> TableBuilder {
    TableBuilder::new(table, root.to_str().unwrap())
        .add_column("id", "Int64", false)
        .add_column("v", value, nullable)
        .with_primary_key_as_row_id("id")
        .chunk_rows(1024)
}

fn setup(root: &Path) -> ChunkDb {
    let mut db = open(root);
    db.create_table(schema(root, T, "Int64", false).build())
        .unwrap();
    db
}

fn values(ids: &[i64], v: ArrayRef) -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int64Array::from_iter_values(ids.iter().copied())) as ArrayRef,
        ),
        ("v", v),
    ])
    .unwrap()
}

fn rows(input: &[(i64, i64)]) -> RecordBatch {
    let ids: Vec<_> = input.iter().map(|r| r.0).collect();
    values(
        &ids,
        Arc::new(Int64Array::from_iter_values(input.iter().map(|r| r.1))),
    )
}

fn change(id: i64, v: i64) -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "__row_id",
            Arc::new(UInt64Array::from(vec![key(id)])) as ArrayRef,
        ),
        ("id", Arc::new(Int64Array::from(vec![id])) as ArrayRef),
        ("v", Arc::new(Int64Array::from(vec![v])) as ArrayRef),
    ])
    .unwrap()
}

async fn all(db: &ChunkDb) -> Vec<(i64, i64)> {
    let mut out = Vec::new();
    for batch in db.select_all(T).execute().await.unwrap() {
        let col = |name| {
            batch
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
        };
        let (id, v) = (col("id"), col("v"));
        out.extend((0..batch.num_rows()).map(|i| (id.value(i), v.value(i))));
    }
    out.sort_unstable();
    out
}

#[tokio::test]
async fn table_statistics_are_independent() {
    let dir = tempdir().unwrap();
    let mut db = open(dir.path());
    async fn filtered(db: &ChunkDb) -> chunk_db::Result<i64> {
        db.select_all(T).filter(Filter::gte("v", 0)).count().await
    }
    let config = |t| {
        schema(dir.path(), t, "Int64", false)
            .add_range_dimension("v", 10)
            .build()
    };
    db.create_table(config(T)).unwrap();
    db.insert(T, &rows(&[(1, 105)])).unwrap();
    let before = filtered(&db).await.unwrap();
    db.create_table(config("misure_z")).unwrap();
    db.insert("misure_z", &rows(&[(2, 5)])).unwrap();
    let after = filtered(&db).await.unwrap();
    let full = all(&db).await;
    let exact = db
        .select_all(T)
        .filter(Filter::eq("v", 105))
        .count()
        .await
        .unwrap();
    drop(db);
    let db = open(dir.path());
    let reopened = filtered(&db).await.unwrap();
    println!("full={full:?} exact={exact} lower_bound={before}/{after}/{reopened}");
    assert_eq!(full, [(1, 105)]);
    assert_eq!((before, after, exact, reopened), (1, 1, 1, 1));
}

#[tokio::test]
async fn pending_update_cannot_override_a_future_insert() {
    let mut results = Vec::new();
    for compact in [false, true] {
        let dir = tempdir().unwrap();
        let db = setup(dir.path());
        db.insert(T, &rows(&[(1, 10)])).unwrap();
        let accepted = db.update_rows(T, &change(2, 99)).is_ok();
        assert_eq!(all(&db).await, [(1, 10)]);
        if compact {
            db.compact(T).unwrap();
        }
        db.insert(T, &rows(&[(2, 20)])).unwrap();
        let current = all(&db).await;
        drop(db);
        let after = all(&open(dir.path())).await;
        println!("update_missing={accepted} compact_between={compact} current={current:?} reopen={after:?}");
        assert_eq!(current, after);
        results.push(after);
    }
    assert_eq!(results, vec![vec![(1, 10), (2, 20)]; 2]);
}

#[tokio::test]
async fn deleting_absent_id_cannot_delete_a_future_insert() {
    let mut results = Vec::new();
    for compact in [false, true] {
        let dir = tempdir().unwrap();
        let db = setup(dir.path());
        db.insert(T, &rows(&[(1, 10)])).unwrap();
        let accepted = db.delete_rows(T, &[key(2)]).is_ok();
        if compact {
            db.compact(T).unwrap();
        }
        db.insert(T, &rows(&[(2, 20)])).unwrap();
        drop(db);
        let after = all(&open(dir.path())).await;
        println!("delete_missing={accepted} compact_between={compact} reopen={after:?}");
        results.push(after);
    }
    assert_eq!(results, vec![vec![(1, 10), (2, 20)]; 2]);
}

#[tokio::test]
async fn incomplete_update_must_not_poison_a_table() {
    let dir = tempdir().unwrap();
    let db = setup(dir.path());
    db.insert(T, &rows(&[(1, 10), (2, 20)])).unwrap();
    // The full-row contract requires v. Deliberately omit it.
    let bad = change(1, 11).project(&[0, 1]).unwrap();
    let accepted = db.update_rows(T, &bad).is_ok();
    let pending = db.patch_log().total_entries();
    let count = db.select_all(T).count().await;
    let compact = db.compact(T).is_ok();
    drop(db);
    let reopened = open(dir.path()).select_all(T).count().await;
    println!("accepted={accepted} patches={pending} count={count:?} compact_ok={compact} reopen={reopened:?}");
    assert!(
        !accepted && pending == 0 && matches!(count, Ok(2)) && compact && matches!(reopened, Ok(2))
    );
}

#[tokio::test]
async fn missing_base_must_not_clear_a_committed_change() {
    let dir = tempdir().unwrap();
    let db = setup(dir.path());
    db.insert(T, &rows(&[(1, 10)])).unwrap();
    db.update_rows(T, &change(1, 35)).unwrap();
    assert_eq!(all(&db).await, [(1, 35)]);
    let names = db.live_chunk_files(T).unwrap();
    assert_eq!(names.len(), 1);
    let file = dir.path().join(T).join("chunks").join(&names[0]);
    let away = dir.path().join("unavailable.parquet");
    // Simulate transient unavailability of this test's only data file.
    fs::rename(&file, &away).unwrap();
    let result = db.compact(T);
    let pending = db.patch_log().total_entries();
    fs::rename(&away, &file).unwrap();
    drop(db);
    let after = all(&open(dir.path())).await;
    println!("compaction={result:?} remaining={pending} restored_reopened={after:?}");
    assert_eq!(after, [(1, 35)]);
}

#[tokio::test]
async fn damaged_middle_record_must_not_discard_the_suffix_silently() {
    let dir = tempdir().unwrap();
    let db = setup(dir.path());
    let wal = dir.path().join("wal/patches.wal");
    db.insert_buffered(T, &rows(&[(1, 10)])).unwrap();
    let second = fs::metadata(&wal).unwrap().len() as usize;
    db.insert_buffered(T, &rows(&[(2, 20)])).unwrap();
    db.insert_buffered(T, &rows(&[(3, 30)])).unwrap();
    assert_eq!(all(&db).await, [(1, 10), (2, 20), (3, 30)]);
    drop(db);
    let mut bytes = fs::read(&wal).unwrap();
    // Test directory only. Flip one bit in record 2's stored checksum.
    bytes[second + 4] ^= 1;
    fs::write(&wal, &bytes).unwrap();
    let rejected = match ChunkDb::open(dir.path().to_str().unwrap()) {
        Ok(db) => {
            println!("opened=true rows={:?}", all(&db).await);
            false
        }
        Err(e) => {
            println!("open error={e}");
            true
        }
    };
    let rewritten = fs::read(&wal).unwrap();
    println!(
        "wal_before={} wal_after={} end_of_record_1={second}",
        bytes.len(),
        rewritten.len()
    );
    assert!(rejected && rewritten == bytes);
}

#[tokio::test]
async fn moving_a_closed_database_must_not_write_to_the_old_path() {
    let dir = tempdir().unwrap();
    let first = dir.path().join("first");
    let moved = dir.path().join("moved");
    let db = setup(&first);
    db.insert(T, &rows(&[(1, 10)])).unwrap();
    drop(db);
    fs::rename(&first, &moved).unwrap();
    let db = open(&moved);
    assert_eq!(all(&db).await, [(1, 10)]);
    let accepted = db.insert(T, &rows(&[(2, 20)])).is_ok();
    let count = db.select_all(T).count().await;
    println!(
        "insert_ok={accepted} old_root_recreated={} count={count:?}",
        first.exists()
    );
    assert!(!first.exists());
    assert!(matches!(count, Ok(2)) || (!accepted && matches!(count, Ok(1))));
}

#[tokio::test]
async fn range_update_must_expand_open_bounds() {
    let dir = tempdir().unwrap();
    let mut db = open(dir.path());
    db.create_table(
        schema(dir.path(), T, "Int64", false)
            .add_range_dimension("v", 10)
            .build(),
    )
    .unwrap();
    db.insert(T, &rows(&[(1, 10)])).unwrap();
    // Both 10 and 15 are in the same [10,20) cell.
    db.update_rows(T, &change(1, 15)).unwrap();
    assert_eq!(all(&db).await, [(1, 15)]);
    let bounded = db
        .select_all(T)
        .filter(Filter::between("v", 14, 18))
        .count()
        .await
        .unwrap();
    let pending = db
        .select_all(T)
        .filter(Filter::gte("v", 14))
        .count()
        .await
        .unwrap();
    db.compact(T).unwrap();
    drop(db);
    let db = open(dir.path());
    let after = db
        .select_all(T)
        .filter(Filter::gte("v", 14))
        .count()
        .await
        .unwrap();
    println!(
        "full={:?} bounded={bounded} lower_bound={pending} compact_reopen={after}",
        all(&db).await
    );
    assert_eq!((bounded, pending, after), (1, 1, 1));
}

#[tokio::test]
async fn aggregate_must_ignore_null_storage() {
    let dir = tempdir().unwrap();
    let mut db = open(dir.path());
    db.create_table(schema(dir.path(), T, "Int64", true).build())
        .unwrap();
    // The slot containing 120 is null. It has no logical value.
    let a = Int64Array::new(
        vec![10, 120, 20].into(),
        Some(NullBuffer::from(vec![true, false, true])),
    );
    db.insert_buffered(T, &values(&[1, 2, 3], Arc::new(a)))
        .unwrap();
    let mut results = Vec::new();
    for state in ["hot", "disk"] {
        if state == "disk" {
            db.flush_hot_buffer(T).unwrap();
        }
        let batches = db.select(&["v"]).from(T).execute().await.unwrap();
        let mut logical = Vec::new();
        for b in batches {
            let a = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            logical.extend(a.iter());
        }
        assert_eq!(logical, [Some(10), None, Some(20)]);
        let got = (
            db.select_all(T).sum("v").await.unwrap(),
            db.select_all(T).avg("v").await.unwrap(),
            db.select_all(T).min("v").await.unwrap(),
            db.select_all(T).max("v").await.unwrap(),
        );
        println!("{state} logical={logical:?} (sum,mean,min,max)={got:?}");
        results.push(got);
    }
    assert_eq!(results, vec![(30, 15.0, Some(10), Some(20)); 2]);
}

#[tokio::test]
async fn unsupported_numeric_aggregation_must_not_invent_zero() {
    let dir = tempdir().unwrap();
    let mut db = open(dir.path());
    db.create_table(schema(dir.path(), T, "Float64", false).build())
        .unwrap();
    db.insert(
        T,
        &values(&[1, 2], Arc::new(Float64Array::from(vec![1.5, 2.5]))),
    )
    .unwrap();
    let sum = db.select_all(T).sum("v").await;
    let avg = db.select_all(T).avg("v").await;
    println!("float64 sum={sum:?} avg={avg:?}");
    assert!(matches!(sum, Err(_) | Ok(4)) && avg.map_or(true, |x| x == 2.0));
}

#[tokio::test]
async fn equivalent_or_must_not_change_int32_sum() {
    let dir = tempdir().unwrap();
    let mut db = open(dir.path());
    db.create_table(schema(dir.path(), T, "Int32", false).build())
        .unwrap();
    db.insert(
        T,
        &values(&[1, 2], Arc::new(Int32Array::from(vec![10, 20]))),
    )
    .unwrap();
    let direct = db
        .select_all(T)
        .filter(Filter::between("id", 1, 2))
        .sum("v")
        .await
        .unwrap();
    let or = db
        .select_all(T)
        .filter(Filter::eq("id", 1).or(Filter::eq("id", 2)))
        .sum("v")
        .await
        .unwrap();
    println!("int32 between={direct} or={or}");
    assert_eq!((direct, or), (30, 30));
}

#[tokio::test]
async fn legitimate_integer_extrema_are_not_empty() {
    let dir = tempdir().unwrap();
    let db = setup(dir.path());
    db.insert(T, &rows(&[(1, i64::MAX), (2, i64::MIN)]))
        .unwrap();
    let min = db
        .select_all(T)
        .filter(Filter::eq("id", 1))
        .min("v")
        .await
        .unwrap();
    let max = db
        .select_all(T)
        .filter(Filter::eq("id", 2))
        .max("v")
        .await
        .unwrap();
    println!("min_of_max={min:?} max_of_min={max:?}");
    assert_eq!((min, max), (Some(i64::MAX), Some(i64::MIN)));
}

#[tokio::test]
async fn id_projection_must_survive_flush() {
    let dir = tempdir().unwrap();
    let db = setup(dir.path());
    db.insert_buffered(T, &rows(&[(1, 10), (2, 20)])).unwrap();
    let project = || db.select(&["__row_id"]).from(T);
    let n = |v: Vec<RecordBatch>| v.iter().map(RecordBatch::num_rows).sum::<usize>();
    let hot = n(project().execute().await.unwrap());
    db.flush_hot_buffer(T).unwrap();
    let disk = n(project().execute().await.unwrap());
    let full = n(db.select_all(T).execute().await.unwrap());
    println!("id_only_hot={hot} id_only_disk={disk} full={full}");
    assert_eq!((hot, disk, full), (2, 2, 2));
}

#[tokio::test]
async fn limit_and_count_must_agree_for_equivalent_filters() {
    let dir = tempdir().unwrap();
    let db = setup(dir.path());
    db.insert(T, &rows(&[(1, 10), (2, 20)])).unwrap();
    let normal = db
        .select_all(T)
        .filter(Filter::between("id", 1, 2))
        .limit(1)
        .count()
        .await
        .unwrap();
    let or = db
        .select_all(T)
        .filter(Filter::eq("id", 1).or(Filter::eq("id", 2)))
        .limit(1)
        .count()
        .await
        .unwrap();
    println!("limited_count between={normal} or={or}");
    assert_eq!(normal, or);
}

#[tokio::test]
async fn hot_filter_must_be_a_subset_of_full_results() {
    let dir = tempdir().unwrap();
    let db = setup(dir.path());
    db.insert(T, &rows(&[(1, 10)])).unwrap();
    if db.insert_buffered(T, &rows(&[(1, 20)])).is_err() {
        return;
    }
    let before = all(&db).await;
    let filtered = db
        .select_all(T)
        .filter(Filter::eq("v", 20))
        .count()
        .await
        .unwrap();
    db.flush_hot_buffer(T).unwrap();
    let after = all(&db).await;
    println!("before={before:?} count_v20={filtered} after={after:?}");
    assert_eq!(filtered, before.iter().filter(|r| r.1 == 20).count() as i64);
    assert_eq!(before, after);
}

#[tokio::test]
async fn unrelated_insert_does_not_change_previous_multiplicity() {
    let dir = tempdir().unwrap();
    let db = setup(dir.path());
    if db.insert(T, &rows(&[(1, 10), (1, 11)])).is_err() {
        return;
    }
    let before = all(&db).await;
    db.insert(T, &rows(&[(2, 20)])).unwrap();
    let mut after = all(&db).await;
    println!("before={before:?} after={after:?}");
    after.retain(|r| r.0 == 1);
    assert_eq!(before, after);
}

#[tokio::test]
async fn controls_valid_changes_and_reopen() {
    let dir = tempdir().unwrap();
    let db = setup(dir.path());
    db.insert(T, &rows(&[(1, 10), (2, 20)])).unwrap();
    db.insert_buffered(T, &rows(&[(3, 30)])).unwrap();
    assert_eq!(all(&db).await, [(1, 10), (2, 20), (3, 30)]);
    db.flush_hot_buffer(T).unwrap();
    db.update_rows(T, &change(2, 35)).unwrap();
    db.delete_rows(T, &[key(1)]).unwrap();
    assert_eq!(
        db.select_all(T)
            .filter(Filter::eq("v", 35))
            .count()
            .await
            .unwrap(),
        1
    );
    assert_eq!(all(&db).await, [(2, 35), (3, 30)]);
    db.compact(T).unwrap();
    drop(db);
    assert_eq!(all(&open(dir.path())).await, [(2, 35), (3, 30)]);
}

#[tokio::test]
async fn controls_wal_without_corruption() {
    let dir = tempdir().unwrap();
    let db = setup(dir.path());
    for i in 1..=3 {
        db.insert_buffered(T, &rows(&[(i, i * 10)])).unwrap();
    }
    drop(db);
    assert_eq!(all(&open(dir.path())).await, [(1, 10), (2, 20), (3, 30)]);
}

#[tokio::test]
async fn redefining_chunk_width_must_not_hide_existing_rows() {
    let dir = tempdir().unwrap();
    let mut db = setup(dir.path());
    db.insert(T, &rows(&[(1, 10)])).unwrap();
    let before = db
        .select_all(T)
        .filter(Filter::eq("id", 1))
        .count()
        .await
        .unwrap();
    let accepted = db
        .create_table(
            schema(dir.path(), T, "Int64", false)
                .chunk_rows(2048)
                .build(),
        )
        .is_ok();
    drop(db);
    let db = open(dir.path());
    let full = all(&db).await;
    let after = db
        .select_all(T)
        .filter(Filter::eq("id", 1))
        .count()
        .await
        .unwrap();
    println!("redefinition_ok={accepted} full={full:?} id_eq_1={before}/{after}");
    assert_eq!(full, [(1, 10)]);
    assert_eq!((before, after), (1, 1));
}

#[tokio::test]
async fn failed_insert_must_not_publish_a_column_group() {
    let dir = tempdir().unwrap();
    let mut db = open(dir.path());
    db.create_table(
        schema(dir.path(), T, "Int64", false)
            .add_column_group(vec!["id"])
            .add_column_group(vec!["v"])
            .build(),
    )
    .unwrap();
    db.insert(T, &rows(&[(1, 10)])).unwrap();
    // The groups are visited in hash-map order. Try separate, distinct keys.
    // The count of any leaked rows is not expected to be deterministic.
    for id in 2..=25 {
        let missing_v = rows(&[(id, 1)]).project(&[0]).unwrap();
        assert!(db.insert(T, &missing_v).is_err());
    }
    drop(db);
    let db = open(dir.path());
    let ids = db
        .select(&["id"])
        .from(T)
        .execute()
        .await
        .unwrap()
        .iter()
        .map(RecordBatch::num_rows)
        .sum::<usize>();
    let full = all(&db).await;
    println!("rejected=24 projected_id={ids} full={full:?}");
    assert_eq!(full, [(1, 10)]);
    assert_eq!(ids, 1);
}

// Reproduce the README configuration with synthetic simultaneous readings at
// the sampling rates used by examples/telemetry_replay/hydraulic.rs.
type Reading = (i64, String, i64);

fn readings(second: i64) -> Vec<Reading> {
    let mut data = Vec::new();
    for tick in (second * 100)..((second + 1) * 100) {
        for sensor in 0..17 {
            let step = match sensor {
                0..=6 => 1,
                7 | 8 => 10,
                _ => 100,
            };
            if tick % step == 0 {
                data.push((tick, format!("s{sensor}"), sensor * 1000 + tick));
            }
        }
    }
    assert_eq!(data.len(), 728);
    data
}

fn as_batch(data: &[Reading]) -> RecordBatch {
    use arrow::array::StringArray;
    RecordBatch::try_from_iter([
        (
            "timestamp",
            Arc::new(Int64Array::from_iter_values(data.iter().map(|r| r.0))) as ArrayRef,
        ),
        (
            "sensor_id",
            Arc::new(StringArray::from_iter_values(
                data.iter().map(|r| r.1.as_str()),
            )) as ArrayRef,
        ),
        (
            "value",
            Arc::new(Int64Array::from_iter_values(data.iter().map(|r| r.2))) as ArrayRef,
        ),
    ])
    .unwrap()
}

async fn read_events(db: &ChunkDb) -> Vec<Reading> {
    use arrow::array::StringArray;
    let mut out = Vec::new();
    for batch in db.select_all("events").execute().await.unwrap() {
        let col = |name| batch.column_by_name(name).unwrap().as_any();
        let ts = col("timestamp").downcast_ref::<Int64Array>().unwrap();
        let sensor = col("sensor_id").downcast_ref::<StringArray>().unwrap();
        let val = col("value").downcast_ref::<Int64Array>().unwrap();
        out.extend(
            (0..batch.num_rows()).map(|i| (ts.value(i), sensor.value(i).to_owned(), val.value(i))),
        );
    }
    out.sort_unstable();
    out
}

async fn simultaneous_events(timestamp_key: bool) {
    let dir = tempdir().unwrap();
    let mut db = open(dir.path());
    let config = TableBuilder::new("events", dir.path().to_str().unwrap())
        .add_column("timestamp", "Int64", false)
        .add_column("sensor_id", "Utf8", false)
        .add_column("value", "Int64", true)
        .chunk_rows(1_000_000)
        .add_hash_dimension("sensor_id", 4)
        .max_cell_rows(100_000);
    let config = if timestamp_key {
        config.with_primary_key_as_row_id("timestamp")
    } else {
        config.with_snowflake_id()
    };
    db.create_table(config.build()).unwrap();
    let mut expected = readings(0);
    // Duplicate timestamps across distinct sensors: rejection is acceptable.
    if let Err(e) = db.insert("events", &as_batch(&expected)) {
        assert!(timestamp_key && read_events(&db).await.is_empty(), "{e}");
        return;
    }
    expected.sort_unstable();
    let first = read_events(&db).await;
    let second = readings(1);
    db.insert("events", &as_batch(&second)).unwrap();
    expected.extend(second);
    expected.sort_unstable();
    drop(db);
    let actual = read_events(&open(dir.path())).await;
    let retained = actual.iter().filter(|r| r.0 < 100).count();
    println!(
        "timestamp_key={timestamp_key} first={} retained_first={retained} total={} expected={}",
        first.len(),
        actual.len(),
        expected.len()
    );
    assert!(first == expected[..728]);
    assert!(actual == expected);
}

#[tokio::test]
async fn readme_timestamp_key_on_simultaneous_sensors() {
    simultaneous_events(true).await;
}

#[tokio::test]
async fn controls_generated_ids_on_simultaneous_sensors() {
    simultaneous_events(false).await;
}

#[test]
fn measure_branch_expansion() {
    use chunk_db::CompositeFilter;
    for n in [4, 8, 12] {
        let query = CompositeFilter::And(
            (0..n)
                .map(|i| {
                    let field = format!("v{i}");
                    Filter::eq(&field, 0).or(Filter::eq(&field, 1))
                })
                .collect(),
        );
        let branches = query.normalize();
        println!("or_pairs={n} branches={}", branches.len());
        assert_eq!(branches.len(), 1_usize << n);
    }
}

// Only the child calls process::exit immediately after success. The clean
// controls explicitly close the DB first. Every working directory is fresh.
#[tokio::test]
async fn acknowledged_operations_survive_process_exit() {
    use std::process::{self, Command};
    const CHILD: &str = "CHUNK_DB_REVIEW_CHILD";
    const ACK: i32 = 73;
    if let Ok(mode) = std::env::var(CHILD) {
        let path = std::env::current_dir().unwrap().join("fresh");
        fs::create_dir(&path).unwrap();
        let db = setup(&path);
        db.insert(T, &rows(&[(1, 10)])).unwrap();
        if mode.starts_with("update") {
            db.update_rows(T, &change(1, 35)).unwrap();
        } else if mode.starts_with("delete") {
            db.delete_rows(T, &[key(1)]).unwrap();
        } else {
            panic!("invalid child mode");
        }
        if mode.contains("_compact") {
            let stats = db.compact(T).unwrap();
            assert_eq!(stats.chunks_compacted, 1);
            assert_eq!(stats.patches_applied, 1);
            assert_eq!(db.patch_log().total_entries(), 0);
        }
        if mode.ends_with("_clean") {
            drop(db);
        }
        process::exit(ACK);
    }
    let mut failures = Vec::new();
    for mode in [
        "update",
        "delete",
        "update_compact_clean",
        "delete_compact_clean",
        "update_compact",
        "delete_compact",
    ] {
        let dir = tempdir().unwrap();
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "acknowledged_operations_survive_process_exit"])
            .env(CHILD, mode)
            .current_dir(dir.path())
            .output()
            .unwrap();
        assert_eq!(child.status.code(), Some(ACK), "{child:?}");
        let path = dir.path().join("fresh");
        let wal = fs::metadata(path.join("wal/patches.wal")).unwrap().len();
        let mut files = fs::read_dir(path.join(T).join("chunks"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<Vec<_>>();
        files.sort();
        let db = open(&path);
        let live = db.live_chunk_files(T).unwrap();
        let actual = all(&db).await;
        let expected = if mode.starts_with("update") {
            vec![(1, 35)]
        } else {
            Vec::new()
        };
        println!("after_exit mode={mode} wal_B={wal} files={files:?} live={live:?} rows={actual:?} expected={expected:?}");
        if actual != expected {
            failures.push(mode);
        }
    }
    assert!(failures.is_empty(), "failed modes: {failures:?}");
}

#[tokio::test]
async fn measure_active_and_superseded_files() {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let expected: Vec<_> = (0..8192).map(|id| (id, id * 10)).collect();
    for (width, refine) in [(8192, false), (512, false), (8192, true)] {
        let dir = tempdir().unwrap();
        let mut db = open(dir.path());
        let config = schema(dir.path(), T, "Int64", false).chunk_rows(width);
        let config = if refine {
            config.max_cell_rows(512)
        } else {
            config
        };
        db.create_table(config.build()).unwrap();
        db.insert(T, &rows(&expected)).unwrap();
        drop(db);
        let db = open(dir.path());
        assert_eq!(all(&db).await, expected);
        let chunks = dir.path().join(T).join("chunks");
        let live = db.live_chunk_files(T).unwrap();
        let mut byte_count = 0;
        let mut bloom_bytes = 0_i64;
        let mut groups = 0;
        for name in &live {
            let file = fs::File::open(chunks.join(name)).unwrap();
            byte_count += file.metadata().unwrap().len();
            let reader = SerializedFileReader::new(file).unwrap();
            for group in reader.metadata().row_groups() {
                groups += 1;
                for column in group.columns() {
                    bloom_bytes += i64::from(column.bloom_filter_length().unwrap_or_default());
                }
            }
        }
        let sizes = fs::read_dir(chunks)
            .unwrap()
            .map(|file| file.unwrap())
            .filter(|file| file.path().extension().is_some_and(|e| e == "parquet"))
            .map(|file| file.metadata().unwrap().len())
            .collect::<Vec<_>>();
        println!("rows=8192 width={width} refine={refine} live={} groups={groups} live_B={byte_count} bloom_B={bloom_bytes} files_before_gc={} parquet_B={}",live.len(),sizes.len(),sizes.iter().sum::<u64>());
    }
}
