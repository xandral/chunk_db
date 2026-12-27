//! Ownership, recovery and row identity across real filesystem boundaries.
use arrow::array::{ArrayRef, Int64Array, StringArray, UInt64Array};
use chunk_db::write::{PatchLog, PatchOp};
use chunk_db::{ChunkDb, ChunkDbError, Filter, RecordBatch, TableBuilder};
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

fn table(name: &str, path: &str) -> TableBuilder {
    TableBuilder::new(name, path)
        .add_column("v", "Int64", false)
        .with_snowflake_id()
}

fn automatic(v: i64) -> RecordBatch {
    RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(vec![v])) as ArrayRef)]).unwrap()
}

fn explicit(rows: &[(u64, i64)]) -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "__row_id",
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.0))) as ArrayRef,
        ),
        (
            "v",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))) as ArrayRef,
        ),
    ])
    .unwrap()
}

async fn rows(db: &ChunkDb, table: &str) -> Vec<(u64, i64)> {
    let mut result = Vec::new();
    for batch in db.select_all(table).execute().await.unwrap() {
        let ids = batch
            .column_by_name("__row_id")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let values = batch
            .column_by_name("v")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        result.extend((0..batch.num_rows()).map(|i| (ids.value(i), values.value(i))));
    }
    result.sort_unstable();
    result
}

#[tokio::test]
async fn names_may_only_coexist_when_the_volume_gives_them_distinct_directories() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(table("Readings", path).build()).unwrap();
    db.insert("Readings", &automatic(10)).unwrap();
    let reader = db.create_executor("Readings").unwrap();
    let alias = dir.path().join("readings/chunks").is_dir();
    let other = table("readings", path).build();
    let created = db.create_table(other.clone());
    if alias {
        assert!(matches!(created, Err(ChunkDbError::Config(_))));
        assert!(db.collect_garbage("readings", Duration::ZERO).is_err());
    } else {
        created.unwrap();
        db.insert("readings", &automatic(20)).unwrap();
        db.collect_garbage("readings", Duration::ZERO).unwrap();
        assert_eq!(rows(&db, "readings").await, [(1, 20)]);
    }
    assert_eq!(reader.sum(&[], "v").await.unwrap(), 10);
    drop((reader, db));
    let db = ChunkDb::open(path).unwrap();
    assert_eq!(rows(&db, "Readings").await, [(0, 10)]);
    drop(db);
    if alias {
        // A pre-fix catalog may already register both aliases.
        let catalog = chunk_db::VersionCatalog::open(dir.path().join("catalog/versions")).unwrap();
        catalog.save_table_config(&other).unwrap();
        drop(catalog);
        assert!(matches!(ChunkDb::open(path), Err(ChunkDbError::Config(_))));
    }
}

#[cfg(unix)]
#[tokio::test]
async fn gc_refuses_a_replaced_or_redirected_chunk_directory() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    for name in ["a", "b"] {
        db.create_table(table(name, path).build()).unwrap();
        db.insert(name, &automatic(10)).unwrap();
    }
    let a = dir.path().join("a/chunks");
    let b = dir.path().join("b/chunks");
    let saved = dir.path().join("original");
    fs::rename(&b, &saved).unwrap();
    fs::rename(&a, &b).unwrap();
    assert!(db.collect_garbage("b", Duration::ZERO).is_err());
    fs::rename(&b, &a).unwrap();
    std::os::unix::fs::symlink(&a, &b).unwrap();
    assert!(db.collect_garbage("b", Duration::ZERO).is_err());
    assert_eq!(rows(&db, "a").await, [(0, 10)]);
    drop(db);
    assert!(ChunkDb::open(path).is_err());
    fs::remove_file(&b).unwrap();
    fs::rename(&saved, &b).unwrap();
    let db = ChunkDb::open(path).unwrap();
    assert_eq!(rows(&db, "a").await, [(0, 10)]);
    assert_eq!(rows(&db, "b").await, [(1, 10)]);
}

#[tokio::test]
async fn wal_lock_survives_checkpoint_and_the_database_handle() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let wal = dir.path().join("wal/patches.wal");
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(table("t", path).build()).unwrap();
    db.insert("t", &automatic(10)).unwrap();
    let handle = db.patch_log().clone();
    handle.checkpoint().unwrap();
    assert!(PatchLog::with_wal(&wal).is_err());
    drop(db);
    assert!(matches!(ChunkDb::open(path), Err(ChunkDbError::Io(e))
        if e.kind() == std::io::ErrorKind::WouldBlock));
    handle.checkpoint().unwrap();
    assert!(PatchLog::with_wal(&wal).is_err());
    drop(handle);
    let db = ChunkDb::open(path).unwrap();
    db.update_rows("t", &explicit(&[(0, 35)])).unwrap();
    db.patch_log().checkpoint().unwrap();
    assert!(PatchLog::with_wal(&wal).is_err());
    drop(db);
    assert_eq!(rows(&ChunkDb::open(path).unwrap(), "t").await, [(0, 35)]);
}

#[tokio::test]
async fn incomplete_restore_fails_without_recreating_the_wal() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(table("t", path).build()).unwrap();
    db.insert("t", &automatic(10)).unwrap();
    db.update_rows("t", &explicit(&[(0, 35)])).unwrap();
    db.insert_buffered("t", &automatic(20)).unwrap();
    drop(db);
    for missing in ["wal/patches.wal", "wal"] {
        let source = dir.path().join(missing);
        let backup = dir.path().join("saved");
        fs::rename(&source, &backup).unwrap();
        assert!(
            matches!(ChunkDb::open(path), Err(ChunkDbError::Serialization(e))
            if e.contains("missing WAL"))
        );
        assert!(!source.exists());
        fs::rename(backup, source).unwrap();
    }
    let db = ChunkDb::open(path).unwrap();
    assert_eq!(rows(&db, "t").await, [(0, 35), (1, 20)]);
    db.compact("t").unwrap();
    drop(db);
    assert_eq!(
        fs::metadata(dir.path().join("wal/patches.wal"))
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        rows(&ChunkDb::open(path).unwrap(), "t").await,
        [(0, 35), (1, 20)]
    );
}

/// Every file below a directory, with its content.
fn contents(root: &Path) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
    let mut files = std::collections::BTreeMap::new();
    for entry in fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(contents(&path));
            files.insert(path, vec![]);
        } else {
            let content = fs::read(&path).unwrap();
            files.insert(path, content);
        }
    }
    files
}

#[tokio::test]
async fn an_unsupported_or_partial_database_is_refused_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let marker = dir.path().join("FORMAT");
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(table("t", path).build()).unwrap();
    db.insert_buffered("t", &automatic(10)).unwrap();
    drop(db);
    let current = fs::read_to_string(&marker).unwrap();
    assert_eq!(current, "chunk_db format 1\n");

    for text in ["chunk_db format 2\n", "chunk_db format 4294967295\n", "", "1\n", "chunk_db\n"] {
        fs::write(&marker, text).unwrap();
        let before = contents(dir.path());
        assert!(matches!(ChunkDb::open(path), Err(ChunkDbError::Config(_))), "{text:?}");
        assert!(contents(dir.path()) == before, "{text:?}");
    }
    fs::write(&marker, &current).unwrap();
    // A copy without its catalog must not become a new, empty database.
    let backup = tempfile::tempdir().unwrap();
    for missing in ["catalog/versions", "catalog"] {
        let saved = backup.path().join("saved");
        fs::rename(dir.path().join(missing), &saved).unwrap();
        let before = contents(dir.path());
        assert!(matches!(ChunkDb::open(path), Err(ChunkDbError::Serialization(e))
            if e.contains("missing catalog")));
        assert!(contents(dir.path()) == before, "{missing}");
        fs::rename(saved, dir.path().join(missing)).unwrap();
    }
    // Databases written before the marker existed are read and marked.
    fs::remove_file(&marker).unwrap();
    let db = ChunkDb::open(path).unwrap();
    assert_eq!(rows(&db, "t").await, [(0, 10)]);
    assert_eq!(fs::read_to_string(&marker).unwrap(), current);
}

#[tokio::test]
async fn an_interrupted_table_creation_can_be_repeated() {
    // What a crash can leave, in the order of creation.
    let steps: [&[&str]; 4] = [
        &["t/"],
        &["t/", "t/chunks/"],
        &["t/", "t/chunks/", "t/manifest.json.tmp"],
        &["t/", "t/chunks/", "t/manifest.json"],
    ];
    for leftovers in steps {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        drop(ChunkDb::open(path).unwrap());
        for name in leftovers {
            let leftover = dir.path().join(name);
            if name.ends_with('/') {
                fs::create_dir(leftover).unwrap();
            } else {
                fs::write(leftover, "{").unwrap();
            }
        }
        let mut db = ChunkDb::open(path).unwrap();
        db.create_table(table("t", path).build()).unwrap();
        // Repeating a finished creation is not an error either.
        db.create_table(table("t", path).build()).unwrap();
        db.insert("t", &automatic(10)).unwrap();
        drop(db);
        assert_eq!(rows(&ChunkDb::open(path).unwrap(), "t").await, [(0, 10)]);
    }
}

#[tokio::test]
async fn a_new_table_never_takes_a_directory_in_use() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(table("Empty", path).build()).unwrap();
    fs::create_dir_all(dir.path().join("notes/chunks")).unwrap();
    fs::write(dir.path().join("notes/todo.txt"), "keep").unwrap();
    fs::create_dir_all(dir.path().join("orphan/chunks")).unwrap();
    fs::write(dir.path().join("orphan/chunks/chunk_r0_c0_v1.parquet"), "keep").unwrap();
    fs::write(dir.path().join("file"), "keep").unwrap();
    let mut names = vec!["catalog", "wal", "notes", "orphan", "file", "FORMAT"];
    if dir.path().join("empty").exists() {
        // This volume ignores case: the directory belongs to "Empty".
        names.push("empty");
    }
    let before = contents(dir.path());
    for name in names {
        assert!(db.create_table(table(name, path).build()).is_err(), "{name}");
        assert!(db.insert(name, &automatic(1)).is_err(), "{name}");
    }
    assert!(contents(dir.path()) == before);
    db.insert("Empty", &automatic(10)).unwrap();
    assert_eq!(rows(&db, "Empty").await, [(0, 10)]);
}

#[tokio::test]
async fn rejected_explicit_ids_do_not_consume_the_global_allocator() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(table("a", path).add_range_dimension("v", 10).build())
        .unwrap();
    db.create_table(table("b", path).build()).unwrap();
    db.insert("a", &automatic(10)).unwrap();
    for id in [u64::MAX, u64::MAX - 1, 1000] {
        let conflicting = explicit(&[(0, 20), (id, 30)]);
        assert!(db.insert_buffered("a", &conflicting).is_err());
        assert!(db.insert("a", &conflicting).is_err());
    }
    let invalid = explicit(&[(u64::MAX, 42)]);
    assert!(db.insert("a", &invalid).is_err());
    assert!(db.insert_buffered("a", &invalid).is_err());
    db.insert("b", &automatic(30)).unwrap();
    db.insert_buffered("a", &explicit(&[(5, 50)])).unwrap();
    assert!(db
        .insert_buffered("a", &explicit(&[(5, 50), (1000, 60)]))
        .is_err());
    db.insert_buffered("b", &automatic(60)).unwrap();
    drop(db);
    let db = ChunkDb::open(path).unwrap();
    db.insert_buffered("b", &automatic(70)).unwrap();
    assert_eq!(rows(&db, "a").await, [(0, 10), (5, 50)]);
    assert_eq!(rows(&db, "b").await, [(1, 30), (6, 60), (7, 70)]);
}

// Model the catalog left by 0b63847, where explicit inserts did not update
// the allocator. The separate review fixture also exercises its original WAL.
fn legacy_counter(root: &Path, next: Option<u64>) {
    let db = sled::open(root.join("catalog/versions")).unwrap();
    db.remove("__snowflake_reconciled_v1__").unwrap();
    if let Some(next) = next {
        db.insert("__next_row_id__", &next.to_be_bytes()).unwrap();
    } else {
        db.remove("__next_row_id__").unwrap();
    }
    db.flush().unwrap();
}

#[test]
fn legacy_collision_aborts_before_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(table("t", path).build()).unwrap();
    db.insert("t", &explicit(&[(0, 10)])).unwrap();
    // Simulate the legacy writer reusing a live ID in the hot buffer.
    db.patch_log()
        .record(b"hot:t", 2, PatchOp::Insert(explicit(&[(0, 20)])))
        .unwrap();
    drop(db);
    legacy_counter(dir.path(), Some(1));
    let wal = dir.path().join("wal/patches.wal");
    let original = fs::read(&wal).unwrap();
    assert!(
        matches!(ChunkDb::open(path), Err(ChunkDbError::Serialization(e))
        if e.contains("duplicate Snowflake ID 0"))
    );
    assert_eq!(fs::read(wal).unwrap(), original);
}

#[tokio::test]
async fn legacy_allocator_reconciles_base_and_hot_ids_once_across_tables() {
    for (old_next, expected) in [(None, 42), (Some(1), 42), (Some(100), 100)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut db = ChunkDb::open(path).unwrap();
        for name in ["base", "hot", "other"] {
            db.create_table(table(name, path).chunk_rows(4).build())
                .unwrap();
        }
        db.insert("base", &explicit(&[(0, 10), (40, 20)])).unwrap();
        db.insert_buffered("hot", &explicit(&[(41, 30)])).unwrap();
        drop(db);
        legacy_counter(dir.path(), old_next);
        let db = ChunkDb::open(path).unwrap();
        db.insert_buffered("other", &automatic(40)).unwrap();
        db.insert("base", &automatic(50)).unwrap();
        db.insert_buffered("hot", &automatic(60)).unwrap();
        db.flush_hot_buffer("hot").unwrap();
        drop(db);
        let db = ChunkDb::open(path).unwrap();
        assert_eq!(rows(&db, "other").await, [(expected, 40)]);
        assert_eq!(
            rows(&db, "base").await,
            [(0, 10), (40, 20), (expected + 1, 50)]
        );
        assert_eq!(rows(&db, "hot").await, [(41, 30), (expected + 2, 60)]);
    }
}

#[tokio::test]
async fn failed_legacy_scan_keeps_the_log_and_retries_before_allocating() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(table("t", path).build()).unwrap();
    db.insert("t", &explicit(&[(9, 10)])).unwrap();
    db.insert_buffered("t", &explicit(&[(1, 20)])).unwrap();
    let file = dir
        .path()
        .join("t/chunks")
        .join(&db.live_chunk_files("t").unwrap()[0]);
    drop(db);
    legacy_counter(dir.path(), None);
    let wal = dir.path().join("wal/patches.wal");
    let contents = fs::read(&wal).unwrap();
    let saved = dir.path().join("saved");
    fs::rename(&file, &saved).unwrap();
    assert!(ChunkDb::open(path).is_err());
    assert_eq!(fs::read(&wal).unwrap(), contents);
    fs::rename(saved, file).unwrap();
    let db = ChunkDb::open(path).unwrap();
    db.insert("t", &automatic(30)).unwrap();
    assert_eq!(rows(&db, "t").await, [(1, 20), (9, 10), (10, 30)]);
}

#[tokio::test]
async fn committed_explicit_ids_survive_reopen_before_any_generated_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(table("a", path).build()).unwrap();
    db.create_table(table("b", path).build()).unwrap();
    db.insert("a", &explicit(&[(9, 10)])).unwrap();
    drop(db);
    let db = ChunkDb::open(path).unwrap();
    db.insert("b", &automatic(20)).unwrap();
    db.insert_buffered("a", &explicit(&[(19, 30)])).unwrap();
    drop(db);
    let db = ChunkDb::open(path).unwrap();
    db.insert_buffered("b", &automatic(40)).unwrap();
    db.compact("a").unwrap();
    drop(db);
    let db = ChunkDb::open(path).unwrap();
    assert_eq!(rows(&db, "a").await, [(9, 10), (19, 30)]);
    assert_eq!(rows(&db, "b").await, [(10, 20), (20, 40)]);
}

#[tokio::test]
async fn an_id_deleted_from_the_buffer_is_not_generated_again() {
    // With no surviving row, only the deleted one records that 100 was used.
    for (reopen, survivor) in [(false, true), (true, true), (false, false), (true, false)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut db = ChunkDb::open(path).unwrap();
        db.create_table(table("t", path).build()).unwrap();
        db.insert_buffered("t", &explicit(&[(5, 50), (100, 1000)]))
            .unwrap();
        db.delete_rows("t", &[100]).unwrap();
        if !survivor {
            db.delete_rows("t", &[5]).unwrap();
        }
        if reopen {
            drop(db);
            db = ChunkDb::open(path).unwrap();
        }
        db.flush_hot_buffer("t").unwrap();
        drop(db);
        let db = ChunkDb::open(path).unwrap();
        db.insert_buffered("t", &automatic(7)).unwrap();
        let mut expected = vec![(5, 50), (101, 7)];
        expected.retain(|row| survivor || row.0 != 5);
        assert_eq!(rows(&db, "t").await, expected);
    }
}

#[tokio::test]
async fn integer_keys_keep_identity_across_buffer_update_and_reopen() {
    for bits in [8, 16, 32, 64] {
        for signed in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().to_str().unwrap();
            let mut db = ChunkDb::open(path).unwrap();
            let ty = format!("{}Int{bits}", if signed { "" } else { "U" });
            let config = TableBuilder::new("t", path)
                .add_primary_key("k", &ty)
                .add_column("v", "Int64", false)
                .build();
            let schema = config.arrow_schema();
            db.create_table(config).unwrap();
            let (raw, ids, filter) = if signed {
                let low = i64::MIN >> (64 - bits);
                let ordered = |x: i64| (x as u64) ^ (1 << 63);
                (
                    Arc::new(Int64Array::from(vec![low, !low])) as ArrayRef,
                    [ordered(low), ordered(!low)],
                    Filter::eq("k", low),
                )
            } else {
                let high = u64::MAX >> (64 - bits);
                (
                    Arc::new(UInt64Array::from(vec![0, high])) as ArrayRef,
                    [0, high],
                    Filter::eq("k", 0u64),
                )
            };
            let keys = arrow::compute::cast(&raw, schema.field_with_name("k").unwrap().data_type())
                .unwrap();
            let batch = RecordBatch::try_from_iter([
                ("k", keys.clone()),
                ("v", Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef),
            ])
            .unwrap();
            db.insert_buffered("t", &batch).unwrap();
            assert_eq!(rows(&db, "t").await, [(ids[0], 10), (ids[1], 20)], "{ty}");
            db.flush_hot_buffer("t").unwrap();
            let update = |ids: [u64; 2]| {
                RecordBatch::try_from_iter([
                    (
                        "__row_id",
                        Arc::new(UInt64Array::from(ids.to_vec())) as ArrayRef,
                    ),
                    ("k", keys.clone()),
                    ("v", Arc::new(Int64Array::from(vec![30, 40])) as ArrayRef),
                ])
                .unwrap()
            };
            assert!(db.update_rows("t", &update([ids[1], ids[0]])).is_err());
            db.update_rows("t", &update(ids)).unwrap();
            db.compact("t").unwrap();
            drop(db);
            let db = ChunkDb::open(path).unwrap();
            assert_eq!(rows(&db, "t").await, [(ids[0], 30), (ids[1], 40)], "{ty}");
            assert_eq!(
                db.select_all("t").filter(filter).sum("v").await.unwrap(),
                30,
                "{ty}"
            );
        }
    }
}

#[test]
fn competing_local_and_row_splits_have_stable_topology() {
    // Both cells overflow. One can split locally, the other only by row.
    let labels = [0, 1, 2].map(|bucket| {
        (0..1000)
            .map(|i| format!("s{i}"))
            .find(|s| xxhash_rust::xxh3::xxh3_64(s.as_bytes()) % 4 == bucket)
            .unwrap()
    });
    let ids: Vec<u64> = (0..8).chain(16..24).collect();
    let sensors = StringArray::from_iter_values(ids.iter().map(|&id| {
        let index = if id % 16 >= 4 {
            1
        } else {
            2 * (id as usize % 2)
        };
        labels[index].as_str()
    }));
    let data = RecordBatch::try_from_iter([
        ("id", Arc::new(UInt64Array::from(ids)) as ArrayRef),
        ("sensor", Arc::new(sensors) as ArrayRef),
    ])
    .unwrap();
    for _ in 0..4 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut db = ChunkDb::open(path).unwrap();
        db.create_table(
            TableBuilder::new("t", path)
                .add_primary_key("id", "UInt64")
                .add_column("sensor", "Utf8", false)
                .chunk_rows(32)
                .max_cell_rows(6)
                .add_hash_dimension("sensor", 2)
                .build(),
        )
        .unwrap();
        db.insert("t", &data).unwrap();
        drop(db);
        let stats = ChunkDb::open(path)
            .unwrap()
            .adaptive_grid_stats("t")
            .unwrap();
        assert_eq!(
            (
                stats.physical_chunks,
                stats.row_internal_cells,
                stats.hash_splits
            ),
            (4, 1, 0)
        );
    }
}
