//! Ownership, recovery and row identity across real filesystem boundaries.
use arrow::array::{ArrayRef, AsArray, Int64Array, StringArray, UInt64Array};
use arrow::datatypes::{Int64Type, UInt64Type};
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
        assert!(matches!(ChunkDb::open(path), Err(ChunkDbError::Incomplete(e))
            if e.contains("patches.wal is missing")));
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
    assert_eq!(current, "chunk_db format 2\n");

    for text in ["chunk_db format 3\n", "chunk_db format 4294967295\n", "", "1\n", "chunk_db\n"] {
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
        assert!(matches!(ChunkDb::open(path), Err(ChunkDbError::Incomplete(e))
            if e.contains("catalog is missing")));
        assert!(contents(dir.path()) == before, "{missing}");
        fs::rename(saved, dir.path().join(missing)).unwrap();
    }
    // Databases written before the marker existed are read and marked.
    fs::remove_file(&marker).unwrap();
    let db = ChunkDb::open(path).unwrap();
    assert_eq!(rows(&db, "t").await, [(0, 10)]);
    assert_eq!(fs::read_to_string(&marker).unwrap(), current);
}

fn copy(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// Keep the first `share` of a file, without the zeros that sled adds.
fn cut(file: &Path, share: f64) {
    let mut content = fs::read(file).unwrap();
    let used = content.iter().rposition(|&byte| byte != 0).unwrap() + 1;
    content.truncate((used as f64 * share) as usize);
    fs::write(file, content).unwrap();
}

#[tokio::test]
async fn an_incomplete_copy_is_refused_and_can_be_completed() {
    let dir = tempfile::tempdir().unwrap();
    let whole = dir.path().join("whole");
    let path = whole.to_str().unwrap();
    let backup = |name: &str| {
        let to = dir.path().join(name);
        copy(&whole, &to);
        to
    };
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(table("a", path).chunk_rows(2).build()).unwrap();
    db.insert("a", &explicit(&[(0, 0), (2, 2), (4, 4)])).unwrap();
    drop(db);
    let first = backup("first");
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(table("b", path).build()).unwrap();
    db.insert_buffered("b", &explicit(&[(10, 10)])).unwrap();
    drop(db);
    let second = backup("second");
    let db = ChunkDb::open(path).unwrap();
    db.insert("a", &explicit(&[(6, 6)])).unwrap();
    db.insert("b", &explicit(&[(12, 12)])).unwrap();
    db.update_rows("a", &explicit(&[(2, 20)])).unwrap();
    let file = db.live_chunk_files("a").unwrap()[0].clone();
    for table in ["a", "b"] {
        db.collect_garbage(table, Duration::ZERO).unwrap();
    }
    drop(db);
    let files = ["a", "b"].map(|table| whole.join(table).join("chunks"));
    assert_eq!(files.each_ref().map(|dir| fs::read_dir(dir).unwrap().count()), [4, 1]);

    let catalog = "catalog/versions/db";
    let file = &format!("a/chunks/{file}");
    // An older catalog next to the current files.
    let older = |to: &Path, from: &Path| {
        fs::remove_dir_all(to.join("catalog")).unwrap();
        copy(&from.join("catalog"), &to.join("catalog"));
    };
    type Damage<'a> = Box<dyn Fn(&Path) + 'a>;
    let mut cases: Vec<(&str, Damage)> = vec![
        ("catalog is missing", Box::new(|to| fs::remove_dir_all(to.join("catalog")).unwrap())),
        ("catalog is missing", Box::new(|to| fs::remove_file(to.join(catalog)).unwrap())),
        ("catalog is missing", Box::new(|to| {
            fs::remove_dir_all(to.join("catalog/versions")).unwrap();
            fs::create_dir(to.join("catalog/versions")).unwrap();
        })),
        ("catalog", Box::new(|to| older(to, &first))),
        ("catalog is older", Box::new(|to| older(to, &second))),
        // Table `b` had no file yet, only rows in the log.
        ("the log has changes", Box::new(|to| {
            older(to, &first);
            fs::remove_dir_all(to.join("a")).unwrap();
            fs::remove_dir_all(to.join("b")).unwrap();
            copy(&first.join("a"), &to.join("a"));
            fs::copy(second.join("wal/patches.wal"), to.join("wal/patches.wal")).unwrap();
        })),
        ("patches.wal is missing", Box::new(|to| fs::remove_dir_all(to.join("wal")).unwrap())),
        ("table \"a\" is missing", Box::new(|to| fs::remove_dir_all(to.join("a")).unwrap())),
        ("table \"a\" is missing", Box::new(|to| {
            fs::remove_dir_all(to.join("a/chunks")).unwrap();
        })),
        ("parquet is missing or cut", Box::new(|to| fs::remove_file(to.join(file)).unwrap())),
        ("and 3 more files are missing or cut", Box::new(|to| {
            fs::remove_dir_all(to.join("a/chunks")).unwrap();
            fs::create_dir(to.join("a/chunks")).unwrap();
        })),
    ];
    for share in [0.0, 0.001, 0.5, 0.999] {
        cases.push((file, Box::new(move |to| cut(&to.join(file), share))));
    }
    for (number, (message, damage)) in cases.iter().enumerate() {
        let to = backup(&format!("copy{number}"));
        damage(&to);
        let outside = |mut files: std::collections::BTreeMap<_, _>| {
            files.retain(|path: &std::path::PathBuf, _| !path.starts_with(to.join("catalog")));
            files
        };
        let before = outside(contents(&to));
        let error = ChunkDb::open(to.to_str().unwrap()).err();
        assert!(
            matches!(&error, Some(ChunkDbError::Incomplete(e)) if e.contains(message)),
            "case {number}, {message}: {error:?}"
        );
        assert!(outside(contents(&to)) == before, "case {number}, {message}");
        // Replacing everything with a whole copy is enough.
        for entry in fs::read_dir(&whole).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                let _ = fs::remove_dir_all(to.join(entry.file_name()));
                copy(&entry.path(), &to.join(entry.file_name()));
            }
        }
        let db = ChunkDb::open(to.to_str().unwrap()).unwrap();
        assert_eq!(rows(&db, "a").await, [(0, 0), (2, 20), (4, 4), (6, 6)]);
        assert_eq!(rows(&db, "b").await, [(10, 10), (12, 12)]);
    }

    // The end of the catalog can repeat what it already contains. A cut is
    // refused when it loses something, so an accepted copy has all the rows.
    let mut refused = 0;
    for step in 0..40 {
        let to = backup(&format!("cut{step}"));
        cut(&to.join(catalog), f64::from(step) / 40.0);
        match ChunkDb::open(to.to_str().unwrap()) {
            Ok(db) => {
                assert_eq!(rows(&db, "a").await, [(0, 0), (2, 20), (4, 4), (6, 6)]);
                assert_eq!(rows(&db, "b").await, [(10, 10), (12, 12)]);
            }
            Err(ChunkDbError::Incomplete(message)) => {
                assert!(message.starts_with("the catalog"), "{message}");
                refused += 1;
            }
            Err(error) => panic!("step {step}: {error}"),
        }
    }
    assert!(refused > 20, "{refused}");

    // A whole copy is accepted also if it is old, or next to other files.
    copy(&second.join("a"), &second.join("a.old"));
    let lost = second.join("lost+found");
    fs::create_dir(&lost).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&lost, fs::Permissions::from_mode(0o000)).unwrap();
    }
    let db = ChunkDb::open(second.to_str().unwrap()).unwrap();
    assert_eq!(rows(&db, "a").await, [(0, 0), (2, 2), (4, 4)]);
    assert_eq!(rows(&db, "b").await, [(10, 10)]);
}

/// The splits of an adaptive grid are one value of the catalog. If it goes
/// back to an older one, new rows would enter cells that no longer exist.
#[test]
fn an_adaptive_grid_with_older_splits_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let catalog = || sled::open(dir.path().join("catalog/versions")).unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    let grid = |table: TableBuilder| table.chunk_rows(1 << 20).max_cell_rows(8);
    db.create_table(grid(table("rows", path)).build()).unwrap();
    db.create_table(grid(table("hash", path)).add_hash_dimension("v", 2).build()).unwrap();
    let range = grid(table("range", path)).add_range_dimension("v", 1 << 20);
    db.create_table(range.build()).unwrap();
    let mut saved = vec![];
    for part in 0..4 {
        let ids = part * 16..part * 16 + 16;
        let rows: Vec<_> = ids.map(|id| (id, (id * id) as i64 * 97 - 50_000)).collect();
        for name in ["rows", "hash", "range"] {
            db.insert(name, &explicit(&rows)).unwrap();
        }
        drop(db);
        // An empty map is stored as its length, zero.
        let maps = catalog().iter().map(Result::unwrap).filter(|(key, value)| {
            (key.starts_with(b"__level_map__") || key.starts_with(b"__dimension_map__"))
                && **value != [0; 8]
        });
        saved.push(maps.collect::<std::collections::BTreeMap<_, _>>());
        db = ChunkDb::open(path).unwrap();
    }
    let stats = |name| db.adaptive_grid_stats(name).unwrap();
    let splits = [stats("rows").row_internal_cells, stats("hash").hash_splits];
    assert!(splits.iter().all(|&splits| splits > 2) && stats("range").range_splits > 2);
    drop(db);
    let current = saved.pop().unwrap();
    let mut refused = 0;
    for (key, value) in &current {
        let mut older = vec![None];
        older.extend(saved.iter().map(|maps| maps.get(key)));
        older.dedup();
        older.retain(|older| *older != Some(value));
        for older in older {
            match older {
                Some(older) => catalog().insert(key, older).unwrap(),
                None => catalog().remove(key).unwrap(),
            };
            assert!(matches!(ChunkDb::open(path), Err(ChunkDbError::Incomplete(e))
                if e.contains("is older than its files")));
            refused += 1;
        }
        catalog().insert(key, value).unwrap();
    }
    assert!(refused >= 9, "{refused}");
    ChunkDb::open(path).unwrap();
}

/// Rewrite the catalog as versions 0.5 and 0.6.0 did. Returns the number of
/// files that it records.
fn use_format_1_keys(root: &Path) -> usize {
    let db = sled::open(root.join("catalog/versions")).unwrap();
    let keys: Vec<_> = db.scan_prefix(b"__chunk_v2__").map(Result::unwrap).collect();
    for (key, version) in &keys {
        let rest = &key[b"__chunk_v2__".len()..];
        let colon = rest.iter().position(|&byte| byte == b':').unwrap();
        let length: usize = std::str::from_utf8(&rest[..colon]).unwrap().parse().unwrap();
        let (name, coord) = rest[colon + 1..].split_at(length);
        let old = [b"__chunk__", name, b"__", &coord[1..]].concat();
        assert!(db.insert(old, version).unwrap().is_none(), "two files share a key");
        db.remove(key).unwrap();
    }
    db.flush().unwrap();
    keys.len()
}

/// In format 1 the row bucket of `pumps` could pass for the end of the name
/// `pumps_`. Tables with the default settings reach it after 9.5 million rows.
#[tokio::test]
async fn similar_table_names_never_share_their_files() {
    let bucket = u64::from_le_bytes(*b"abcdef__");
    for (short, long, id, by_value) in [
        ("pumps", "pumps_", 95 * 100_000, false),
        ("pumps", "pumps_", 95 * 100_000 + 7, true),
        ("t", "t__abcdef", bucket, false),
        ("t", "t__abcdef", bucket, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let path = root.to_str().unwrap();
        let settings = |name: &str| {
            let table = if long == "pumps_" { table(name, path) } else { table(name, path).chunk_rows(1) };
            let hashed = by_value && name == short;
            if hashed { table.add_hash_dimension("v", 4).build() } else { table.build() }
        };
        let mut db = ChunkDb::open(path).unwrap();
        for name in [short, long] {
            db.create_table(settings(name)).unwrap();
        }
        db.insert(short, &explicit(&[(5, 50), (id, 10)])).unwrap();
        db.insert(long, &explicit(&[(8, 80), (id + 1, 20)])).unwrap();
        db.delete_rows(short, &[5]).unwrap();
        drop(db);
        let marker = root.join("FORMAT");
        for old in ["", "none", "", "chunk_db format 1\n", "", "chunk_db format 2\n"] {
            // The last case is a crash between the new FORMAT and the new keys.
            if !old.is_empty() {
                assert_eq!(use_format_1_keys(root), 4);
                fs::remove_file(&marker).unwrap();
                if old != "none" {
                    fs::write(&marker, old).unwrap();
                }
            }
            let db = ChunkDb::open(path).unwrap();
            for (name, expected) in
                [(short, vec![(id, 10)]), (long, vec![(8, 80), (id + 1, 20)])]
            {
                assert_eq!(db.collect_garbage(name, Duration::ZERO).unwrap().files_removed, 0);
                assert_eq!(rows(&db, name).await, expected);
                assert_eq!(db.live_chunk_files(name).unwrap().len(), 2);
            }
            drop(db);
            assert_eq!(fs::read_to_string(&marker).unwrap(), "chunk_db format 2\n");
            let catalog = sled::open(root.join("catalog/versions")).unwrap();
            assert_eq!(catalog.scan_prefix(b"__chunk__").count(), 0);
            assert_eq!(catalog.scan_prefix(b"__chunk_v2__").count(), 4);
        }
    }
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
// the allocator. There was no FORMAT file yet.
fn legacy_counter(root: &Path, next: Option<u64>) {
    fs::remove_file(root.join("FORMAT")).unwrap();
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

/// Version 0.5 stored buffered rows with the schema of their batch, where a
/// column without nulls was not nullable.
#[tokio::test]
async fn rows_buffered_by_an_older_version_can_become_null() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    let nullable = TableBuilder::new("t", path).add_column("v", "Int64", true);
    db.create_table(nullable.with_snowflake_id().build()).unwrap();
    let older = explicit(&[(0, 10), (1, 20), (2, 30)]);
    assert!(!older.schema().field(1).is_nullable());
    db.patch_log().record(b"hot:t", 1, PatchOp::Insert(older)).unwrap();
    drop(db);
    let values = |db: &ChunkDb| {
        let batches = futures::executor::block_on(db.select_all("t").execute()).unwrap();
        let mut rows: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                let ids = batch["__row_id"].as_primitive::<UInt64Type>().iter().flatten();
                ids.zip(batch["v"].as_primitive::<Int64Type>()).collect::<Vec<_>>()
            })
            .collect();
        rows.sort_unstable();
        rows
    };
    let change = |id: u64, v: Option<i64>| {
        let ids = Arc::new(UInt64Array::from(vec![id])) as ArrayRef;
        let column = Arc::new(Int64Array::from(vec![v])) as ArrayRef;
        RecordBatch::try_from_iter_with_nullable([("__row_id", ids, false), ("v", column, true)])
            .unwrap()
    };
    let mut db = ChunkDb::open(path).unwrap();
    for reopen in [false, true] {
        if reopen {
            drop(db);
            db = ChunkDb::open(path).unwrap();
        }
        db.update_rows("t", &change(0, None)).unwrap();
        assert_eq!(values(&db)[0], (0, None));
        db.update_rows("t", &change(0, Some(11))).unwrap();
        db.update_rows("t", &change(0, None)).unwrap();
        db.update_rows("t", &change(1, Some(21))).unwrap();
    }
    db.delete_rows("t", &[2]).unwrap();
    let expected = [(0, None), (1, Some(21))];
    assert_eq!(values(&db), expected);
    db.flush_hot_buffer("t").unwrap();
    assert_eq!(values(&db), expected);
    db.update_rows("t", &change(0, Some(12))).unwrap();
    assert_eq!(values(&db)[0], (0, Some(12)));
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
