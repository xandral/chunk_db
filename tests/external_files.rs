//! `manifest.json` is the contract with programs that read the Parquet files
//! directly. These tests read them without the library's query path.
use arrow::array::{ArrayRef, AsArray, Int64Array, UInt64Array};
use arrow::datatypes::{Int64Type, UInt64Type};
use chunk_db::write::StreamConfig;
use chunk_db::{ChunkDb, ChunkDbError, RecordBatch, TableBuilder};
use futures::executor::block_on;
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

const T: &str = "samples";
const HOUR: Duration = Duration::from_secs(3600);

fn batch(rows: &[(i64, i64)]) -> RecordBatch {
    let keys = rows.iter().map(|row| row.0 as u64 ^ (1 << 63));
    RecordBatch::try_from_iter([
        ("__row_id", Arc::new(UInt64Array::from_iter_values(keys)) as ArrayRef),
        ("id", Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))) as ArrayRef),
        ("v", Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))) as ArrayRef),
    ])
    .unwrap()
}

fn create(path: &str, max_cell_rows: Option<u64>) -> ChunkDb {
    let mut db = ChunkDb::open(path).unwrap();
    let mut table = TableBuilder::new(T, path)
        .add_column("id", "Int64", false)
        .add_column("v", "Int64", false)
        .chunk_rows(4)
        .with_primary_key_as_row_id("id");
    if let Some(rows) = max_cell_rows {
        table = table.chunk_rows(1 << 20).max_cell_rows(rows);
    }
    db.create_table(table.build()).unwrap();
    db
}

fn manifest(root: &Path) -> serde_json::Value {
    let bytes = std::fs::read(root.join(T).join("manifest.json")).unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

fn listed(root: &Path) -> Vec<PathBuf> {
    let manifest = manifest(root);
    let files = manifest["files"].as_array().unwrap();
    files.iter().map(|file| root.join(T).join(file["path"].as_str().unwrap())).collect()
}

fn read(files: &[PathBuf]) -> Vec<(i64, i64)> {
    let mut rows = Vec::new();
    for file in files {
        let reader = ParquetRecordBatchReader::try_new(File::open(file).unwrap(), 1024).unwrap();
        for batch in reader {
            let batch = batch.unwrap();
            let column = |name| batch[name].as_primitive::<Int64Type>().values().to_vec();
            rows.extend(column("id").into_iter().zip(column("v")));
        }
    }
    rows.sort_unstable();
    rows
}

#[test]
fn the_manifest_follows_every_publication_and_reads_each_row_once() {
    for max_cell_rows in [None, Some(3)] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let db = create(root.to_str().unwrap(), max_cell_rows);
        let read_all = || read(&listed(&root));
        assert_eq!(manifest(&root)["version"], 0);
        assert_eq!(read_all(), []);

        let rows: Vec<_> = (0..12).map(|id| (id, 10 * id)).collect();
        db.insert(T, &batch(&rows)).unwrap();
        assert_eq!(read_all(), rows);
        let version = manifest(&root)["version"].as_u64().unwrap();
        assert!(version > 0);

        // Changes appear with the files that contain them.
        db.insert_buffered(T, &batch(&[(12, 120)])).unwrap();
        db.update_rows(T, &batch(&[(3, -3)])).unwrap();
        db.delete_rows(T, &[7 ^ (1 << 63)]).unwrap();
        assert_eq!(read_all(), rows);
        assert_eq!(manifest(&root)["version"], version);
        db.compact(T).unwrap();
        let mut expected = rows.clone();
        expected[3].1 = -3;
        expected.remove(7);
        expected.push((12, 120));
        assert_eq!(read_all(), expected);
        assert!(manifest(&root)["version"].as_u64().unwrap() > version);

        // The directory still holds the replaced files: reading all of it
        // returns more rows than the table has.
        let directory: Vec<_> = std::fs::read_dir(root.join(T).join("chunks"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        assert!(read(&directory).len() > expected.len());
        db.collect_garbage(T, Duration::ZERO).unwrap();
        assert_eq!(read_all(), expected);
        let mut names: Vec<_> = db.live_chunk_files(T).unwrap();
        names.sort_unstable();
        let mut paths = listed(&root);
        paths.sort_unstable();
        assert!(paths.iter().map(|path| path.file_name().unwrap().to_str().unwrap()).eq(&names));
    }
}

#[test]
fn gc_counts_the_age_from_the_moment_a_file_leaves_the_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let db = create(root.to_str().unwrap(), None);
    db.insert(T, &batch(&[(0, 1), (4, 2)])).unwrap();
    let before = listed(&root);
    // Written long ago, and current until now.
    for file in &before {
        let file = File::options().write(true).open(file).unwrap();
        file.set_modified(SystemTime::now() - 48 * HOUR).unwrap();
    }
    db.insert(T, &batch(&[(1, 3)])).unwrap();
    let after = listed(&root);
    let replaced: Vec<_> = before.iter().filter(|file| !after.contains(file)).collect();
    assert_eq!((before.len(), after.len(), replaced.len()), (2, 2, 1));
    // A program that has just read the previous manifest can still open it.
    let kept = db.collect_garbage(T, HOUR).unwrap();
    assert_eq!((kept.files_removed, kept.files_kept_young), (0, 1));
    assert_eq!(read(&before), [(0, 1), (4, 2)]);
    let file = File::options().write(true).open(replaced[0]).unwrap();
    file.set_modified(SystemTime::now() - 2 * HOUR).unwrap();
    assert_eq!(db.collect_garbage(T, HOUR).unwrap().files_removed, 1);
    assert!(!replaced[0].exists());
    assert_eq!(read(&after), [(0, 1), (1, 3), (4, 2)]);
}

#[test]
fn a_missing_stale_or_damaged_manifest_is_rebuilt_on_open() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let path = root.to_str().unwrap();
    let file = root.join(T).join("manifest.json");
    let db = create(path, None);
    db.insert(T, &batch(&[(0, 1)])).unwrap();
    let stale = std::fs::read(&file).unwrap();
    db.insert(T, &batch(&[(1, 2)])).unwrap();
    drop(db);
    for content in [None, Some(stale), Some(vec![]), Some(b"{\"format\":".to_vec())] {
        match content {
            Some(content) => std::fs::write(&file, content).unwrap(),
            None => std::fs::remove_file(&file).unwrap(),
        }
        let db = ChunkDb::open(path).unwrap();
        assert_eq!(read(&listed(&root)), [(0, 1), (1, 2)]);
        drop(db);
    }
    // An unchanged one is left alone.
    let modified = std::fs::metadata(&file).unwrap().modified().unwrap();
    drop(ChunkDb::open(path).unwrap());
    assert_eq!(std::fs::metadata(&file).unwrap().modified().unwrap(), modified);
}

/// The rows as the library reads them.
fn internal(db: &ChunkDb) -> Vec<(i64, i64)> {
    let mut rows = vec![];
    for batch in block_on(db.select(&["id", "v"]).from(T).execute()).unwrap() {
        let column = |name| batch[name].as_primitive::<Int64Type>().values().to_vec();
        rows.extend(column("id").into_iter().zip(column("v")));
    }
    rows.sort_unstable();
    rows
}

#[test]
fn a_list_that_cannot_be_updated_is_reported_and_loses_no_listed_file() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let db = create(root.to_str().unwrap(), None);
    db.insert(T, &batch(&[(0, 1)])).unwrap();
    let before = listed(&root);
    // A directory in the place of the temporary file makes it unwritable.
    let obstacle = root.join(T).join("manifest.json.tmp");
    std::fs::create_dir(&obstacle).unwrap();
    // After an error the caller would add the rows again.
    db.insert(T, &batch(&[(1, 2)])).unwrap();
    db.insert_buffered(T, &batch(&[(2, 3)])).unwrap();
    // These can be repeated, and promise files that other programs can find.
    let outdated = |result: Result<(), ChunkDbError>| {
        assert!(matches!(result, Err(ChunkDbError::Manifest { table, .. }) if table == T));
    };
    outdated(db.flush_hot_buffer(T).map(drop));
    db.update_rows(T, &batch(&[(0, 10)])).unwrap();
    outdated(db.compact(T).map(drop));
    outdated(db.compact(T).map(drop));
    outdated(db.rebalance(T).map(drop));
    assert_eq!(internal(&db), [(0, 10), (1, 2), (2, 3)]);
    assert_eq!(db.patch_log().total_entries(), 0);
    assert_eq!(listed(&root), before);
    // A stream knows that its rows are in the files.
    let mut stream = db.stream_inserter(T, StreamConfig { buffer_capacity: 2 }).unwrap();
    stream.write(&batch(&[(3, 4)])).unwrap();
    let full = stream.write(&batch(&[(4, 5)])).unwrap_err();
    assert!(matches!(full, ChunkDbError::BufferedCommit { .. }), "{full}");
    assert_eq!((stream.total_flushed_rows(), stream.buffered_rows()), (2, 0));
    assert!(stream.flush().is_err());
    assert_eq!((stream.total_flushed_rows(), stream.flush_count()), (2, 1));
    let rows = [(0, 10), (1, 2), (2, 3), (3, 4), (4, 5)];
    assert_eq!(internal(&db), rows);
    assert!(db.collect_garbage(T, Duration::ZERO).is_err());
    assert_eq!(read(&before), [(0, 1)]);
    // Repeating the call repairs the list.
    std::fs::remove_dir(&obstacle).unwrap();
    assert_eq!(stream.close().unwrap(), None);
    assert_eq!(read(&listed(&root)), rows);
    assert_eq!(db.compact(T).unwrap().chunks_compacted, 0);
    assert_eq!(read(&listed(&root)), internal(&db));
    assert_eq!(db.collect_garbage(T, Duration::ZERO).unwrap().files_removed, 4);
    assert_eq!(read(&listed(&root)), internal(&db));
}

/// The age of a replaced file decides when GC removes it. If the date cannot
/// be written, the file must stay in the list instead.
#[cfg(unix)]
#[test]
fn a_replaced_file_stays_listed_until_its_age_can_restart() {
    use std::os::unix::fs::PermissionsExt;
    let permit = |file: &Path, mode| {
        std::fs::set_permissions(file, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let db = create(root.to_str().unwrap(), None);
    db.insert(T, &batch(&[(0, 1)])).unwrap();
    let first = listed(&root);
    let old = |file: &Path| {
        let file = File::options().write(true).open(file).unwrap();
        file.set_modified(SystemTime::now() - 48 * HOUR).unwrap();
    };
    // Its owner can date a file that is read-only.
    old(&first[0]);
    permit(&first[0], 0o444);
    db.insert(T, &batch(&[(1, 2)])).unwrap();
    let kept = db.collect_garbage(T, HOUR).unwrap();
    assert_eq!((kept.files_removed, kept.files_kept_young), (0, 1));
    assert_eq!(read(&first), [(0, 1)]);

    // This one leaves the catalog while the list cannot be written, and then
    // cannot be opened either.
    let second = listed(&root);
    old(&second[0]);
    let obstacle = root.join(T).join("manifest.json.tmp");
    std::fs::create_dir(&obstacle).unwrap();
    db.insert(T, &batch(&[(2, 3)])).unwrap();
    std::fs::remove_dir(&obstacle).unwrap();
    permit(&second[0], 0);
    if File::open(&second[0]).is_ok() {
        return; // The administrator can open everything.
    }
    let error = db.compact(T).unwrap_err();
    let name = second[0].file_name().unwrap().to_str().unwrap();
    assert!(matches!(&error, ChunkDbError::Manifest { .. }), "{error}");
    assert!(error.to_string().contains(name), "{error}");
    assert_eq!(listed(&root), second);
    assert!(db.collect_garbage(T, HOUR).is_err());
    assert!(second[0].exists());
    permit(&second[0], 0o444);
    db.compact(T).unwrap();
    assert_eq!(read(&listed(&root)), [(0, 1), (1, 2), (2, 3)]);
    assert_eq!(db.collect_garbage(T, HOUR).unwrap().files_removed, 0);
    assert_eq!(read(&second), [(0, 1), (1, 2)]);
}

/// One value for each ID, or for none of them.
type Ledger = BTreeMap<i64, i64>;

/// The rows of the listed files of a table with one file for `v` and another
/// for the rest. Fails if a row is listed twice, or in one of them only.
fn listed_ledger(root: &Path) -> Ledger {
    let mut groups = [BTreeMap::new(), BTreeMap::new()];
    let manifest = manifest(root);
    for file in manifest["files"].as_array().unwrap() {
        let path = root.join(T).join(file["path"].as_str().unwrap());
        let group = file["column_group"].as_u64().unwrap() as usize;
        let reader = ParquetRecordBatchReader::try_new(File::open(path).unwrap(), 1024).unwrap();
        for batch in reader {
            let batch = batch.unwrap();
            let ids = batch["__row_id"].as_primitive::<UInt64Type>().values();
            let values = batch[["id", "v"][group]].as_primitive::<Int64Type>().values();
            for (id, value) in ids.iter().zip(values) {
                assert_eq!(groups[group].insert(*id, *value), None, "row {id} is listed twice");
            }
        }
    }
    let [ids, values] = groups;
    assert!(ids.keys().eq(values.keys()), "the column groups hold different rows");
    ids.into_values().zip(values.into_values()).collect()
}

/// Every call works on pairs of rows that are far apart, and gives them two
/// values with sum zero that tell which call it was. Other programs may see
/// the rows as they were some calls ago, but never a part of a call.
#[test]
fn other_programs_see_each_call_whole() {
    std::thread::scope(|threads| {
        for (seed, max_cell_rows, partitioned) in [
            (1, None, false),
            (2, None, true),
            (3, Some(5), false),
            (4, Some(5), true),
            (5, Some(2), true),
        ] {
            threads.spawn(move || check_whole_calls(seed, max_cell_rows, partitioned));
        }
    });
}

fn check_whole_calls(seed: u64, max_cell_rows: Option<u64>, partitioned: bool) {
    const PAIRS: u64 = 40;
    // Four pairs have their first rows in the same row bucket, and the second
    // ones in another, whatever the configuration.
    let first = |pair: i64| ((pair / 4) << 21) + pair % 4;
    let second = |pair: i64| first(pair) + (1 << 40);
    let mut state: u64 = seed;
    let mut random = move |n: u64| {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (state >> 33) % n
    };
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let path = root.to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    let mut table = TableBuilder::new(T, path)
        .add_column("id", "Int64", false)
        .add_column("time", "Int64", false)
        .add_column("sensor", "Int64", false)
        .add_column("v", "Int64", false)
        .chunk_rows(8)
        .with_primary_key_as_row_id("id")
        .add_column_group(vec!["id", "time", "sensor"])
        .add_column_group(vec!["v"]);
    if partitioned {
        table = table.add_range_dimension("time", 40).add_hash_dimension("sensor", 2);
    }
    if let Some(rows) = max_cell_rows {
        table = table.chunk_rows(1 << 20).max_cell_rows(rows);
    }
    db.create_table(table.build()).unwrap();
    let key = |id: i64| id as u64 ^ (1 << 63);
    let ids = |pairs: &BTreeSet<i64>| -> Vec<i64> {
        pairs.iter().flat_map(|&pair| [first(pair), second(pair)]).collect()
    };
    let rows = |pairs: &BTreeSet<i64>, call: i64| {
        let column = |values: &dyn Fn(i64) -> [i64; 2]| -> ArrayRef {
            Arc::new(Int64Array::from_iter_values(pairs.iter().flat_map(|&pair| values(pair))))
        };
        let row_ids = UInt64Array::from_iter_values(ids(pairs).into_iter().map(key));
        RecordBatch::try_from_iter([
            ("__row_id", Arc::new(row_ids) as _),
            ("id", column(&|pair| [first(pair), second(pair)])),
            ("time", column(&|pair| [10 * pair; 2])),
            ("sensor", column(&|pair| [pair % 3; 2])),
            ("v", column(&|_| [call, -call])),
        ])
        .unwrap()
    };

    // What the calls wrote, the pairs of each one, and its last deletion.
    let mut model = Ledger::new();
    let mut calls: Vec<BTreeSet<i64>> = vec![BTreeSet::new()];
    let mut deleted = BTreeMap::new();
    let mut before = Ledger::new();
    for step in 0..150 {
        let call = calls.len() as i64;
        let mut pairs: BTreeSet<_> =
            (0..1 + random(4)).map(|_| random(PAIRS) as i64).collect();
        let present = random(3) > 0;
        pairs.retain(|&pair| model.contains_key(&first(pair)) == present);
        let action = random(14);
        match action {
            _ if pairs.is_empty() => {}
            0..=3 if present => drop(db.update_rows(T, &rows(&pairs, call)).unwrap()),
            4..=5 if present => {
                let ids: Vec<_> = ids(&pairs).into_iter().map(key).collect();
                db.delete_rows(T, &ids).unwrap();
            }
            0..=5 => drop(db.insert_buffered(T, &rows(&pairs, call)).unwrap()),
            // Direct inserts also replace the rows with the same ID.
            6..=7 => drop(db.insert(T, &rows(&pairs, call)).unwrap()),
            _ => pairs.clear(),
        }
        match action {
            8..=9 => drop(db.flush_hot_buffer(T).unwrap()),
            10 => drop(db.compact(T).unwrap()),
            11 => drop(db.rebalance(T).unwrap()),
            12 => drop(db.collect_garbage(T, Duration::ZERO).unwrap()),
            13 => {
                drop(db);
                db = ChunkDb::open(path).unwrap();
            }
            _ => {}
        }
        let delete = present && (4..=5).contains(&action);
        for &pair in &pairs {
            if delete {
                deleted.insert(pair, call);
                model.remove(&first(pair));
                model.remove(&second(pair));
            } else {
                model.insert(first(pair), call);
                model.insert(second(pair), -call);
            }
        }
        calls.push(if delete { BTreeSet::new() } else { pairs });

        let context = format!("seed {seed}, step {step}, action {action}");
        let listed = listed_ledger(&root);
        for pair in 0..PAIRS as i64 {
            let seen = listed.get(&first(pair)).copied();
            let other = listed.get(&second(pair)).map(|v| -v);
            assert_eq!(seen, other, "{context}: half of pair {pair}");
            if let (Some(old), Some(new)) = (before.get(&first(pair)), seen) {
                assert!(new >= *old, "{context}: pair {pair} went back");
            }
            // The other pairs of the call that wrote this one have it too,
            // unless a later call has changed or deleted them.
            let Some(call) = seen else { continue };
            for other in &calls[call as usize] {
                let gone = deleted.get(other).is_some_and(|&later| later > call);
                let reached = listed.get(&first(*other)).map_or(gone, |&value| value >= call);
                assert!(reached, "{context}: call {call} reached {pair} but not {other}");
            }
        }
        if action == 10 {
            assert_eq!(listed, model, "{context}");
        }
        before = listed;

        let mut found = Ledger::new();
        for batch in block_on(db.select(&["id", "v"]).from(T).execute()).unwrap() {
            let column = |name| batch[name].as_primitive::<Int64Type>().values().to_vec();
            for (id, value) in column("id").into_iter().zip(column("v")) {
                assert_eq!(found.insert(id, value), None, "{context}: {id} read twice");
            }
        }
        assert_eq!(found, model, "{context}");
    }
    db.compact(T).unwrap();
    assert_eq!(listed_ledger(&root), model);
}
