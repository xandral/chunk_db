//! `manifest.json` is the contract with programs that read the Parquet files
//! directly. These tests read them without the library's query path.
use arrow::array::{ArrayRef, AsArray, Int64Array, UInt64Array};
use arrow::datatypes::Int64Type;
use chunk_db::{ChunkDb, RecordBatch, TableBuilder};
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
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

#[test]
fn a_failed_update_fails_no_write_and_loses_no_listed_file() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let db = create(root.to_str().unwrap(), None);
    db.insert(T, &batch(&[(0, 1)])).unwrap();
    let before = listed(&root);
    // A directory in the place of the temporary file makes it unwritable.
    let obstacle = root.join(T).join("manifest.json.tmp");
    std::fs::create_dir(&obstacle).unwrap();
    db.insert(T, &batch(&[(1, 2)])).unwrap();
    db.insert(T, &batch(&[(2, 3)])).unwrap();
    assert_eq!(listed(&root), before);
    assert!(db.collect_garbage(T, Duration::ZERO).is_err());
    assert_eq!(read(&before), [(0, 1)]);
    // The next collection repairs the list first, then removes the rest.
    std::fs::remove_dir(&obstacle).unwrap();
    assert_eq!(db.collect_garbage(T, Duration::ZERO).unwrap().files_removed, 2);
    assert_eq!(read(&listed(&root)), [(0, 1), (1, 2), (2, 3)]);
}
