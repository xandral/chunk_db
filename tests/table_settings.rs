//! The settings of a table: the same in YAML as in the builder, and safe also
//! when the identifiers are hashes.
use arrow::array::{ArrayRef, AsArray, Int64Array, StringArray};
use arrow::datatypes::Int64Type;
use chunk_db::config::RowIdStrategy;
use chunk_db::{ChunkDb, ChunkDbError, Filter, RecordBatch, TableBuilder, VersionCatalog};
use futures::executor::block_on;
use std::path::Path;
use std::sync::Arc;

const T: &str = "devices";

/// Three columns, where `keys` are primary keys.
fn yaml(dir: &Path, keys: &[&str], strategy: &str, chunk_rows: &str) -> String {
    let columns: String = [("code", "Utf8"), ("number", "Int64"), ("v", "Int64")]
        .iter()
        .map(|(name, ty)| {
            let key = keys.contains(name);
            format!("  - {{ name: {name}, data_type: {ty}, primary_key: {key} }}\n")
        })
        .collect();
    let text = format!(
        "name: {T}\ncolumns:\n{columns}{strategy}partitioning:\n  column_groups: []\n{chunk_rows}\
         storage:\n  base_path: {}\n",
        dir.display()
    );
    let file = dir.join("table.yaml");
    std::fs::write(&file, text).unwrap();
    file.to_str().unwrap().to_owned()
}

fn builder(path: &str, keys: &[&str]) -> TableBuilder {
    [("code", "Utf8"), ("number", "Int64"), ("v", "Int64")].iter().fold(
        TableBuilder::new(T, path),
        |table, (name, ty)| {
            if keys.contains(name) {
                table.add_primary_key(name, ty)
            } else {
                table.add_column(name, ty, false)
            }
        },
    )
}

fn batch(ids: std::ops::Range<i64>, v: i64) -> RecordBatch {
    let codes = StringArray::from_iter_values(ids.clone().map(|id| format!("device-{id}")));
    RecordBatch::try_from_iter([
        ("code", Arc::new(codes) as ArrayRef),
        ("number", Arc::new(Int64Array::from_iter_values(ids.clone())) as ArrayRef),
        ("v", Arc::new(Int64Array::from_iter_values(ids.map(|_| v))) as ArrayRef),
    ])
    .unwrap()
}

fn values(db: &ChunkDb, filter: Filter) -> Vec<i64> {
    let batches = block_on(db.select_all(T).filter(filter).execute()).unwrap();
    batches.iter().flat_map(|b| b["v"].as_primitive::<Int64Type>().values().to_vec()).collect()
}

#[test]
fn a_yaml_file_and_the_builder_describe_the_same_table() {
    use RowIdStrategy::{CompositeHash, SingleColumn, Snowflake};
    let both = ["code", "number"];
    let single = |column: &str| SingleColumn(column.into());
    let hash = |columns: &[&str]| CompositeHash(columns.iter().map(|c| c.to_string()).collect());
    // Primary keys, strategy in the file, chunk_rows in the file, and results.
    let cases: [(&[&str], &str, &str, RowIdStrategy, u64); 9] = [
        (&[], "", "", Snowflake, 100_000),
        (&["number"], "", "", single("number"), 100_000),
        (&["code"], "", "", hash(&["code"]), u64::MAX),
        (&both, "", "", hash(&both), u64::MAX),
        (&["number"], "row_id_strategy: Snowflake\n", "", Snowflake, 100_000),
        (&[], "row_id_strategy: !SingleColumn number\n", "", single("number"), 100_000),
        (&[], "row_id_strategy: !SingleColumn code\n", "", single("code"), u64::MAX),
        (&[], "row_id_strategy: !CompositeHash [code, number]\n", "", hash(&both), u64::MAX),
        (&["number"], "", "  chunk_rows: 500\n", single("number"), 500),
    ];
    for (keys, strategy, chunk_rows, expected, rows) in cases {
        let case = format!("{keys:?} {strategy}{chunk_rows}");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let file = yaml(dir.path(), keys, strategy, chunk_rows);
        let mut table = builder(path, keys);
        if !strategy.is_empty() {
            table = match &expected {
                Snowflake => table.with_snowflake_id(),
                SingleColumn(column) => table.with_primary_key_as_row_id(column),
                CompositeHash(names) => {
                    table.with_composite_key_as_row_id(names.iter().map(String::as_str).collect())
                }
            };
        }
        if !chunk_rows.is_empty() {
            table = table.chunk_rows(rows);
        }
        let table = table.build();
        let read = chunk_db::TableConfig::from_yaml(&file).unwrap();
        assert_eq!(read, table, "{case}");
        assert_eq!(read.row_id_strategy, expected, "{case}");
        assert_eq!(read.partitioning.chunk_rows, rows, "{case}");

        // The same key twice is one row, unless the rows are numbered.
        let mut db = ChunkDb::open(path).unwrap();
        db.create_table_from_yaml(&file).unwrap();
        db.create_table(table).unwrap();
        db.insert(T, &batch(0..1, 10)).unwrap();
        db.insert(T, &batch(0..1, 20)).unwrap();
        let found = values(&db, Filter::eq("number", 0i64));
        let numbered = expected == Snowflake;
        assert_eq!(found, if numbered { vec![10, 20] } else { vec![20] }, "{case}");
    }
}

#[test]
fn hashed_identifiers_do_not_scatter_the_rows() {
    for keys in [&["code"][..], &["code", "number"]] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let path = path.to_str().unwrap();
        let mut db = ChunkDb::open(path).unwrap();
        // Refused before it takes a directory.
        let error = db.create_table(builder(path, keys).chunk_rows(100_000).build()).unwrap_err();
        assert!(matches!(&error, ChunkDbError::Config(e) if e.contains("chunk_rows")), "{error}");
        assert!(!Path::new(path).join(T).exists());

        db.create_table(builder(path, keys).build()).unwrap();
        db.insert(T, &batch(0..2000, 1)).unwrap();
        db.insert_buffered(T, &batch(2000..2010, 2)).unwrap();
        db.insert(T, &batch(5..6, 3)).unwrap();
        assert_eq!(db.live_chunk_files(T).unwrap().len(), 1);
        drop(db);
        let db = ChunkDb::open(path).unwrap();
        assert_eq!(block_on(db.select_all(T).count()).unwrap(), 2010);
        assert_eq!(values(&db, Filter::eq("code", "device-5")), [3]);
        assert_eq!(values(&db, Filter::gte("number", 2008i64)), [2, 2]);
    }
    // A division of the hashes in a few parts is a legitimate choice, and the
    // adaptive grid can go on dividing them.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(builder(path, &["code"]).chunk_rows(1 << 62).max_cell_rows(100).build())
        .unwrap();
    db.insert(T, &batch(0..2000, 1)).unwrap();
    let files = db.live_chunk_files(T).unwrap().len();
    assert!((20..100).contains(&files), "{files}");
    assert_eq!(values(&db, Filter::eq("code", "device-1999")), [1]);
}

/// Until 0.6.0 hashed identifiers had the default of the numbered ones. A
/// program that creates such a table at every start must go on working.
#[test]
fn an_older_table_with_hashed_identifiers_can_still_be_used() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let settings = || builder(path, &["code"]).build();
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(settings()).unwrap();
    drop(db);
    let catalog = VersionCatalog::open(dir.path().join("catalog/versions")).unwrap();
    let mut older = catalog.load_table_config(T).unwrap().unwrap();
    older.partitioning.chunk_rows = 100_000;
    catalog.save_table_config(&older).unwrap();
    drop(catalog);
    for start in 0..3 {
        let mut db = ChunkDb::open(path).unwrap();
        db.create_table(settings()).unwrap();
        db.insert(T, &batch(start * 10..start * 10 + 15, start)).unwrap();
        db.compact(T).unwrap();
    }
    let mut db = ChunkDb::open(path).unwrap();
    assert_eq!(db.live_chunk_files(T).unwrap().len(), 35);
    assert_eq!(block_on(db.select_all(T).count()).unwrap(), 35);
    assert_eq!(values(&db, Filter::eq("code", "device-12")), [1]);
    // Any other difference is still an error.
    assert!(db.create_table(builder(path, &["code"]).max_cell_rows(9).build()).is_err());
}

#[test]
fn a_different_configuration_is_refused_and_explained() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    // As version 0.6.0 read a file with a primary key and without a strategy.
    let explicit = yaml(dir.path(), &["number"], "row_id_strategy: Snowflake\n", "");
    db.create_table_from_yaml(&explicit).unwrap();
    db.insert(T, &batch(0..3, 1)).unwrap();
    let implicit = yaml(dir.path(), &["number"], "", "");
    let error = db.create_table_from_yaml(&implicit).unwrap_err().to_string();
    let reason = "row_id_strategy is Snowflake, not SingleColumn(\"number\")";
    assert!(error.contains(reason), "{error}");
    let explicit = yaml(dir.path(), &["number"], "row_id_strategy: Snowflake\n", "");
    db.create_table_from_yaml(&explicit).unwrap();
    let numbered = || builder(path, &["number"]).with_snowflake_id();
    db.create_table(numbered().build()).unwrap();
    for (table, reason) in [
        (numbered().chunk_rows(50), "chunk_rows is 100000, not 50"),
        (numbered().max_cell_rows(8), "max_cell_rows is None, not Some(8)"),
        (numbered().add_range_dimension("v", 8), "range_dimensions is [], not"),
        (numbered().add_hash_dimension("v", 8), "hash_dimensions is [], not"),
        (numbered().add_column_group(vec!["v"]), "column_groups is [], not [[\"v\"]]"),
        (numbered().add_column("more", "Bool", true), "columns is [ColumnConfig"),
    ] {
        let error = db.create_table(table.build()).unwrap_err().to_string();
        assert!(error.contains(reason), "{error}");
    }
    assert_eq!(values(&db, Filter::gte("number", 0i64)), [1, 1, 1]);
}
