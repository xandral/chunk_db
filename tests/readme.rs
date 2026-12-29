//! The Rust code in the documents is copied from programs in `examples/`, which
//! are compiled with the tests and run by CI. This keeps the copies equal.

use chunk_db::{ChunkDb, TableBuilder};
use std::fs;

const PROGRAMS: [&str; 3] = ["quickstart", "sensor_archive", "guide"];

/// The code without indentation and empty lines, which may differ.
fn code(text: &str) -> String {
    let lines = text.lines().map(str::trim).filter(|line| !line.is_empty());
    lines.collect::<Vec<_>>().join("\n")
}

fn read(path: &str) -> String {
    fs::read_to_string(format!("{}/{path}", env!("CARGO_MANIFEST_DIR"))).unwrap()
}

#[test]
fn the_code_in_the_documents_comes_from_the_examples() {
    let programs = PROGRAMS.map(|name| code(&read(&format!("examples/{name}.rs"))));
    for path in ["README.md", "docs/guide.md"] {
        let document = read(path);
        let blocks: Vec<_> = document.split("```rust\n").skip(1).collect();
        assert!(!blocks.is_empty());
        for block in blocks {
            let block = code(block.split("```").next().unwrap());
            assert!(
                programs.iter().any(|program| program.contains(&block)),
                "{path} has code that no example has, change them together:\n{block}"
            );
        }
    }
}

#[test]
fn the_yaml_of_the_guide_is_the_table_of_the_quickstart() {
    let guide = read("docs/guide.md");
    let yaml = guide.split("```yaml\n").nth(1).unwrap().split("```").next().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("measurements.yaml");
    fs::write(&file, yaml).unwrap();
    let mut db = ChunkDb::open(dir.path().join("db").to_str().unwrap()).unwrap();
    db.create_table_from_yaml(file.to_str().unwrap()).unwrap();
    // Creating the same table again does nothing, a different one is an error.
    db.create_table(
        TableBuilder::new("measurements", "db")
            .add_column("time", "Int64", false)
            .add_column("sensor", "Utf8", false)
            .add_column("value", "Float64", true)
            .add_range_dimension("time", 3_600_000)
            .add_hash_dimension("sensor", 4)
            .chunk_rows(1_000_000)
            .build(),
    )
    .unwrap();
}
