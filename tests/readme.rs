//! The Rust code in the README is copied from two programs in `examples/`, which
//! are compiled with the tests and run by CI. This keeps the copies equal.

use std::fs;

/// The code without indentation and empty lines, which may differ.
fn code(text: &str) -> String {
    let lines = text.lines().map(str::trim).filter(|line| !line.is_empty());
    lines.collect::<Vec<_>>().join("\n")
}

#[test]
fn readme_code_comes_from_the_examples() {
    let read = |path| fs::read_to_string(format!("{}/{path}", env!("CARGO_MANIFEST_DIR"))).unwrap();
    let programs = ["examples/quickstart.rs", "examples/sensor_archive.rs"].map(|path| code(&read(path)));
    let readme = read("README.md");
    let blocks: Vec<_> = readme.split("```rust\n").skip(1).collect();
    assert!(!blocks.is_empty());
    for block in blocks {
        let block = code(block.split("```").next().unwrap());
        assert!(
            programs.iter().any(|program| program.contains(&block)),
            "not in the examples, change them together:\n{block}"
        );
    }
}
