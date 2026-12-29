//! The Rust code in the documents is copied from programs in `examples/`, which
//! are compiled with the tests and run by CI. This keeps the copies equal.

use std::fs;

const PROGRAMS: [&str; 3] = ["quickstart", "sensor_archive", "guide"];

/// The code without indentation and empty lines, which may differ.
fn code(text: &str) -> String {
    let lines = text.lines().map(str::trim).filter(|line| !line.is_empty());
    lines.collect::<Vec<_>>().join("\n")
}

#[test]
fn the_code_in_the_documents_comes_from_the_examples() {
    let read = |path: &str| fs::read_to_string(format!("{}/{path}", env!("CARGO_MANIFEST_DIR"))).unwrap();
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
