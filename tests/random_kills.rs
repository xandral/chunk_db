//! A program that writes is killed at random moments, as with `kill -9`. Then
//! the files listed for other programs must hold whole calls, and the database
//! must open with every call that had returned. The call in progress may be
//! there or not, but never in part.
//!
//! For a long search: CHUNKDB_KILLS=1000 cargo test --release --test random_kills
use arrow::array::{ArrayRef, AsArray, Int64Array, UInt64Array};
use arrow::datatypes::{Int64Type, UInt64Type};
use chunk_db::{ChunkDb, RecordBatch, TableBuilder};
use futures::executor::block_on;
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

const T: &str = "ledger";
const PAIRS: u64 = 40;
/// The folder and the round of the program to be killed.
const FOLDER: &str = "CHUNKDB_KILLED_IN";
const ROUND: &str = "CHUNKDB_KILLED_ROUND";

/// The last call that wrote each pair of rows.
type Ledger = BTreeMap<i64, i64>;

/// The two rows of a pair are in distant files, each with rows of other pairs.
/// They hold the number of the call that wrote them, with opposite signs.
fn ids(pair: i64) -> [i64; 2] {
    let first = ((pair / 4) << 21) + pair % 4;
    let second = ((pair % 10) << 21) + pair / 10;
    [first, second + (1 << 40)]
}

fn key(id: i64) -> u64 {
    id as u64 ^ (1 << 63)
}

struct Call {
    number: i64,
    delete: bool,
    pairs: Vec<i64>,
}

impl Call {
    fn apply(&self, ledger: &mut Ledger) {
        for &pair in &self.pairs {
            if self.delete {
                ledger.remove(&pair);
            } else {
                ledger.insert(pair, self.number);
            }
        }
    }

    fn batch(&self) -> RecordBatch {
        let column = |values: &dyn Fn(i64) -> [i64; 2]| -> ArrayRef {
            Arc::new(Int64Array::from_iter_values(self.pairs.iter().flat_map(|&pair| values(pair))))
        };
        let keys = UInt64Array::from_iter_values(self.pairs.iter().flat_map(|&pair| ids(pair)).map(key));
        RecordBatch::try_from_iter([
            ("__row_id", Arc::new(keys) as ArrayRef),
            ("id", column(&ids)),
            ("time", column(&|pair| [10 * pair; 2])),
            ("sensor", column(&|pair| [pair % 3; 2])),
            ("v", column(&|_| [self.number, -self.number])),
        ])
        .unwrap()
    }
}

/// The pairs that these rows form. All of them must be whole.
fn pairs(rows: Vec<(i64, i64)>, context: &str) -> Ledger {
    let mut values = BTreeMap::new();
    for (id, value) in rows {
        assert_eq!(values.insert(id, value), None, "{context}: row {id} twice");
    }
    let mut ledger = Ledger::new();
    for pair in 0..PAIRS as i64 {
        let [first, second] = ids(pair).map(|id| values.remove(&id));
        assert_eq!(first, second.map(|value| -value), "{context}: half of pair {pair}");
        ledger.extend(first.map(|call| (pair, call)));
    }
    assert!(values.is_empty(), "{context}: unknown rows {values:?}");
    ledger
}

fn stored(db: &ChunkDb, context: &str) -> Ledger {
    let mut rows = vec![];
    for batch in block_on(db.select(&["id", "v"]).from(T).execute()).unwrap() {
        let column = |name| batch[name].as_primitive::<Int64Type>().values().to_vec();
        rows.extend(column("id").into_iter().zip(column("v")));
    }
    pairs(rows, context)
}

/// What another program finds, without the library.
fn listed(db: &Path, context: &str) -> Ledger {
    let table = db.join(T);
    let manifest = fs::read(table.join("manifest.json")).unwrap();
    let manifest: serde_json::Value = serde_json::from_slice(&manifest).unwrap();
    let mut groups = [BTreeMap::new(), BTreeMap::new()];
    for file in manifest["files"].as_array().unwrap() {
        let group = file["column_group"].as_u64().unwrap() as usize;
        let file = File::open(table.join(file["path"].as_str().unwrap())).unwrap();
        for batch in ParquetRecordBatchReader::try_new(file, 1024).unwrap() {
            let batch = batch.unwrap();
            let keys = batch["__row_id"].as_primitive::<UInt64Type>().values();
            let values = batch[["id", "v"][group]].as_primitive::<Int64Type>().values();
            for (key, value) in keys.iter().zip(values) {
                assert_eq!(groups[group].insert(*key, *value), None, "{context}: {key} twice");
            }
        }
    }
    let [ids, values] = groups;
    assert!(ids.keys().eq(values.keys()), "{context}: the column groups differ");
    pairs(ids.into_values().zip(values.into_values()).collect(), context)
}

fn random(seed: u64) -> impl FnMut(u64) -> u64 {
    let mut state = seed;
    move |n| {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (state >> 33) % n
    }
}

/// Work on the database until someone kills this process. The journal has
/// every call before it starts, and again when it returns.
fn write_until_killed(folder: &Path, round: u64) {
    let db = ChunkDb::open(folder.join("db").to_str().unwrap()).unwrap();
    let mut journal = File::options().append(true).open(folder.join("journal")).unwrap();
    let mut note = |line: String| journal.write_all(line.as_bytes()).unwrap();
    note("open\n".into());
    let mut ledger = stored(&db, "before");
    let mut random = random(round);
    for number in round as i64 * 1_000_000.. {
        let action = random(12);
        match action {
            0 => drop(db.flush_hot_buffer(T).unwrap()),
            1 => drop(db.compact(T).unwrap()),
            2 => drop(db.collect_garbage(T, Duration::ZERO).unwrap()),
            _ => {
                let delete = action == 3;
                let change = delete || action <= 6;
                let mut pairs: Vec<_> = (0..1 + random(6)).map(|_| random(PAIRS) as i64).collect();
                pairs.sort_unstable();
                pairs.dedup();
                pairs.retain(|pair| ledger.contains_key(pair) == change);
                if pairs.is_empty() {
                    continue;
                }
                let kind = if delete { "delete" } else { "write" };
                let names: Vec<_> = pairs.iter().map(i64::to_string).collect();
                note(format!("{number} {kind} {}\n", names.join(" ")));
                let call = Call { number, delete, pairs };
                match action {
                    3 => {
                        let ids: Vec<_> = call.pairs.iter().flat_map(|&pair| ids(pair)).collect();
                        db.delete_rows(T, &ids.into_iter().map(key).collect::<Vec<_>>())
                    }
                    4..=6 => db.update_rows(T, &call.batch()),
                    7..=9 => db.insert_buffered(T, &call.batch()),
                    _ => db.insert(T, &call.batch()),
                }
                .unwrap();
                note("done\n".into());
                call.apply(&mut ledger);
            }
        }
    }
}

fn kill_and_check(seed: u64, max_cell_rows: Option<u64>, partitioned: bool, kills: u64) {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().canonicalize().unwrap();
    let path = folder.join("db");
    let mut db = ChunkDb::open(path.to_str().unwrap()).unwrap();
    let mut table = TableBuilder::new(T, path.to_str().unwrap())
        .add_column("id", "Int64", false)
        .add_column("time", "Int64", false)
        .add_column("sensor", "Int64", false)
        .add_column("v", "Int64", false)
        .with_primary_key_as_row_id("id")
        .add_column_group(vec!["id", "time", "sensor"])
        .add_column_group(vec!["v"])
        .chunk_rows(1 << 20);
    if partitioned {
        table = table.add_range_dimension("time", 100).add_hash_dimension("sensor", 2);
    }
    if let Some(rows) = max_cell_rows {
        table = table.max_cell_rows(rows);
    }
    db.create_table(table.build()).unwrap();
    drop(db);

    let journal = folder.join("journal");
    File::create(&journal).unwrap();
    let mut read = 0;
    let mut random = random(seed);
    let mut ledger = Ledger::new();
    for round in 1..=kills {
        let context = format!("seed {seed}, round {round}");
        let mut program = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "a_killed_program_loses_nothing", "--nocapture"])
            .env(FOLDER, &folder)
            .env(ROUND, (seed * 1_000 + round).to_string())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // One time out of three it may still be opening the database.
        let start = Instant::now();
        while round % 3 > 0
            && journal.metadata().unwrap().len() == read as u64
            && program.try_wait().unwrap().is_none()
        {
            assert!(start.elapsed() < Duration::from_secs(60), "{context}: it does not start");
            std::thread::sleep(Duration::from_millis(1));
        }
        std::thread::sleep(Duration::from_micros(random(60_000)));
        program.kill().unwrap();
        let output = program.wait_with_output().unwrap();
        let failed = output.status.code().is_some();
        assert!(!failed, "{context}: {}", String::from_utf8_lossy(&output.stderr));

        let lines = fs::read_to_string(&journal).unwrap();
        let mut running = None;
        for line in lines[read..].lines() {
            match line.split(' ').collect::<Vec<_>>()[..] {
                ["open"] => {}
                ["done"] => Call::apply(&running.take().unwrap(), &mut ledger),
                [number, kind, ref pairs @ ..] => {
                    running = Some(Call {
                        number: number.parse().unwrap(),
                        delete: kind == "delete",
                        pairs: pairs.iter().map(|pair| pair.parse().unwrap()).collect(),
                    })
                }
                _ => unreachable!("{line}"),
            }
        }
        read = lines.len();
        let mut next = ledger.clone();
        if let Some(call) = running {
            call.apply(&mut next);
        }

        listed(&path, &context);
        let db = ChunkDb::open(path.to_str().unwrap()).unwrap_or_else(|e| panic!("{context}: {e}"));
        let found = stored(&db, &context);
        assert!(
            found == ledger || found == next,
            "{context}:\nfound  {found:?}\nbefore {ledger:?}\nafter  {next:?}"
        );
        ledger = found;
        listed(&path, &context);
        if round % 5 == 0 || round == kills {
            db.compact(T).unwrap();
            assert_eq!(listed(&path, &context), ledger, "{context}");
        }
    }
}

#[test]
fn a_killed_program_loses_nothing() {
    if let Ok(folder) = std::env::var(FOLDER) {
        let round = std::env::var(ROUND).unwrap().parse().unwrap();
        return write_until_killed(Path::new(&folder), round);
    }
    let kills = std::env::var("CHUNKDB_KILLS").map_or(15, |kills| kills.parse().unwrap());
    std::thread::scope(|threads| {
        for (seed, max_cell_rows, partitioned) in
            [(1, None, true), (2, Some(5), false), (3, Some(2), true)]
        {
            threads.spawn(move || kill_and_check(seed, max_cell_rows, partitioned, kills));
        }
    });
}
