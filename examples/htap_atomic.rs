//! Isolation probe for the persistent ChunkDb engine. No arbitrary sleeps.
//! Run with cargo run --release --example htap_atomic. Add -- --strict for
//! nonzero exit on a failed invariant. Every iteration holds a reader across
//! a confirmed write. Additional racing reads depend on scheduling.
use arrow::array::{Int64Array, UInt64Array};
use chunk_db::{ChunkDb, Filter, RecordBatch, TableBuilder};
use std::sync::{Arc, Barrier};

const N: usize = 64;
const TABLE: &str = "accounts";

fn transfer(amount: i64) -> RecordBatch {
    // All rows change. The sum of *any* nonempty proper subset of the
    // deltas is nonzero, regardless of iteration order.
    let mut values = vec![amount; N];
    values[N - 1] = -((N - 1) as i64) * amount;
    RecordBatch::try_from_iter(vec![
        (
            "__row_id",
            Arc::new(UInt64Array::from_iter_values(0..N as u64)) as _,
        ),
        (
            "id",
            Arc::new(Int64Array::from_iter_values(0..N as i64)) as _,
        ),
        ("balance", Arc::new(Int64Array::from(values)) as _),
    ])
    .unwrap()
}

fn exact(batches: &[RecordBatch], amount: i64) -> bool {
    let mut seen = [false; N];
    for batch in batches {
        let column = |name| {
            batch
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
        };
        let ids = column("id");
        let balances = column("balance");
        for i in 0..batch.num_rows() {
            let id = ids.value(i) as usize;
            if id >= N || seen[id] {
                return false;
            }
            seen[id] = true;
            let expected = if id == N - 1 {
                -((N - 1) as i64) * amount
            } else {
                amount
            };
            if balances.value(i) != expected {
                return false;
            }
        }
    }
    seen.into_iter().all(|v| v)
}

async fn probe(adaptive: bool) -> bool {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    let table = TableBuilder::new(TABLE, path)
        .add_column("id", "Int64", false)
        .add_column("balance", "Int64", false)
        .with_snowflake_id();
    let table = if adaptive {
        table.chunk_rows(N as u64).max_cell_rows(1)
    } else {
        table.chunk_rows(1)
    };
    db.create_table(table.build()).unwrap();
    db.insert(TABLE, &transfer(0).project(&[1, 2]).unwrap())
        .unwrap();
    assert_eq!(db.live_chunk_files(TABLE).unwrap().len(), N);
    let stats = db.adaptive_grid_stats(TABLE).unwrap();
    println!(
        "adaptive={adaptive} leaves={} row_splits={}",
        stats.logical_leaf_cells, stats.row_internal_cells
    );
    assert_eq!(stats.row_internal_cells, if adaptive { N - 1 } else { 0 });
    let db = Arc::new(db);
    let first = [Filter::eq("id", 0i64)];
    // Give every cell an initial patch and warm the shared full-row cache.
    db.update_rows(TABLE, &transfer(0)).unwrap();
    assert!(exact(&db.select_all(TABLE).execute().await.unwrap(), 0));
    let old = db.create_executor(TABLE).unwrap();
    let initial = old.sum(&first, "balance").await.unwrap();
    assert_eq!(initial, 0);
    let mut observed = 0;
    let mut partial = 0;
    let mut spanning = 0;
    for amount in 1..=4 {
        let start = db.patch_log().total_entries();
        let prior = db.create_executor(TABLE).unwrap();
        let writer = Arc::clone(&db);
        let gate = Arc::new(Barrier::new(2));
        let ready = gate.clone();
        let join = std::thread::spawn(move || {
            let changes = transfer(amount);
            ready.wait();
            writer.update_rows(TABLE, &changes).unwrap()
        });
        gate.wait();
        let mut trial_reads = 0;
        let mut partial_reads = 0;
        // A reader may see the previous or the next image. Test all rows,
        // since a correct sum alone cannot detect two compensating errors.
        while !join.is_finished() {
            let visible = db.patch_log().total_entries();
            if visible != start && visible != start + N {
                partial_reads += 1;
            }
            let image = db.select_all(TABLE).execute().await.unwrap();
            if !(exact(&image, amount - 1) || exact(&image, amount)) {
                partial_reads += 1;
            }
            trial_reads += 1;
        }
        join.join().unwrap();
        assert_eq!(db.patch_log().total_entries(), start + N);
        let previous = prior.execute(&[], None, None).await.unwrap();
        assert!(exact(&previous, amount - 1));
        spanning += 1;
        assert!(exact(
            &db.select_all(TABLE).execute().await.unwrap(),
            amount
        ));
        let after = db.select_all(TABLE).sum("balance").await.unwrap();
        assert_eq!(after, 0);
        println!(
            "batch={amount} racing_reads={trial_reads} partial={partial_reads} sum_after={after}"
        );
        observed += trial_reads;
        partial += partial_reads;
    }
    let before = old.sum(&first, "balance").await.unwrap();
    db.compact(TABLE).unwrap();
    db.collect_garbage(TABLE, std::time::Duration::ZERO)
        .unwrap();
    let after = old.sum(&first, "balance").await.unwrap();
    drop(old);
    drop(db);
    let reopened = ChunkDb::open(path).unwrap();
    let latest = reopened
        .select_all(TABLE)
        .filter(first[0].clone())
        .sum("balance")
        .await
        .unwrap();
    assert_eq!(latest, 4);
    assert_eq!(reopened.select_all(TABLE).sum("balance").await.unwrap(), 0);
    assert!(exact(
        &reopened.select_all(TABLE).execute().await.unwrap(),
        4
    ));
    println!("spanning={spanning} racing_reads={observed} partial={partial} old_initial={initial} old_before_compact={before} old_after_compact={after} reopened={latest}");
    spanning == 4 && partial == 0 && before == initial && after == initial
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    let fixed = probe(false).await;
    let adaptive = probe(true).await;
    if !(fixed && adaptive) && std::env::args().any(|arg| arg == "--strict") {
        std::process::ExitCode::FAILURE
    } else {
        std::process::ExitCode::SUCCESS
    }
}
