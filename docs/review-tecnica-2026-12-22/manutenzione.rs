//! Spazio trattenuto dopo GC ed effetto di una seconda tabella con un record pendente.
use arrow::array::{Array, ArrayRef, Int64Array, UInt64Array};
use chunk_db::{
    partitioning::i64_to_ordered_u64 as key, storage::parse_chunk_filename, ChunkDb,
    DirectExecutor, RecordBatch, TableBuilder,
};
use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

const N: usize = 32768;
const COLS: [&str; 8] = ["id", "v", "p", "q", "r", "s", "a", "b"];
const STEP: usize = 8192;

fn value(i: usize, c: usize, phase: usize) -> i64 {
    match c {
        0 => i as i64,
        1 if i % STEP == 0 => -(phase as i64),
        _ => ((i * (2 * c + 1)) % 100003) as i64,
    }
}

fn batch(phase: usize) -> RecordBatch {
    let ids = (0..N).step_by(if phase == 0 { 1 } else { STEP });
    let mut cols = vec![(
        "__row_id",
        Arc::new(UInt64Array::from_iter_values(
            ids.clone().map(|i| key(i as i64)),
        )) as ArrayRef,
    )];
    for (c, &name) in COLS.iter().enumerate() {
        cols.push((
            name,
            Arc::new(Int64Array::from_iter_values(
                ids.clone().map(|i| value(i, c, phase)),
            )),
        ));
    }
    RecordBatch::try_from_iter(cols).unwrap()
}

async fn verify(view: &DirectExecutor, phase: usize) {
    let mut seen = vec![false; N];
    for b in view.execute(&[], None, None).await.unwrap() {
        let keys = b.column(0).as_any().downcast_ref::<UInt64Array>().unwrap();
        let data = COLS.map(|name| {
            b.column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
        });
        for r in 0..b.num_rows() {
            let i = data[0].value(r) as usize;
            assert!(i < N && !seen[i] && keys.is_valid(r));
            seen[i] = true;
            assert_eq!(keys.value(r), key(i as i64));
            for (c, col) in data.iter().enumerate() {
                assert!(col.is_valid(r));
                assert_eq!(col.value(r), value(i, c, phase));
            }
        }
    }
    assert!(seen.into_iter().all(|v| v));
}

#[tokio::test]
async fn costi() {
    let mut csv = fs::File::create_new(std::env::var("REVIEW_SPACE_CSV").unwrap()).unwrap();
    writeln!(csv,"views,other_pending,phase,rewritten_files,rewritten_bytes,identical_files,identical_bytes,live_files,live_bytes,disk_files,disk_bytes,wal_bytes,wal_entries").unwrap();
    for (views, pending) in [(0, false), (0, true), (1, true), (8, true)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut db = ChunkDb::open(path).unwrap();
        for name in ["t", "other"] {
            let mut t = TableBuilder::new(name, path)
                .chunk_rows(4096)
                .with_primary_key_as_row_id("id");
            for col in COLS {
                t = t.add_column(col, "Int64", false);
            }
            for pair in COLS.chunks(2) {
                t = t.add_column_group(pair.to_vec());
            }
            db.create_table(t.build()).unwrap();
        }
        let base = batch(0);
        db.insert("t", &base).unwrap();
        if pending {
            db.insert_buffered("other", &base.slice(0, 1)).unwrap();
        }
        let wal = dir.path().join("wal/patches.wal");
        let chunks = dir.path().join("t/chunks");
        let mut pins = Vec::new();
        let mut previous = BTreeMap::new();
        for phase in 0..=8 {
            let mut written = (0, 0);
            let mut identical = (0, 0);
            if phase > 0 {
                if phase <= views {
                    pins.push(db.create_executor("t").unwrap());
                }
                db.update_rows("t", &batch(phase)).unwrap();
                let c = db.compact("t").unwrap();
                written = (c.chunks_compacted, c.bytes_after);
                assert_eq!(db.patch_log().total_entries(), pending as usize);
            }
            let mut live = 0;
            let names = db.live_chunk_files("t").unwrap();
            for name in &names {
                let (coord, _) = parse_chunk_filename(name).unwrap();
                let file = chunks.join(name);
                let bytes = file.metadata().unwrap().len();
                live += bytes;
                if let Some(old) = previous.insert(coord, file.clone()) {
                    if old != file && fs::read(old).unwrap() == fs::read(file).unwrap() {
                        identical.0 += 1;
                        identical.1 += bytes;
                    }
                }
            }
            db.collect_garbage("t", Duration::ZERO).unwrap();
            let files: Vec<_> = fs::read_dir(&chunks)
                .unwrap()
                .map(|e| e.unwrap().metadata().unwrap().len())
                .collect();
            let disk = files.iter().sum::<u64>();
            let entries = db.patch_log().total_entries();
            writeln!(
                csv,
                "{views},{pending},{phase},{},{},{},{},{},{live},{},{disk},{},{entries}",
                written.0,
                written.1,
                identical.0,
                identical.1,
                names.len(),
                files.len(),
                wal.metadata().unwrap().len()
            )
            .unwrap();
            verify(&db.create_executor("t").unwrap(), phase).await;
        }
        for (i, pin) in pins.iter().enumerate() {
            verify(pin, i).await;
        }
        drop(pins);
        let gc = db.collect_garbage("t", Duration::ZERO).unwrap();
        assert_eq!(
            fs::read_dir(&chunks).unwrap().count(),
            db.live_chunk_files("t").unwrap().len()
        );
        drop(db);
        let db = ChunkDb::open(path).unwrap();
        verify(&db.create_executor("t").unwrap(), 8).await;
        assert_eq!(
            db.select_all("other").count().await.unwrap(),
            pending as i64
        );
        eprintln!(
            "viste={views} altra={pending} rilasciati={} byte={} wal_riaperto={}",
            gc.files_removed,
            gc.bytes_reclaimed,
            wal.metadata().unwrap().len()
        );
    }
}
