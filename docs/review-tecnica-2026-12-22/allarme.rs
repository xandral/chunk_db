// Da aggiungere a examples/htap/persistent.rs nella copia di lavoro temporanea.
// Usa la tabella e il formato Arrow dell'esempio. Valori sintetici e stessa
// cadenza dei 17 canali di telemetry_replay/hydraulic.rs.
#[cfg(test)]
mod review_alarm {
    use super::*;
    use arrow::array::Array;
    use chunk_db::DirectExecutor;
    use std::{fs, io::Write, time::Duration};

    const LO: usize = 23_000;
    const HI: usize = 24_000;
    const FROZEN: &str = "alarm_1";

    fn read(view: &DirectExecutor) -> Vec<RecordBatch> {
        block_on(view.execute(
            &Filter::between("tick", LO as i64, HI as i64 - 1),
            None,
            None,
        ))
        .unwrap()
    }

    fn check(chunks: &[RecordBatch], expected: &[Row]) {
        let mut actual = Vec::new();
        for b in chunks {
            let [id, s, t, v] = ["id", "sensor", "tick", "v"].map(|name| {
                let col = b
                    .column_by_name(name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!(col.null_count(), 0);
                col
            });
            let ids = b
                .column_by_name("__row_id")
                .unwrap()
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            assert_eq!(ids.null_count(), 0);
            for i in 0..b.num_rows() {
                let row = (s.value(i) as usize, t.value(i) as usize, v.value(i));
                assert_eq!(key(row.0, row.1), id.value(i));
                assert_eq!(
                    chunk_db::partitioning::i64_to_ordered_u64(id.value(i)),
                    ids.value(i)
                );
                actual.push(row);
            }
        }
        actual.sort_unstable_by_key(|r| (r.1, r.0));
        assert!(
            actual == expected,
            "differenze nella finestra, ottenuti {}, attesi {}",
            actual.len(),
            expected.len()
        );
    }

    #[test]
    fn original_and_corrected() {
        let mut csv = fs::File::create_new(std::env::var("REVIEW_ALARM_CSV").unwrap()).unwrap();
        writeln!(csv,"round,layout,calls,leaves,capture_ms,capture_bytes,update_ms,wal_after_updates,late_ms,maintenance_ms,pinned_files,pinned_bytes,initial,intermediate,final,corrected").unwrap();
        let mut initial = vec![];
        for tick in 0..HI {
            for s in 0..17 {
                let step = match s {
                    0..=6 => 1,
                    7 | 8 => 10,
                    _ => 100,
                };
                if tick % step == 0 {
                    initial.push((s, tick, key(s, tick) * 17 % 100003 - 50000));
                }
            }
        }
        assert_eq!(initial.len(), 174720);
        let mut final_rows = initial.clone();
        let mut seed = 42u64;
        let mut updates = vec![];
        for i in 0..64 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let k = if i % 4 == 0 {
                seed as usize % initial.len()
            } else {
                initial.len() - 1 - seed as usize % 43680
            };
            final_rows[k].2 += 1;
            updates.push(final_rows[k]);
        }
        let delayed = initial
            .iter()
            .position(|&(s, t, _)| s == 16 && t == LO)
            .unwrap();
        let late = initial.remove(delayed);
        assert_eq!(late, final_rows[delayed]);
        let original: Vec<_> = initial.iter().copied().filter(|r| r.1 >= LO).collect();
        let final_window: Vec<_> = final_rows.iter().copied().filter(|r| r.1 >= LO).collect();
        let intermediate: Vec<_> = final_window
            .iter()
            .copied()
            .filter(|&r| r != late)
            .collect();
        let changed = original
            .iter()
            .zip(&intermediate)
            .filter(|(a, b)| a != b)
            .count();
        assert_eq!(
            (
                original.len(),
                intermediate.len(),
                final_window.len(),
                changed
            ),
            (7279, 7279, 7280, 8)
        );
        let base = batch(&initial);
        let late = batch(&[late]);
        let mut layouts = ["coarse", "adaptive", "fine"];
        for round in 1..=6 {
            for name in layouts {
                for calls in if round % 2 == 1 { [1, 64] } else { [64, 1] } {
                    let batches: Vec<_> = updates.chunks(64 / calls).map(batch).collect();
                    let tmp = tempfile::tempdir().unwrap();
                    let path = tmp.path().to_str().unwrap();
                    let mut db = setup(path, name, &base);
                    let leaves = db.live_chunk_files(TABLE).unwrap().len();
                    db.collect_garbage(TABLE, Duration::ZERO).unwrap();
                    let mut table =
                        TableBuilder::new(FROZEN, path).with_primary_key_as_row_id("id");
                    for col in ["id", "sensor", "tick", "v"] {
                        table = table.add_column(col, "Int64", false);
                    }
                    db.create_table(table.build()).unwrap();

                    let start = Instant::now();
                    let old = db.create_executor(TABLE).unwrap();
                    let rows = read(&old);
                    let copy = arrow::compute::concat_batches(&rows[0].schema(), &rows).unwrap();
                    db.insert(FROZEN, &copy).unwrap();
                    let capture_ms = start.elapsed().as_secs_f64() * 1000.;
                    let saved: u64 = db
                        .live_chunk_files(FROZEN)
                        .unwrap()
                        .iter()
                        .map(|f| {
                            tmp.path()
                                .join(FROZEN)
                                .join("chunks")
                                .join(f)
                                .metadata()
                                .unwrap()
                                .len()
                        })
                        .sum();
                    check(&rows, &original);

                    let start = Instant::now();
                    for update in &batches {
                        db.update_rows(TABLE, update).unwrap();
                    }
                    let update_ms = start.elapsed().as_secs_f64() * 1000.;
                    let wal = tmp.path().join("wal/patches.wal").metadata().unwrap().len();
                    let mid = db.create_executor(TABLE).unwrap();
                    check(&read(&mid), &intermediate);
                    let start = Instant::now();
                    db.insert_buffered(TABLE, &late).unwrap();
                    let late_ms = start.elapsed().as_secs_f64() * 1000.;
                    check(&read(&db.create_executor(TABLE).unwrap()), &final_window);
                    let start = Instant::now();
                    db.compact(TABLE).unwrap();
                    db.collect_garbage(TABLE, Duration::ZERO).unwrap();
                    let maintenance_ms = start.elapsed().as_secs_f64() * 1000.;
                    check(&read(&old), &original);
                    check(&read(&mid), &intermediate);
                    check(&read(&db.create_executor(TABLE).unwrap()), &final_window);
                    drop((old, mid));
                    let freed = db.collect_garbage(TABLE, Duration::ZERO).unwrap();
                    drop(db);
                    let db = ChunkDb::open(path).unwrap();
                    verify(&db, &final_rows);
                    check(&read(&db.create_executor(TABLE).unwrap()), &final_window);
                    check(
                        &block_on(db.select_all(FROZEN).execute()).unwrap(),
                        &original,
                    );
                    writeln!(csv,"{round},{name},{calls},{leaves},{capture_ms:.6},{saved},{update_ms:.6},{wal},{late_ms:.6},{maintenance_ms:.6},{},{},{},{},{},{changed}",freed.files_removed,freed.bytes_reclaimed,original.len(),intermediate.len(),final_window.len()).unwrap();
                }
            }
            eprintln!("giro {round} verificato");
            layouts.rotate_left(1);
        }
    }
}
