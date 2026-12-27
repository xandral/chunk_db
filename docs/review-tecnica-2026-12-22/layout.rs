// Aggiungere solo nella copia temporanea di decisive_layout_benchmark.rs.
// Riutilizza generatore, filtri e cronometro del benchmark. Varia solo
// max_cell_rows tra le due prove. La verifica dei dati è fuori dal timer.
#[cfg(test)]
mod review_layout {
    use super::*;
    use arrow::array::{Array, UInt64Array};

    async fn check(db: &ChunkDb, input: &Dataset, mode: IdMode, q: Query) -> AnyResult<()> {
        let n = input.batch.num_rows();
        let wanted = |row: usize| {
            (!q.has_sensor() || input.sensor_ids[row] == 0)
                && q.time_bounds(n)
                    .is_none_or(|(a, b)| (a..=b).contains(&(row as i64)))
        };
        let mut builder = if q.is_wide() {
            db.select_all(TABLE)
        } else {
            db.select(&["value_0"]).from(TABLE)
        };
        for f in q.filters(n) {
            builder = builder.filter(f);
        }
        let output = builder.execute().await?;
        if !q.is_wide() {
            let values = |b: &RecordBatch| {
                let a = b
                    .column_by_name("value_0")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!(a.null_count(), 0);
                a.values().to_vec()
            };
            let mut expected = values(&input.batch)
                .into_iter()
                .enumerate()
                .filter_map(|(i, v)| wanted(i).then_some(v))
                .collect::<Vec<_>>();
            let mut actual = output.iter().flat_map(values).collect::<Vec<_>>();
            actual.sort_unstable();
            expected.sort_unstable();
            assert!(actual == expected, "valori o molteplicità diversi");
        } else {
            let mut seen = vec![false; n];
            for b in output {
                let ts = b
                    .column_by_name("timestamp")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let ids = b
                    .column_by_name("__row_id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap();
                let keys = b
                    .column_by_name("uuid")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                assert_eq!(ids.null_count() + ts.null_count(), 0);
                for i in 0..b.num_rows() {
                    let k = ts.value(i) as usize;
                    assert!(k < n && wanted(k) && !seen[k]);
                    seen[k] = true;
                    assert_eq!(
                        ids.value(i),
                        match mode {
                            IdMode::OrderedTimestamp => i64_to_ordered_u64(ts.value(i)),
                            IdMode::RandomUuid => xxh3_64(keys.value(i).as_bytes()),
                        }
                    );
                }
                for (field, array) in input
                    .batch
                    .schema()
                    .fields()
                    .iter()
                    .zip(input.batch.columns())
                {
                    let expected = arrow::compute::take(array, ts, None)?;
                    let actual = b.column_by_name(field.name()).unwrap();
                    assert!(
                        actual.as_ref() == expected.as_ref(),
                        "colonna {}",
                        field.name()
                    );
                }
            }
            assert!((0..n).all(|i| seen[i] == wanted(i)));
        }
        Ok(())
    }

    #[tokio::test]
    async fn same_base() -> AnyResult<()> {
        let output = std::env::var("REVIEW_LAYOUT_CSV")?;
        let mut csv = File::create_new(output)?;
        let p = Profile::Full.parameters();
        writeln!(csv,"round,distribution,id_mode,layout,setup_ms,files,row_max,small_pct,row_splits,hash_splits,range_splits,live_bytes,disk_bytes,query,rows,p50_ms")?;
        for dist in [Distribution::Uniform, Distribution::Zipf] {
            let input = generate_dataset(p, dist)?;
            for mode in [IdMode::OrderedTimestamp, IdMode::RandomUuid] {
                for round in 1..=4 {
                    for split in [round == 2 || round == 3, round == 1 || round == 4] {
                        let tmp = tempfile::tempdir()?;
                        let root = tmp.path().to_path_buf();
                        let name = if split { "adaptive" } else { "coarse" };
                        let start = Instant::now();
                        let path = root.to_str().unwrap();
                        let mut db = ChunkDb::open(path)?;
                        let (base_width, range_width, pk) = match mode {
                            IdMode::OrderedTimestamp => {
                                (p.rows.next_power_of_two() as u64, None, "timestamp")
                            }
                            IdMode::RandomUuid => {
                                (u64::MAX, Some((4 * p.target_rows) as u64), "uuid")
                            }
                        };
                        let mut t = TableBuilder::new(TABLE, path)
                            .add_column("uuid", "Utf8", false)
                            .add_column("timestamp", "Int64", false)
                            .add_column("sensor", "Utf8", false)
                            .chunk_rows(base_width)
                            .add_hash_dimension("sensor", p.hash_buckets)
                            .with_primary_key_as_row_id(pk);
                        for j in 0..p.value_columns {
                            t = t.add_column(&format!("value_{j}"), "Int64", false);
                        }
                        if let Some(size) = range_width {
                            t = t.add_range_dimension("timestamp", size);
                        }
                        if split {
                            t = t.max_cell_rows(p.target_rows as u64);
                        }
                        db.create_table(t.build())?;
                        db.insert(TABLE, &input.batch)?;
                        let setup = start.elapsed().as_secs_f64() * 1000.;
                        let layout = ChunkLayout {
                            db,
                            root,
                            base_width,
                            range_width,
                            mode,
                        };
                        let s = chunk_storage_stats(&layout, p.target_rows)?;
                        for q in Query::ALL {
                            let (n, times) =
                                benchmark_chunk_query(&layout.db, q, p, p.runs).await?;
                            assert_eq!(n, expected_rows(&input, q, p.rows));
                            check(&layout.db, &input, mode, q).await?;
                            writeln!(csv,"{round},{},{},{name},{setup:.3},{},{},{:.3},{},{},{},{},{},{},{n},{:.6}",
                                dist.label(),mode.label(),s.physical_files,s.row_max,s.small_unit_pct,s.row_splits,
                                s.hash_splits,s.range_splits,s.live_bytes,s.total_disk_bytes,q.label(),times.p50_ms)?;
                        }
                        eprintln!(
                            "{} {} {round} {name} verificate 5 letture, {} file",
                            dist.label(),
                            mode.label(),
                            s.physical_files
                        );
                    }
                }
            }
        }
        Ok(())
    }
}
