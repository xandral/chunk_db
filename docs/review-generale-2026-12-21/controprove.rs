// Append to prove.rs only in an isolated copy. No changes to the engine.
// Each test checks a contract. The original implementation fails these checks.

#[tokio::test]
async fn audit_missing_base_on_insert() {
    let dir = tempdir().unwrap();
    let db = setup(dir.path());
    db.insert(T, &rows(&[(1, 10)])).unwrap();
    let live = db.live_chunk_files(T).unwrap();
    assert_eq!(live.len(), 1);
    let path = dir.path().join(T).join("chunks").join(&live[0]);
    let away = dir.path().join("unavailable.parquet");
    fs::rename(&path, &away).unwrap();
    let write = db.insert(T, &rows(&[(2, 20)]));
    fs::rename(away, path).unwrap();
    drop(db);
    let actual = all(&open(dir.path())).await;
    println!("insert_with_missing_base={write:?} restored_reopened={actual:?}");
    let mut expected = vec![(1, 10)];
    if write.is_ok() {
        expected.push((2, 20));
    }
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn audit_recovery_after_gc() {
    const CHILD: &str = "CHUNKDB_AUDIT_GC_CHILD";
    if let Some(mode) = std::env::var_os(CHILD) {
        let path = std::env::current_dir().unwrap().join("fresh");
        fs::create_dir(&path).unwrap();
        let db = setup(&path);
        db.insert(T, &rows(&[(1, 10)])).unwrap();
        db.update_rows(T, &change(1, 35)).unwrap();
        assert_eq!(db.compact(T).unwrap().chunks_compacted, 1);
        assert_eq!(db.patch_log().total_entries(), 0);
        let gc = db.collect_garbage(T, std::time::Duration::ZERO).unwrap();
        println!("gc_removed={}", gc.files_removed);
        if mode == "clean" {
            drop(db);
        }
        std::process::exit(73);
    }
    for mode in ["clean", "immediate"] {
        let dir = tempdir().unwrap();
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "audit_recovery_after_gc", "--nocapture"])
            .env(CHILD, mode)
            .current_dir(dir.path())
            .output()
            .unwrap();
        assert_eq!(child.status.code(), Some(73), "{child:?}");
        let path = dir.path().join("fresh");
        let db = open(&path);
        let live = db.live_chunk_files(T).unwrap();
        let files = fs::read_dir(path.join(T).join("chunks"))
            .unwrap()
            .map(|x| x.unwrap().file_name())
            .collect::<Vec<_>>();
        let sum = db.select_all(T).sum("v").await;
        println!("gc_exit={mode} live={live:?} files={files:?} sum={sum:?}");
        assert_eq!(sum.unwrap(), 35);
        assert_eq!(all(&db).await, [(1, 35)]);
    }
}

#[tokio::test]
async fn audit_full_read_after_commit() {
    check_full_read(false).await;
    check_full_read(true).await;
}

async fn check_full_read(scan_in_flight: bool) {
    // All changes are to distinct existing keys. The first update installs
    // pending patches without warming the full-width cache.
    let dir = tempdir().unwrap();
    let mut db = open(dir.path());
    db.create_table(schema(dir.path(), T, "Int64", false).chunk_rows(1).build())
        .unwrap();
    let db = Arc::new(db);
    let old: Vec<_> = (0..64).map(|id| (id, 0)).collect();
    let new: Vec<_> = (0..64)
        .map(|id| (id, if id == 63 { -63 } else { 1 }))
        .collect();
    let changes = |data: &[(i64, i64)]| {
        let batches: Vec<_> = data.iter().map(|&(i, v)| change(i, v)).collect();
        arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()
    };
    db.insert(T, &rows(&old)).unwrap();
    db.update_rows(T, &changes(&old)).unwrap();
    let before = db.patch_log().total_entries();
    let writer = Arc::clone(&db);
    let updates = changes(&new);
    let job = std::thread::spawn(move || writer.update_rows(T, &updates).unwrap());
    while !job.is_finished() && db.patch_log().total_entries() == before {
        std::thread::yield_now();
    }
    let during = if scan_in_flight {
        Some(all(&db).await)
    } else {
        None
    };
    job.join().unwrap();
    let after = all(&db).await;
    let projected = db.select(&["id", "v"]).from(T).execute().await.unwrap();
    let mut exact = vec![];
    for b in projected {
        let column = |i| b.column(i).as_any().downcast_ref::<Int64Array>().unwrap();
        exact.extend((0..b.num_rows()).map(|i| (column(0).value(i), column(1).value(i))));
    }
    exact.sort_unstable();
    drop(db);
    let reopened = all(&open(dir.path())).await;
    let misses = |r: &[(i64, i64)]| new.iter().filter(|x| !r.contains(x)).count();
    println!("scan_in_flight={scan_in_flight} stale_during={:?} stale_after={} projected={} after_reopen={}",
        during.as_deref().map(misses), misses(&after), misses(&exact), misses(&reopened));
    assert_eq!(exact, new);
    assert_eq!(reopened, new);
    assert!(after == new, "full read differs after writer returned");
}

#[tokio::test]
async fn audit_confirmed_transfer() {
    const CHILD: &str = "CHUNKDB_AUDIT_TRANSFER_CHILD";
    if let Some(mode) = std::env::var_os(CHILD) {
        let path = std::env::current_dir().unwrap().join("fresh");
        fs::create_dir(&path).unwrap();
        let db = setup(&path);
        // Distinct row buckets with the default test width of 1024.
        db.insert(T, &rows(&[(1, 0), (1025, 0)])).unwrap();
        assert_eq!(db.live_chunk_files(T).unwrap().len(), 2);
        let batch = arrow::compute::concat_batches(
            &change(1, 1).schema(),
            &[change(1, 1), change(1025, -1)],
        )
        .unwrap();
        db.update_rows(T, &batch).unwrap();
        if mode != "wal" {
            assert_eq!(db.compact(T).unwrap().chunks_compacted, 2);
            assert_eq!(db.patch_log().total_entries(), 0);
        }
        if mode == "clean" {
            drop(db);
        }
        std::process::exit(73);
    }
    for mode in ["wal", "clean", "immediate"] {
        let dir = tempdir().unwrap();
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "audit_confirmed_transfer"])
            .env(CHILD, mode)
            .current_dir(dir.path())
            .output()
            .unwrap();
        assert_eq!(child.status.code(), Some(73), "{child:?}");
        let path = dir.path().join("fresh");
        let wal = fs::metadata(path.join("wal/patches.wal")).unwrap().len();
        let db = open(&path);
        let actual = all(&db).await;
        println!(
            "transfer_exit={mode} wal_B={wal} rows={actual:?} live={:?}",
            db.live_chunk_files(T).unwrap()
        );
        assert_eq!(actual, [(1, 1), (1025, -1)]);
    }
}
