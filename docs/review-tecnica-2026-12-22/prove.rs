//! Contratti aggiuntivi per la review. Tutti gli archivi sono temporanei.
use arrow::array::{Int16Array, Int64Array, UInt64Array};
use chunk_db::{ChunkDb, Filter, RecordBatch, TableBuilder};
use std::sync::Arc;
use std::time::Duration;

fn row(values: &[i64]) -> RecordBatch {
    RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(values.to_vec())) as _)]).unwrap()
}

fn explicit(ids: &[u64], values: &[i64]) -> RecordBatch {
    RecordBatch::try_from_iter([
        ("__row_id", Arc::new(UInt64Array::from(ids.to_vec())) as _),
        ("v", Arc::new(Int64Array::from(values.to_vec())) as _),
    ])
    .unwrap()
}

fn table(db: &mut ChunkDb, name: &str, path: &str) -> chunk_db::Result<()> {
    db.create_table(
        TableBuilder::new(name, path)
            .add_column("v", "Int64", false)
            .with_snowflake_id()
            .build(),
    )
}

async fn read(db: &ChunkDb, t: &str) -> chunk_db::Result<Vec<(u64, i64)>> {
    let mut result = Vec::new();
    for batch in db.select_all(t).execute().await? {
        let ids = batch
            .column_by_name("__row_id")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let data = batch
            .column_by_name("v")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        result.extend((0..batch.num_rows()).map(|i| (ids.value(i), data.value(i))));
    }
    result.sort_unstable();
    Ok(result)
}

#[tokio::test]
async fn gc_isola_le_tabelle_sullo_stesso_volume() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    table(&mut db, "Misure", path).unwrap();
    db.insert("Misure", &row(&[10])).unwrap();
    let shared = tmp.path().join("misure/chunks").is_dir();
    eprintln!("nomi_equivalenti_sul_volume={shared}");
    if let Err(e) = table(&mut db, "misure", path) {
        assert!(shared);
        eprintln!("seconda tabella rifiutata: {e}");
        return;
    }
    db.insert("misure", &row(&[20])).unwrap();
    let old = db.create_executor("Misure").unwrap();
    assert_eq!(old.sum(&[], "v").await.unwrap(), 10);
    assert_eq!(db.select_all("misure").sum("v").await.unwrap(), 20);
    let gc = db.collect_garbage("misure", Duration::ZERO).unwrap();
    let after = old.sum(&[], "v").await;
    drop(old);
    drop(db);
    let db = ChunkDb::open(path).unwrap();
    let current = db.select_all("Misure").sum("v").await;
    let other = db.select_all("misure").sum("v").await;
    eprintln!(
        "rimossi={} lettore={after:?} riapertura={current:?} seconda={other:?}",
        gc.files_removed
    );
    assert_eq!(after.ok(), Some(10));
    assert_eq!(current.unwrap(), 10);
    assert_eq!(other.unwrap(), 20);
}

#[tokio::test]
async fn lotto_respinto_non_esaurisce_altre_tabelle() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    table(&mut db, "a", path).unwrap();
    table(&mut db, "b", path).unwrap();
    db.insert("a", &row(&[10])).unwrap();
    let bad = db.insert_buffered("a", &explicit(&[0, u64::MAX], &[11, 12]));
    assert!(bad.is_err());
    let first = db.insert("b", &row(&[20]));
    drop(db);
    let db = ChunkDb::open(path).unwrap();
    let retry = db.insert_buffered("b", &row(&[21]));
    eprintln!("rifiutato={bad:?} altra_tabella={first:?} dopo_riapertura={retry:?}");
    assert_eq!(read(&db, "a").await.unwrap(), vec![(0, 10)]);
    assert!(first.is_ok() && retry.is_ok());
}

async fn upgrade(mode: &str, buffered: bool) {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().to_str().unwrap();
    let old_binary =
        std::env::var_os("CREA_LEGACY").expect("manca il programma di inizializzazione");
    assert!(std::process::Command::new(old_binary)
        .args([path, mode])
        .status()
        .unwrap()
        .success());
    let db = ChunkDb::open(path).unwrap();
    let before = read(&db, "t").await.unwrap();
    assert_eq!(before, vec![(0, 10)]);
    let result = if buffered {
        db.insert_buffered("t", &row(&[20]))
    } else {
        db.insert("t", &row(&[20]))
    };
    let during = read(&db, "t").await.unwrap();
    let flushed = db.flush_hot_buffer("t");
    drop(db);
    let db = ChunkDb::open(path).unwrap();
    let after = read(&db, "t").await.unwrap();
    eprintln!("origine={mode} buffered={buffered} prima={before:?} scrittura={result:?} ora={during:?} flush={flushed:?} riapertura={after:?}");
    result.unwrap();
    flushed.unwrap();
    for out in [during, after] {
        assert_eq!(out.len(), 2);
        assert_eq!(out[0], (0, 10));
        assert_ne!(out[1].0, 0);
        assert_eq!(out[1].1, 20);
    }
}

#[tokio::test]
async fn migrazione_controllo_id_generato() {
    upgrade("auto", false).await;
}
#[tokio::test]
async fn migrazione_id_esplicito_su_disco() {
    upgrade("disk", false).await;
}
#[tokio::test]
async fn migrazione_id_esplicito_poi_buffer() {
    upgrade("disk", true).await;
}
#[tokio::test]
async fn migrazione_id_esplicito_nel_wal() {
    upgrade("hot", false).await;
}

#[tokio::test]
async fn chiave_piccola_accettata_deve_essere_utilizzabile() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    let config = TableBuilder::new("t", path)
        .add_primary_key("id", "int16")
        .build();
    if db.create_table(config).is_err() {
        return;
    }
    let b = RecordBatch::try_from_iter([("id", Arc::new(Int16Array::from(vec![9])) as _)]).unwrap();
    db.insert("t", &b).unwrap();
    assert_eq!(
        db.select_all("t")
            .filter(Filter::eq("id", 9))
            .count()
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn wal_mancante_non_deve_dare_una_lettura_vecchia() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    table(&mut db, "t", path).unwrap();
    db.insert("t", &row(&[10])).unwrap();
    db.update_rows("t", &explicit(&[0], &[35])).unwrap();
    let before = read(&db, "t").await.unwrap();
    assert_eq!(before, vec![(0, 35)]);
    drop(db);
    let wal = tmp.path().join("wal/patches.wal");
    let saved = tmp.path().join("escluso.wal");
    std::fs::rename(&wal, &saved).unwrap();
    let opened = ChunkDb::open(path);
    let observed = match opened {
        Ok(db) => read(&db, "t").await,
        Err(e) => Err(e),
    };
    eprintln!(
        "WAL assente: prima={before:?} riapertura={observed:?} nuovo_file={:?}",
        wal.metadata().map(|m| m.len())
    );
    std::fs::rename(&saved, &wal).unwrap();
    let db = ChunkDb::open(path).unwrap();
    assert_eq!(read(&db, "t").await.unwrap(), before);
    if let Ok(actual) = observed {
        assert_eq!(actual, before);
    }
}

#[tokio::test]
async fn checkpoint_di_un_handle_precedente_non_deve_scartare_i_nuovi_commit() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    table(&mut db, "t", path).unwrap();
    db.insert("t", &row(&[10])).unwrap();
    let stale = db.patch_log().clone();
    drop(db);
    let Ok(db) = ChunkDb::open(path) else { return };
    db.update_rows("t", &explicit(&[0], &[35])).unwrap();
    let checkpoint = stale.checkpoint();
    let before = read(&db, "t").await.unwrap();
    drop(stale);
    drop(db);
    let db = ChunkDb::open(path).unwrap();
    let after = read(&db, "t").await.unwrap();
    eprintln!("checkpoint={checkpoint:?} prima={before:?} dopo={after:?}");
    assert_eq!(before, vec![(0, 35)]);
    assert_eq!(after, before);
}

#[tokio::test]
async fn controllo_nuovo_archivio_id_esplicito() {
    for hot in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().to_str().unwrap();
        let mut db = ChunkDb::open(path).unwrap();
        table(&mut db, "t", path).unwrap();
        if hot {
            db.insert_buffered("t", &explicit(&[0], &[10])).unwrap();
        } else {
            db.insert("t", &explicit(&[0], &[10])).unwrap();
        }
        drop(db);
        let db = ChunkDb::open(path).unwrap();
        db.insert_buffered("t", &row(&[20])).unwrap();
        assert_eq!(read(&db, "t").await.unwrap(), vec![(0, 10), (1, 20)]);
        db.flush_hot_buffer("t").unwrap();
        drop(db);
        let db = ChunkDb::open(path).unwrap();
        assert_eq!(read(&db, "t").await.unwrap(), vec![(0, 10), (1, 20)]);
    }
}

#[tokio::test]
async fn controllo_gc_con_directory_distinte() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    for t in ["misure", "misure_b"] {
        table(&mut db, t, path).unwrap();
        db.insert(t, &row(&[10])).unwrap();
    }
    let old = db.create_executor("misure").unwrap();
    db.update_rows("misure", &explicit(&[0], &[35])).unwrap();
    db.compact("misure").unwrap();
    for t in ["misure_b", "misure"] {
        assert_eq!(
            db.collect_garbage(t, Duration::ZERO).unwrap().files_removed,
            0
        );
    }
    assert_eq!(old.sum(&[], "v").await.unwrap(), 10);
    drop(old);
    assert_eq!(
        db.collect_garbage("misure", Duration::ZERO)
            .unwrap()
            .files_removed,
        1
    );
    assert_eq!(db.select_all("misure").sum("v").await.unwrap(), 35);
    assert_eq!(db.select_all("misure_b").sum("v").await.unwrap(), 10);
}

#[tokio::test]
async fn controllo_checkpoint_della_sessione_corrente() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    table(&mut db, "t", path).unwrap();
    db.insert("t", &row(&[10])).unwrap();
    drop(db);
    let db = ChunkDb::open(path).unwrap();
    db.update_rows("t", &explicit(&[0], &[35])).unwrap();
    db.patch_log().checkpoint().unwrap();
    drop(db);
    let db = ChunkDb::open(path).unwrap();
    assert_eq!(read(&db, "t").await.unwrap(), vec![(0, 35)]);
}
