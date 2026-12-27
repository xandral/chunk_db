//! Compilare solo con il codice precedente, nella copia temporanea.
use arrow::array::{Int64Array, UInt64Array};
use chunk_db::{ChunkDb, RecordBatch, TableBuilder};
use std::sync::Arc;

fn main() {
    let dir = std::env::args().nth(1).expect("percorso archivio di prova");
    let mut db = ChunkDb::open(&dir).unwrap();
    db.create_table(
        TableBuilder::new("t", &dir)
            .add_column("v", "Int64", false)
            .with_snowflake_id()
            .build(),
    )
    .unwrap();
    let row = RecordBatch::try_from_iter([
        ("__row_id", Arc::new(UInt64Array::from(vec![0])) as _),
        ("v", Arc::new(Int64Array::from(vec![10])) as _),
    ])
    .unwrap();
    match std::env::args().nth(2).unwrap().as_str() {
        "disk" => db.insert("t", &row).unwrap(),
        "hot" => db.insert_buffered("t", &row).unwrap(),
        "auto" => db.insert("t", &row.project(&[1]).unwrap()).unwrap(),
        _ => panic!("modalità non riconosciuta"),
    };
}
