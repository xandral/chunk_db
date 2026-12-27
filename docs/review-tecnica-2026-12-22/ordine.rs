//! Stesso lotto, due celle oltre soglia. Una può dividersi localmente, l'altra solo per riga.
use arrow::array::{Array, StringArray, UInt64Array};
use chunk_db::{ChunkDb, RecordBatch, TableBuilder};
use std::collections::BTreeMap;
use std::sync::Arc;
use xxhash_rust::xxh3::xxh3_64;

#[tokio::test]
async fn ordine_split() {
    let labels = [0, 1, 2].map(|bucket| {
        (0..1000)
            .map(|i| format!("s{i}"))
            .find(|s| xxh3_64(s.as_bytes()) % 4 == bucket)
            .unwrap()
    });
    let ids: Vec<u64> = (0..8).chain(16..24).collect();
    let sensors: Vec<_> = ids
        .iter()
        .map(|&id| {
            let which = if id % 16 >= 4 {
                1
            } else {
                2 * (id as usize % 2)
            };
            labels[which].as_str()
        })
        .collect();
    let data = RecordBatch::try_from_iter([
        ("id", Arc::new(UInt64Array::from(ids.clone())) as _),
        ("sensor", Arc::new(StringArray::from(sensors.clone())) as _),
    ])
    .unwrap();
    let mut counts = BTreeMap::new();
    for _ in 0..32 {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().to_str().unwrap();
        let mut db = ChunkDb::open(path).unwrap();
        db.create_table(
            TableBuilder::new("t", path)
                .add_column("id", "UInt64", false)
                .add_column("sensor", "Utf8", false)
                .chunk_rows(32)
                .max_cell_rows(6)
                .with_primary_key_as_row_id("id")
                .add_hash_dimension("sensor", 2)
                .build(),
        )
        .unwrap();
        db.insert("t", &data).unwrap();
        let before = db.adaptive_grid_stats("t").unwrap();
        drop(db);
        let db = ChunkDb::open(path).unwrap();
        assert_eq!(db.adaptive_grid_stats("t").unwrap(), before);
        let mut got = Vec::new();
        for b in db.select_all("t").execute().await.unwrap() {
            let id = b
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let sensor = b
                .column_by_name("sensor")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for i in 0..b.num_rows() {
                assert!(id.is_valid(i) && sensor.is_valid(i));
                got.push((id.value(i), sensor.value(i).to_owned()));
            }
        }
        got.sort_unstable();
        assert!(got
            .iter()
            .map(|(i, s)| (*i, s.as_str()))
            .eq(ids.iter().copied().zip(sensors.iter().copied())));
        *counts
            .entry((
                before.physical_chunks,
                before.row_internal_cells,
                before.hash_splits,
            ))
            .or_insert(0) += 1;
    }
    eprintln!("(file, nodi riga, nodi hash) -> frequenze {counts:?}");
}
