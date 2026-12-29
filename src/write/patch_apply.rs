use arrow::array::{Array, BooleanArray, UInt64Array};
use arrow::compute;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use std::collections::{HashMap, HashSet};

use super::patch_log::{PatchEntry, PatchOp};

/// Older files inherited nullability from the first input batch. A column
/// declared nullable can therefore be physically required until its first
/// null update. Always project changes against the table declaration.
pub(crate) fn align_schema(batch: RecordBatch, table: &SchemaRef) -> crate::Result<RecordBatch> {
    let source = batch.schema();
    let fields = source
        .fields()
        .iter()
        .map(|field| table.field_with_name(field.name()).cloned())
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let schema = std::sync::Arc::new(arrow::datatypes::Schema::new(fields));
    if source == schema {
        return Ok(batch);
    }
    Ok(RecordBatch::try_new(schema, batch.columns().to_vec())?)
}

/// Project patch batches onto a chunk's schema before applying them.
///
/// Update/Insert patch batches carry the full table schema, but a chunk file
/// holds only `__row_id` + one column group. Applying an unprojected patch to
/// such a chunk fails on schema mismatch in `concat_batches`. This reorders /
/// subsets the patch columns to match the target schema by name; a column the
/// target needs but the patch lacks is a loud error. Delete patches carry no
/// batch and pass through unchanged.
pub fn project_patches_to_schema(
    patches: &[PatchEntry],
    schema: &SchemaRef,
) -> crate::Result<Vec<PatchEntry>> {
    patches
        .iter()
        .map(|entry| {
            let op = match &entry.op {
                PatchOp::Delete(ids) => PatchOp::Delete(ids.clone()),
                PatchOp::Update(batch) => PatchOp::Update(project_batch(batch, schema)?),
                PatchOp::Insert(batch) => PatchOp::Insert(project_batch(batch, schema)?),
            };
            Ok(PatchEntry {
                tx_id: entry.tx_id,
                op,
            })
        })
        .collect()
}

pub(crate) fn project_batch(batch: &RecordBatch, schema: &SchemaRef) -> crate::Result<RecordBatch> {
    let source_schema = batch.schema();
    let columns: crate::Result<Vec<_>> = schema
        .fields()
        .iter()
        .map(|field| {
            let idx = source_schema.index_of(field.name()).map_err(|_| {
                crate::ChunkDbError::Config(format!(
                    "patch batch is missing column '{}' required by the target chunk",
                    field.name()
                ))
            })?;
            Ok(batch.column(idx).clone())
        })
        .collect();
    Ok(RecordBatch::try_new(schema.clone(), columns?)?)
}

pub fn apply_patches(batch: RecordBatch, patches: &[PatchEntry]) -> crate::Result<RecordBatch> {
    apply_tracked(batch, patches, |_| {})
}

/// Combine consecutive updates and deletes by ID. One pass over a base
/// replaces all matching rows in place and preserves the order of survivors.
/// An insert is a barrier: a deleted ID may be reintroduced only by it.
pub(crate) fn apply_tracked(
    mut batch: RecordBatch,
    mut patches: &[PatchEntry],
    mut on_match: impl FnMut(u64),
) -> crate::Result<RecordBatch> {
    while !patches.is_empty() {
        let end = patches
            .iter()
            .position(|p| matches!(p.op, PatchOp::Insert(_)))
            .unwrap_or(patches.len());
        if end > 0 {
            batch = apply_changes(batch, &patches[..end], &mut on_match)?;
        }
        let Some((insert, remaining)) = patches[end..].split_first() else {
            break;
        };
        if let PatchOp::Insert(rows) = &insert.op {
            for &id in row_ids(rows)? {
                on_match(id);
            }
            batch = compute::concat_batches(&batch.schema(), &[batch, rows.clone()])?;
        }
        patches = remaining;
    }
    Ok(batch)
}

/// Current rows of the hot buffer: its inserts with their later corrections
/// and deletes applied. The writer never inserts an ID twice in one buffer, so
/// joining every insert first is equivalent to replaying the entries in turn
/// and copies the rows only once.
pub(crate) fn merge_buffered(
    schema: &SchemaRef,
    entries: &[PatchEntry],
) -> crate::Result<RecordBatch> {
    let (inserts, changes): (Vec<_>, Vec<_>) = project_patches_to_schema(entries, schema)?
        .into_iter()
        .partition(|entry| matches!(entry.op, PatchOp::Insert(_)));
    let rows = compute::concat_batches(
        schema,
        inserts.iter().filter_map(|entry| match &entry.op {
            PatchOp::Insert(rows) => Some(rows),
            _ => None,
        }),
    )?;
    apply_patches(rows, &changes)
}

/// Live buffered rows among `ids`, as (entry, row) positions of their current
/// version. A deleted ID is absent.
pub(crate) fn find_buffered(
    entries: &[PatchEntry],
    ids: &HashSet<u64>,
) -> crate::Result<HashMap<u64, (usize, usize)>> {
    let mut found = HashMap::new();
    for (index, entry) in entries.iter().enumerate() {
        match &entry.op {
            PatchOp::Insert(rows) | PatchOp::Update(rows) => {
                for (row, id) in row_ids(rows)?.iter().enumerate() {
                    if ids.contains(id) {
                        found.insert(*id, (index, row));
                    }
                }
            }
            PatchOp::Delete(deleted) => {
                for id in deleted {
                    found.remove(id);
                }
            }
        }
    }
    Ok(found)
}

pub(crate) fn row_ids(batch: &RecordBatch) -> crate::Result<&[u64]> {
    let ids = batch
        .column(batch.schema().index_of("__row_id")?)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .filter(|ids| ids.null_count() == 0)
        .ok_or_else(|| {
            crate::ChunkDbError::Serialization("__row_id must be non-null UInt64".into())
        })?;
    Ok(ids.values())
}

fn apply_changes(
    base: RecordBatch,
    patches: &[PatchEntry],
    on_match: &mut impl FnMut(u64),
) -> crate::Result<RecordBatch> {
    let mut inputs = vec![&base];
    let mut changes = HashMap::new();
    for entry in patches {
        match &entry.op {
            PatchOp::Update(rows) => {
                if rows.schema() != base.schema() {
                    return Err(crate::ChunkDbError::Config(
                        "update and base schemas differ".into(),
                    ));
                }
                let index = inputs.len();
                for (offset, &id) in row_ids(rows)?.iter().enumerate() {
                    // Once removed, a later update must not resurrect the row.
                    if !matches!(changes.get(&id), Some(None)) {
                        changes.insert(id, Some((index, offset)));
                    }
                }
                inputs.push(rows);
            }
            PatchOp::Delete(ids) => {
                for &id in ids {
                    changes.insert(id, None);
                }
            }
            PatchOp::Insert(_) => unreachable!("insert is handled at the batch boundary"),
        }
    }

    let mut indices = None;
    for (offset, id) in row_ids(&base)?.iter().enumerate() {
        if let Some(replacement) = changes.get(id) {
            on_match(*id);
            let output = indices.get_or_insert_with(|| {
                let mut v = Vec::with_capacity(base.num_rows());
                v.extend((0..offset).map(|i| (0, i)));
                v
            });
            if let Some(row) = replacement {
                output.push(*row);
            }
        } else if let Some(output) = &mut indices {
            output.push((0, offset));
        }
    }
    match indices {
        Some(indices) => Ok(compute::interleave_record_batch(&inputs, &indices)?),
        None => Ok(base),
    }
}

pub(crate) fn filter_batch(batch: &RecordBatch, mask: &BooleanArray) -> crate::Result<RecordBatch> {
    let filtered_columns: crate::Result<Vec<_>> = batch
        .columns()
        .iter()
        .map(|col| Ok(compute::filter(col, mask)?))
        .collect();
    Ok(RecordBatch::try_new(batch.schema(), filtered_columns?)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::patch_log::{PatchEntry, PatchOp};
    use arrow::array::{Int64Array, UInt64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    fn make_batch(row_ids: Vec<u64>, values: Vec<i64>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("__row_id", DataType::UInt64, false),
            Field::new("value", DataType::Int64, false),
        ]));
        RecordBatch::try_new(schema, vec![
            Arc::new(UInt64Array::from(row_ids)),
            Arc::new(Int64Array::from(values)),
        ]).unwrap()
    }

    fn assert_row_value(batch: &RecordBatch, row_id: u64, expected_value: i64) {
        let ids = batch.column(0).as_any().downcast_ref::<UInt64Array>().unwrap();
        let vals = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..batch.num_rows() {
            if ids.value(i) == row_id {
                assert_eq!(vals.value(i), expected_value,
                    "row_id={}: expected {}, got {}", row_id, expected_value, vals.value(i));
                return;
            }
        }
        panic!("row_id={} not found in batch", row_id);
    }

    #[test]
    fn test_apply_no_patches() {
        let base = make_batch(vec![1, 2, 3], vec![10, 20, 30]);
        let result = apply_patches(base, &[]).unwrap();
        assert_eq!(result.num_rows(), 3);
    }

    #[test]
    fn test_merge_update_single() {
        let base = make_batch(vec![1, 2, 3], vec![10, 20, 30]);
        let update = make_batch(vec![2], vec![999]);
        let result = apply_patches(base, &[PatchEntry { tx_id: 1, op: PatchOp::Update(update) }]).unwrap();
        assert_eq!(result.num_rows(), 3);
        assert_row_value(&result, 2, 999);
        assert_row_value(&result, 1, 10);
        assert_row_value(&result, 3, 30);
    }

    #[test]
    fn test_merge_update_missing_row() {
        let base = make_batch(vec![1, 2], vec![10, 20]);
        let update = make_batch(vec![99], vec![999]);
        let result = apply_patches(base, &[PatchEntry { tx_id: 1, op: PatchOp::Update(update) }]).unwrap();
        assert_eq!(result.num_rows(), 2);
        assert_row_value(&result, 1, 10);
        assert_row_value(&result, 2, 20);
    }

    #[test]
    fn test_filter_out() {
        let batch = make_batch(vec![1, 2, 3, 4, 5], vec![10, 20, 30, 40, 50]);
        let result = apply_patches(batch, &[PatchEntry { tx_id: 1, op: PatchOp::Delete(vec![2, 4]) }]).unwrap();
        assert_eq!(result.num_rows(), 3);
    }

    #[test]
    fn test_filter_out_missing() {
        let batch = make_batch(vec![1, 2], vec![10, 20]);
        let result = apply_patches(batch, &[PatchEntry { tx_id: 1, op: PatchOp::Delete(vec![99]) }]).unwrap();
        assert_eq!(result.num_rows(), 2);
    }

    #[test]
    fn test_append_rows() {
        let base = make_batch(vec![1, 2], vec![10, 20]);
        let new = make_batch(vec![3, 4], vec![30, 40]);
        let result = apply_patches(base, &[PatchEntry { tx_id: 1, op: PatchOp::Insert(new) }]).unwrap();
        assert_eq!(result.num_rows(), 4);
    }

    #[test]
    fn test_apply_mixed_sequence() {
        let base = make_batch(vec![1, 2, 3], vec![10, 20, 30]);
        let patches = vec![
            PatchEntry { tx_id: 1, op: PatchOp::Update(make_batch(vec![2], vec![200])) },
            PatchEntry { tx_id: 2, op: PatchOp::Delete(vec![3]) },
            PatchEntry { tx_id: 3, op: PatchOp::Insert(make_batch(vec![4], vec![40])) },
        ];
        let result = apply_patches(base, &patches).unwrap();
        assert_eq!(result.num_rows(), 3);
        assert_row_value(&result, 1, 10);
        assert_row_value(&result, 2, 200);
        assert_row_value(&result, 4, 40);
    }

    #[test]
    fn test_update_then_delete_same_row() {
        let base = make_batch(vec![1, 2], vec![10, 20]);
        let patches = vec![
            PatchEntry { tx_id: 1, op: PatchOp::Update(make_batch(vec![1], vec![999])) },
            PatchEntry { tx_id: 2, op: PatchOp::Delete(vec![1]) },
        ];
        let result = apply_patches(base, &patches).unwrap();
        assert_eq!(result.num_rows(), 1);
        assert_row_value(&result, 2, 20);
    }
}
