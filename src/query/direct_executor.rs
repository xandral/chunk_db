use arrow::array::{Array, BooleanArray};
use arrow::datatypes::Schema;
use arrow::record_batch::{RecordBatch, RecordBatchReader};
use rayon::prelude::*;
use std::borrow::Cow;
use std::path::PathBuf;
use std::sync::Arc;

use super::aggregate::NumericStats;
use crate::api::database::{hot_buffer_key, patch_key};
use crate::catalog::{HashRegistry, VersionCatalog};
use crate::config::table_config::RowIdStrategy;
use crate::config::TableConfig;
use crate::partitioning::{i64_to_ordered_u64, ColumnGroupMapper};
use crate::query::chunk_merger::{group_chunks_by_row_key, vertical_join, RowKey};
use crate::query::filter::{CompositeFilter, Filter, FilterOp, FilterValue};
use crate::query::pruning::prune_snapshot;
use crate::storage::{chunk_path, ChunkCache, ChunkInfo};
use crate::write::patch_apply::{
    align_schema, merge_buffered, project_patches_to_schema, row_ids,
};
use crate::write::patch_log::{PatchEntry, PatchMap};
use crate::write::{apply_patches, PatchLog, PatchOp};
use crate::{ChunkDbError, Result};

fn affected_ids(entry: &PatchEntry) -> Result<&[u64]> {
    match &entry.op {
        PatchOp::Insert(rows) | PatchOp::Update(rows) => row_ids(rows),
        PatchOp::Delete(ids) => Ok(ids),
    }
}

fn relevant_patches(
    entries: &[PatchEntry],
    (lo, hi): (u64, u64),
) -> Result<Cow<'_, [PatchEntry]>> {
    // Broad predicates often touch every entry. Only copy after a miss.
    let mut selected = None;
    for (index, entry) in entries.iter().enumerate() {
        if !affected_ids(entry)?.iter().any(|&id| lo <= id && id <= hi) {
            selected.get_or_insert_with(|| entries[..index].to_vec());
        } else if let Some(kept) = &mut selected {
            kept.push(entry.clone());
        }
    }
    Ok(selected.map_or(Cow::Borrowed(entries), Cow::Owned))
}

/// The newest overlapping change may contain the entire requested interval.
/// Require a contiguous run of IDs. A gap, a delete or a partial overwrite
/// falls back to the ordinary scan. Never cache this partial result.
fn covering_update(entries: &[PatchEntry], (lo, hi): (u64, u64)) -> Result<Option<RecordBatch>> {
    for entry in entries.iter().rev() {
        let ids = affected_ids(entry)?;
        let Some(start) = ids.iter().position(|&id| lo <= id && id <= hi) else {
            continue;
        };
        let PatchOp::Update(rows) = &entry.op else {
            break;
        };
        // Check before adding one, including for a range ending at u64::MAX.
        if hi - lo >= (ids.len() - start) as u64 {
            break;
        }
        let count = (hi - lo) as usize + 1;
        if ids[start..start + count]
            .iter()
            .enumerate()
            .all(|(i, &id)| id == lo + i as u64)
        {
            return Ok(Some(rows.slice(start, count)));
        }
        break;
    }
    Ok(None)
}

/// Reads one table as of the instant when the executor was created. Later
/// writes and GC neither change its rows nor wait for it.
pub struct DirectExecutor {
    config: Arc<TableConfig>,
    // Keep the database lock alive until the last read.
    _catalog: Arc<VersionCatalog>,
    /// Holding this list also keeps its files on disk.
    chunks: Arc<[ChunkInfo]>,
    patches: PatchMap,
    unchecked_through: u64,
    hash_registries: Arc<Vec<HashRegistry>>,
    column_mapper: Arc<ColumnGroupMapper>,
    base_path: PathBuf,
    schema: Arc<Schema>,
    chunk_cache: Arc<ChunkCache>,
}

impl DirectExecutor {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        config: Arc<TableConfig>,
        catalog: Arc<VersionCatalog>,
        patch_log: &PatchLog,
        hash_registries: Arc<Vec<HashRegistry>>,
        column_mapper: Arc<ColumnGroupMapper>,
        base_path: PathBuf,
        chunk_cache: Arc<ChunkCache>,
    ) -> Result<Self> {
        let (chunks, patches) =
            catalog.capture(&config.name, || patch_log.snapshot(&config.name))?;
        Ok(Self {
            schema: config.arrow_schema(),
            config,
            _catalog: catalog,
            chunks,
            patches,
            unchecked_through: patch_log.unchecked_through(),
            hash_registries,
            column_mapper,
            base_path,
            chunk_cache,
        })
    }

    pub async fn execute(
        &self,
        filters: &[Filter],
        composite: Option<CompositeFilter>,
        projection: Option<&[String]>,
    ) -> Result<Vec<RecordBatch>> {
        // Only conjuncts required on every branch are safe for storage pruning.
        // Evaluate the expression tree once per batch, avoiding the Cartesian
        // product of OR branches and a second pass for deduplication.
        let mut mandatory = filters.to_vec();
        let mut required = filters.iter().collect::<Vec<_>>();
        if let Some(expr) = &composite {
            mandatory.extend(expr.flatten());
            collect_filters(expr, &mut required);
        }
        let mut extended = projection.map(|p| p.to_vec());
        if let Some(cols) = &extended {
            if cols.is_empty() {
                return Err(ChunkDbError::InvalidQuery(
                    "projection cannot be empty".into(),
                ));
            }
        }
        for filter in required {
            validate_filter(&self.schema, filter)?;
            if let Some(cols) = &mut extended {
                if !cols.contains(&filter.column) {
                    cols.push(filter.column.clone());
                }
            }
        }
        let indices = extended
            .as_ref()
            .map(|cols| {
                cols.iter()
                    .map(|name| self.schema.index_of(name))
                    .collect::<std::result::Result<Vec<_>, _>>()
            })
            .transpose()?;
        let pruned = prune_snapshot(
            &self.config,
            &self.chunks,
            &self.hash_registries,
            &self.column_mapper,
            &mandatory,
            indices.as_deref(),
            &self.schema,
        )?;
        let mut groups: Vec<_> = group_chunks_by_row_key(pruned).into_iter().collect();
        groups.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let finish = |batch| -> Result<_> {
            let batch = apply_row_filters(batch, filters, composite.as_ref())?;
            if let Some(cols) = projection {
                apply_final_projection(batch, cols)
            } else {
                Ok(batch)
            }
        };
        let mut batches = groups
            .into_par_iter()
            .map(|(key, mut chunks)| {
                chunks.sort_unstable_by_key(|c| c.coord.col_group);
                finish(self.scan_row_key(&key, &chunks, &mandatory, extended.as_deref())?)
            })
            .collect::<Result<Vec<_>>>()?;

        // The snapshot includes either buffered rows or their materialized
        // versions. Buffered IDs were checked against all live rows on write.
        if let Some(hot) = self.patches.get(&hot_buffer_key(&self.config.name)) {
            // Only immutable row IDs can be used before merging corrections.
            // Retain every operation touching a candidate, in snapshot order.
            let selected;
            let hot = if let Some(bounds) = self.id_bounds(hot, &mandatory) {
                selected = relevant_patches(hot, bounds)?;
                selected.as_ref()
            } else {
                hot.as_slice()
            };
            let mut inserts = Vec::with_capacity(hot.len());
            for entry in hot {
                if let PatchOp::Insert(batch) = &entry.op {
                    inserts.push(align_schema(batch.clone(), &self.schema)?);
                }
            }
            // Without corrections there is nothing to join or copy.
            if inserts.len() < hot.len() {
                inserts = vec![merge_buffered(&self.schema, hot)?];
            }
            for batch in inserts {
                batches.push(finish(batch)?);
            }
        }
        if batches.is_empty() {
            batches.push(finish(RecordBatch::new_empty(self.schema.clone()))?);
        }
        Ok(batches)
    }

    pub async fn execute_composite(
        &self,
        composite: CompositeFilter,
        projection: Option<&[String]>,
    ) -> Result<Vec<RecordBatch>> {
        self.execute(&[], Some(composite), projection).await
    }

    /// Conservative inclusive bounds from mandatory, validated predicates.
    /// String and composite identities do not preserve order.
    fn id_bounds(&self, entries: &[PatchEntry], filters: &[Filter]) -> Option<(u64, u64)> {
        // Patch lists are ordered by transaction, including during WAL replay.
        if entries.first()?.tx_id <= self.unchecked_through {
            return None;
        }
        let mut lo = 0;
        let mut hi = u64::MAX;
        for f in filters {
            let value = match (&self.config.row_id_strategy, &f.value) {
                (_, FilterValue::UInt(v)) if f.column == "__row_id" => *v,
                (RowIdStrategy::SingleColumn(key), FilterValue::Int(v)) if key == &f.column => {
                    i64_to_ordered_u64(*v)
                }
                (RowIdStrategy::SingleColumn(key), FilterValue::UInt(v)) if key == &f.column => *v,
                _ => continue,
            };
            match f.op {
                FilterOp::Eq => {
                    lo = lo.max(value);
                    hi = hi.min(value);
                }
                FilterOp::GtEq => lo = lo.max(value),
                FilterOp::LtEq => hi = hi.min(value),
                FilterOp::Gt => lo = lo.max(value.checked_add(1)?),
                FilterOp::Lt => hi = hi.min(value.checked_sub(1)?),
                FilterOp::NotEq => {}
            }
        }
        (lo <= hi && (lo != 0 || hi != u64::MAX)).then_some((lo, hi))
    }

    fn scan_row_key(
        &self,
        row_key: &RowKey,
        chunks: &[ChunkInfo],
        filters: &[Filter],
        projection: Option<&[String]>,
    ) -> Result<RecordBatch> {
        let pk = patch_key(&self.config.name, row_key.level, row_key.row_bucket);
        let patches = self.patches.get(&pk).map_or(&[][..], Vec::as_slice);
        // A full patched cell can serve every query on the same files with the
        // same changes. Changes are only appended, or retired with new files.
        let cached = (projection.is_none() && !patches.is_empty()).then(|| {
            let mut source: Vec<u64> = chunks.iter().map(|chunk| chunk.version).collect();
            source.extend(patches.iter().map(|patch| patch.tx_id));
            (row_key.cache_key(&self.config.name), source)
        });
        if let Some((key, source)) = &cached {
            if let Some(batch) = self.chunk_cache.get(key, source) {
                return Ok(batch);
            }
        }
        // The proof covers one file only. Never bypass a join or assume that
        // patches for other hash/range cells belong to this one.
        let grid = &self.config.partitioning;
        let verified_bounds = self.id_bounds(patches, filters).filter(|_| {
            let [chunk] = chunks else { return false };
            chunk.coord.col_group == 0
                && grid.range_dimensions.is_empty()
                && grid.hash_dimensions.is_empty()
                && self
                    .chunk_cache
                    .get(&row_key.checked_id_key(&self.config.name), &[chunk.version])
                    .is_some()
        });
        if let Some(bounds) = verified_bounds {
            if let Some(rows) = covering_update(patches, bounds)? {
                return crate::write::patch_apply::project_batch(&rows, &self.schema);
            }
        }
        let updated = self.matching_updates(patches, filters)?;
        let reads = chunks
            .par_iter()
            .map(|chunk| {
                let path = chunk_path(
                    &self.base_path,
                    &self.config.name,
                    &chunk.coord,
                    chunk.version,
                );
                read_parquet_sync_with_pruning(path, filters, &updated, projection)
            })
            .collect::<Result<Vec<_>>>()?;
        let complete = reads.iter().all(|(_, complete)| *complete);
        let mut batch = vertical_join(reads.into_iter().map(|(batch, _)| batch).collect())?;
        // Physical column groups can be ordered differently from the table.
        if projection.is_none() {
            let schema = batch.schema();
            let columns = self
                .schema
                .fields()
                .iter()
                .map(|field| Ok(batch.column(schema.index_of(field.name())?).clone()))
                .collect::<Result<Vec<_>>>()?;
            batch = RecordBatch::try_new(self.schema.clone(), columns)?;
        } else {
            batch = align_schema(batch, &self.schema)?;
        }
        if !patches.is_empty() {
            let projected = project_patches_to_schema(patches, &batch.schema())?;
            batch = apply_patches(batch, &projected)?;
            if let Some((key, source)) = cached.filter(|_| complete) {
                self.chunk_cache.put(key, source, batch.clone());
            }
        }
        Ok(batch)
    }

    /// Sorted IDs of the rows with a pending correction that satisfies the
    /// filters. File statistics describe the values before the correction, so
    /// they cannot exclude these rows. A correction is a complete row: any
    /// other one leaves its row outside the result, whatever the file holds.
    fn matching_updates(&self, patches: &[PatchEntry], filters: &[Filter]) -> Result<Vec<u64>> {
        if filters.is_empty() {
            return Ok(vec![]);
        }
        let mut updates = Vec::new();
        for patch in patches {
            if let PatchOp::Update(rows) = &patch.op {
                updates.push(align_schema(rows.clone(), &self.schema)?);
            }
        }
        let rows = arrow::compute::concat_batches(&self.schema, &updates)?;
        let mut ids = row_ids(&apply_row_filters(rows, filters, None)?)?.to_vec();
        ids.sort_unstable();
        Ok(ids)
    }

    pub async fn count(&self, filters: &[Filter]) -> Result<i64> {
        let batches = self
            .execute(filters, None, Some(&["__row_id".into()]))
            .await?;
        Ok(batches.iter().map(|b| b.num_rows() as i64).sum())
    }

    async fn stats(&self, filters: &[Filter], column: &str) -> Result<NumericStats> {
        let batches = self.execute(filters, None, Some(&[column.into()])).await?;
        NumericStats::from_batches(&batches, column)
    }

    pub async fn sum(&self, filters: &[Filter], column: &str) -> Result<i64> {
        self.stats(filters, column).await?.sum()
    }

    pub async fn avg(&self, filters: &[Filter], column: &str) -> Result<f64> {
        Ok(self.stats(filters, column).await?.avg())
    }

    pub async fn min_opt(&self, filters: &[Filter], column: &str) -> Result<Option<i64>> {
        self.stats(filters, column).await?.min()
    }

    pub async fn max_opt(&self, filters: &[Filter], column: &str) -> Result<Option<i64>> {
        self.stats(filters, column).await?.max()
    }

    pub async fn sum_f64(&self, filters: &[Filter], column: &str) -> Result<f64> {
        Ok(self.stats(filters, column).await?.sum_f64())
    }

    pub async fn min_f64(&self, filters: &[Filter], column: &str) -> Result<Option<f64>> {
        Ok(self.stats(filters, column).await?.min_f64())
    }

    pub async fn max_f64(&self, filters: &[Filter], column: &str) -> Result<Option<f64>> {
        Ok(self.stats(filters, column).await?.max_f64())
    }

    /// Retains the legacy empty result. Use min_opt to distinguish i64::MAX.
    pub async fn min(&self, filters: &[Filter], column: &str) -> Result<i64> {
        Ok(self.min_opt(filters, column).await?.unwrap_or(i64::MAX))
    }

    /// Retains the legacy empty result. Use max_opt to distinguish i64::MIN.
    pub async fn max(&self, filters: &[Filter], column: &str) -> Result<i64> {
        Ok(self.max_opt(filters, column).await?.unwrap_or(i64::MIN))
    }
}

fn collect_filters<'a>(expr: &'a CompositeFilter, output: &mut Vec<&'a Filter>) {
    match expr {
        CompositeFilter::Single(f) => output.push(f),
        CompositeFilter::And(children) | CompositeFilter::Or(children) => {
            for child in children {
                collect_filters(child, output);
            }
        }
    }
}

fn apply_final_projection(batch: RecordBatch, projection: &[String]) -> Result<RecordBatch> {
    let schema = batch.schema();
    let indices = projection
        .iter()
        .map(|name| schema.index_of(name))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(batch.project(&indices)?)
}

fn validate_filter(schema: &Schema, filter: &Filter) -> Result<()> {
    // Validate before pruning so a query on an empty table has the same
    // contract as the same query on a populated table.
    let field = schema.field_with_name(&filter.column)?;
    let empty = arrow::array::new_empty_array(field.data_type());
    compare(&empty, filter).map(|_| ())
}

fn compare(column: &arrow::array::ArrayRef, filter: &Filter) -> Result<BooleanArray> {
    use arrow::array::{
        AsArray, Int64Array, StringArray, TimestampMicrosecondArray, UInt64Array,
    };
    use arrow::compute::kernels::cmp;
    use arrow::datatypes::{DataType, Float64Type, TimeUnit};

    macro_rules! numeric {
        ($column:expr, $scalar:expr) => {{
            let array = $column;
            let scalar = $scalar;
            match filter.op {
                FilterOp::Eq => cmp::eq(array, &scalar)?,
                FilterOp::NotEq => cmp::neq(array, &scalar)?,
                FilterOp::Gt => cmp::gt(array, &scalar)?,
                FilterOp::GtEq => cmp::gt_eq(array, &scalar)?,
                FilterOp::Lt => cmp::lt(array, &scalar)?,
                FilterOp::LtEq => cmp::lt_eq(array, &scalar)?,
            }
        }};
    }

    if let (DataType::Float32 | DataType::Float64, Some(bound)) =
        (column.data_type(), filter.value.as_float_bound())
    {
        // Arrow's kernels use a total order, where NaN exceeds every number
        // and the zeros differ. Rust's operators follow IEEE 754.
        let wide = arrow::compute::cast(column, &DataType::Float64)?;
        return Ok(BooleanArray::from_unary(
            wide.as_primitive::<Float64Type>(),
            |v| match filter.op {
                FilterOp::Eq => v == bound,
                FilterOp::NotEq => v != bound,
                FilterOp::Gt => v > bound,
                FilterOp::GtEq => v >= bound,
                FilterOp::Lt => v < bound,
                FilterOp::LtEq => v <= bound,
            },
        ));
    }

    Ok(match (column.data_type(), &filter.value) {
        (DataType::Int64, FilterValue::Int(v)) => numeric!(column, Int64Array::new_scalar(*v)),
        (DataType::Int8 | DataType::Int16 | DataType::Int32, FilterValue::Int(v)) => {
            let wide = arrow::compute::cast(column, &DataType::Int64)?;
            numeric!(&wide, Int64Array::new_scalar(*v))
        }
        (DataType::UInt64, FilterValue::UInt(v)) => numeric!(column, UInt64Array::new_scalar(*v)),
        (DataType::UInt8 | DataType::UInt16 | DataType::UInt32, FilterValue::UInt(v)) => {
            let wide = arrow::compute::cast(column, &DataType::UInt64)?;
            numeric!(&wide, UInt64Array::new_scalar(*v))
        }
        (DataType::Timestamp(TimeUnit::Microsecond, None), FilterValue::Int(v)) => {
            numeric!(column, TimestampMicrosecondArray::new_scalar(*v))
        }
        (DataType::Utf8, FilterValue::String(v))
            if matches!(filter.op, FilterOp::Eq | FilterOp::NotEq) =>
        {
            numeric!(column, StringArray::new_scalar(v.as_str()))
        }
        (DataType::Boolean, FilterValue::Bool(v))
            if matches!(filter.op, FilterOp::Eq | FilterOp::NotEq) =>
        {
            numeric!(column, BooleanArray::new_scalar(*v))
        }
        _ => {
            return Err(ChunkDbError::InvalidQuery(format!(
                "unsupported filter on {} ({:?}) with {:?} {:?}",
                filter.column,
                column.data_type(),
                filter.op,
                filter.value
            )))
        }
    })
}

fn filter_mask(batch: &RecordBatch, filter: &Filter) -> Result<BooleanArray> {
    compare(
        batch.column(batch.schema().index_of(&filter.column)?),
        filter,
    )
}

fn expression_mask(batch: &RecordBatch, expr: &CompositeFilter) -> Result<BooleanArray> {
    match expr {
        CompositeFilter::Single(filter) => filter_mask(batch, filter),
        CompositeFilter::And(children) | CompositeFilter::Or(children) => {
            let and = matches!(expr, CompositeFilter::And(_));
            let mut children = children.iter();
            let Some(first) = children.next() else {
                return Ok(BooleanArray::from(vec![and; batch.num_rows()]));
            };
            let mut mask = expression_mask(batch, first)?;
            for child in children {
                let other = expression_mask(batch, child)?;
                mask = if and {
                    arrow::compute::and_kleene(&mask, &other)?
                } else {
                    arrow::compute::or_kleene(&mask, &other)?
                };
            }
            Ok(mask)
        }
    }
}

fn apply_row_filters(
    batch: RecordBatch,
    filters: &[Filter],
    composite: Option<&CompositeFilter>,
) -> Result<RecordBatch> {
    if batch.num_rows() == 0 {
        return Ok(batch);
    }
    let mut mask = composite
        .map(|expr| expression_mask(&batch, expr))
        .transpose()?;
    for filter in filters {
        let condition = filter_mask(&batch, filter)?;
        mask = Some(match mask {
            Some(previous) => arrow::compute::and_kleene(&previous, &condition)?,
            None => condition,
        });
    }
    match mask {
        Some(mask) => Ok(arrow::compute::filter_record_batch(&batch, &mask)?),
        None => Ok(batch),
    }
}

/// Synchronous Parquet reading with row group pruning (rayon-compatible).
///
/// `updated` holds the sorted IDs whose groups are read even if the stored
/// values cannot match. The flag tells whether the result holds every row of
/// the file.
fn read_parquet_sync_with_pruning(
    path: PathBuf,
    filters: &[Filter],
    updated: &[u64],
    projection: Option<&[String]>,
) -> Result<(RecordBatch, bool)> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::arrow::ProjectionMask;
    use std::fs::File;

    let file = File::open(&path)?;
    let mut builder = ParquetRecordBatchReaderBuilder::try_new(file)?;

    // Missing columns are ignored here and evaluated after the vertical join.
    let metadata = builder.metadata().clone();
    let schema = builder.parquet_schema();
    let valid_row_groups: Vec<usize> = (0..metadata.num_row_groups())
        .filter(|&i| {
            let group = metadata.row_group(i);
            should_read_row_group(group, schema, filters) || may_hold_ids(group, schema, updated)
        })
        .collect();
    let complete = valid_row_groups.len() == metadata.num_row_groups();

    // An empty selection must stay empty. Omitting `with_row_groups` here
    // would mean "read every group" and silently undo successful pruning.
    builder = builder.with_row_groups(valid_row_groups);

    // Column projection
    if let Some(cols) = projection {
        let arrow_schema = builder.schema();
        let mut indices = vec![0]; // Always include __row_id at index 0

        for col_name in cols {
            if let Ok(idx) = arrow_schema.index_of(col_name) {
                if !indices.contains(&idx) {
                    indices.push(idx);
                }
            }
        }

        let mask = ProjectionMask::roots(builder.parquet_schema(), indices);
        builder = builder.with_projection(mask);
    }

    let reader = builder.build()?;
    let reader_schema = reader.schema();

    // Collect and merge batches
    let batches: Vec<_> = reader.collect::<std::result::Result<Vec<_>, _>>()?;

    if batches.is_empty() {
        // Use the actual Parquet schema instead of hardcoded Int64
        return Ok((RecordBatch::new_empty(reader_schema), complete));
    }

    let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches)?;
    Ok((batch, complete))
}

/// Whether a row group may contain one of these sorted row IDs.
fn may_hold_ids(
    row_group: &parquet::file::metadata::RowGroupMetaData,
    schema: &parquet::schema::types::SchemaDescriptor,
    ids: &[u64],
) -> bool {
    use parquet::file::statistics::Statistics;
    if ids.is_empty() {
        return false;
    }
    let column = (0..schema.num_columns()).find(|&i| schema.column(i).name() == "__row_id");
    let Some(Statistics::Int64(limits)) =
        column.and_then(|i| row_group.column(i).statistics())
    else {
        return true;
    };
    // Parquet stores the unsigned limits in a signed type.
    match (limits.min_opt(), limits.max_opt()) {
        (Some(&min), Some(&max)) if min as u64 <= max as u64 => {
            let next = ids.partition_point(|&id| id < min as u64);
            ids.get(next).is_some_and(|&id| id <= max as u64)
        }
        _ => true,
    }
}

/// Simple row group pruning using Parquet statistics
fn should_read_row_group(
    row_group: &parquet::file::metadata::RowGroupMetaData,
    schema: &parquet::schema::types::SchemaDescriptor,
    filters: &[Filter],
) -> bool {
    use parquet::file::statistics::Statistics;

    for filter in filters {
        // Find column index
        let col_idx = (0..schema.num_columns()).find(|&i| schema.column(i).name() == filter.column);

        let Some(col_idx) = col_idx else {
            continue;
        };

        let Some(stats) = row_group.column(col_idx).statistics() else {
            continue;
        };

        let op = filter.op;
        let keep = match (stats, &filter.value) {
            (Statistics::Int64(s), FilterValue::Int(v)) => {
                may_match(op, v, s.min_opt(), s.max_opt())
            }
            (Statistics::ByteArray(s), FilterValue::String(v)) => may_match(
                op,
                &v.as_bytes(),
                s.min_opt().map(|v| v.data()).as_ref(),
                s.max_opt().map(|v| v.data()).as_ref(),
            ),
            // Statistics skip NaN, and no pruning operator matches one.
            (Statistics::Double(s), value) => value
                .as_float_bound()
                .is_none_or(|v| may_match(op, &v, s.min_opt(), s.max_opt())),
            (Statistics::Float(s), value) => value.as_float_bound().is_none_or(|v| {
                let wide = |v: Option<&f32>| v.map(|v| f64::from(*v));
                may_match(op, &v, wide(s.min_opt()).as_ref(), wide(s.max_opt()).as_ref())
            }),
            _ => true,
        };
        if !keep {
            return false;
        }
    }

    true // Read this row group
}

/// Whether a group with these limits may hold a value satisfying the filter.
/// Without limits, or with incomparable ones, it may.
fn may_match<T: PartialOrd>(op: FilterOp, bound: &T, min: Option<&T>, max: Option<&T>) -> bool {
    let (Some(min), Some(max)) = (min, max) else {
        return true;
    };
    !match op {
        FilterOp::Eq => bound < min || bound > max,
        FilterOp::Gt => max <= bound,
        FilterOp::GtEq => max < bound,
        FilterOp::Lt => min >= bound,
        FilterOp::LtEq => min > bound,
        FilterOp::NotEq => false,
    }
}
