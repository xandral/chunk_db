use crate::config::TableConfig;
use crate::Result;
use arrow::array::{Array, ArrayRef, ArrowPrimitiveType, AsArray, RecordBatch};
use arrow::compute::{lexsort_to_indices, take, SortColumn};
use arrow::datatypes::*;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, Encoding};
use parquet::file::properties::WriterProperties;
use parquet::format::SortingColumn as ParquetSortingColumn;
use parquet::schema::types::ColumnPath;
use std::collections::HashSet;
use std::fs::File;
use std::path::Path;

const DEFAULT_MAX_ROW_GROUP_ROWS: usize = 8_192;

/// Sort a physical column-group batch and write it with bounded row groups,
/// an encoding chosen per column and Bloom filters for the hash dimensions.
///
/// Range dimensions lead the sort order, followed by hash dimensions and
/// `__row_id`. Only columns present in this physical group participate.
pub fn write_table_parquet<P: AsRef<Path>>(
    path: P,
    batch: &RecordBatch,
    config: &TableConfig,
) -> Result<()> {
    let sort_indices = physical_sort_indices(batch, config);
    let sorted = sort_batch(batch, &sort_indices)?;

    let configured_limit = config
        .partitioning
        .max_cell_rows
        .unwrap_or(config.partitioning.chunk_rows)
        .min(DEFAULT_MAX_ROW_GROUP_ROWS as u64)
        .max(1) as usize;
    let mut properties = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_write_batch_size(configured_limit.min(DEFAULT_MAX_ROW_GROUP_ROWS))
        .set_max_row_group_size(configured_limit);

    let schema = batch.schema();
    if !sort_indices.is_empty() {
        let sorting_columns = sort_indices
            .iter()
            .map(|&index| ParquetSortingColumn::new(index as i32, false, false))
            .collect();
        properties = properties.set_sorting_columns(Some(sorting_columns));
    }

    // Row IDs have no Bloom filter: coordinates and statistics already locate
    // them, and one filter per group outweighed the encoded IDs.
    for dimension in &config.partitioning.hash_dimensions {
        let name = dimension.column.as_str();
        if let Some(column) = sorted.column_by_name(name) {
            let ndv = bloom_filter_ndv(column.as_ref(), configured_limit);
            properties = properties
                .set_column_bloom_filter_enabled(ColumnPath::from(name), true)
                .set_column_bloom_filter_ndv(ColumnPath::from(name), ndv);
        }
    }

    // One row group from the middle stands for the whole file.
    let sample = sorted.num_rows().min(configured_limit);
    let start = (sorted.num_rows() - sample) / 2;
    for (field, column) in schema.fields().iter().zip(sorted.columns()) {
        if let Some(encoding) = fixed_encoding(&column.slice(start, sample)) {
            let path = ColumnPath::from(field.name().as_str());
            properties = properties
                .set_column_dictionary_enabled(path.clone(), false)
                .set_column_encoding(path, encoding);
        }
    }

    write_parquet(path, &sorted, Some(properties.build()))?;
    #[cfg(test)]
    crate::write::crash_tests::stop_at("first_file");
    Ok(())
}

/// Parquet uses one distinct-value estimate per column for the entire file.
/// Size string filters for the most diverse row group after sorting.
fn bloom_filter_ndv(column: &dyn Array, group_rows: usize) -> u64 {
    let cap = column.len().min(group_rows).max(1);
    let Some(strings) = column.as_string_opt::<i32>() else {
        return cap as u64;
    };

    let mut keys = strings.iter();
    let mut distinct = HashSet::<&str>::new();
    let mut largest = 1; // Empty and all-null columns still need a positive estimate.
    for _ in 0..column.len().div_ceil(group_rows) {
        distinct.clear();
        // Nulls occupy a row in the group but do not enter a Bloom filter.
        distinct.extend(keys.by_ref().take(group_rows).flatten());
        largest = largest.max(distinct.len());
        if largest == cap {
            break;
        }
    }
    largest as u64
}

/// The encoding for a numeric column when a dictionary would be larger.
///
/// IDs and timestamps grow almost regularly in a sorted file, so their
/// differences take a few bits. Readings repeat a limited set of values in no
/// order, and there a dictionary wins. Either choice inflates the other case,
/// hence the estimate. It ignores compression and only affects the size.
fn fixed_encoding(sample: &ArrayRef) -> Option<Encoding> {
    fn values<T: ArrowPrimitiveType>(
        array: &ArrayRef,
        bits: impl Fn(T::Native) -> i64,
    ) -> Vec<i64> {
        array.as_primitive::<T>().iter().flatten().map(bits).collect()
    }
    // Parquet stores integers of up to 32 bits in four bytes.
    let (width, integer, values) = match sample.data_type() {
        DataType::Int8 => (32, true, values::<Int8Type>(sample, i64::from)),
        DataType::Int16 => (32, true, values::<Int16Type>(sample, i64::from)),
        DataType::Int32 => (32, true, values::<Int32Type>(sample, i64::from)),
        DataType::Date32 => (32, true, values::<Date32Type>(sample, i64::from)),
        DataType::UInt8 => (32, true, values::<UInt8Type>(sample, i64::from)),
        DataType::UInt16 => (32, true, values::<UInt16Type>(sample, i64::from)),
        DataType::UInt32 => (32, true, values::<UInt32Type>(sample, i64::from)),
        DataType::Int64 => (64, true, values::<Int64Type>(sample, |v| v)),
        DataType::UInt64 => (64, true, values::<UInt64Type>(sample, |v| v as i64)),
        DataType::Timestamp(TimeUnit::Microsecond, _) => (
            64,
            true,
            values::<TimestampMicrosecondType>(sample, |v| v),
        ),
        DataType::Float32 => (
            32,
            false,
            values::<Float32Type>(sample, |v| i64::from(v.to_bits())),
        ),
        DataType::Float64 => (
            64,
            false,
            values::<Float64Type>(sample, |v| v.to_bits() as i64),
        ),
        _ => return None,
    };
    if values.is_empty() {
        return None;
    }
    let bit_width = |v: u64| u64::from(u64::BITS - v.leading_zeros());
    let count = values.len() as u64;

    let mut distinct = values.clone();
    distinct.sort_unstable();
    distinct.dedup();
    let distinct = distinct.len() as u64;
    let dictionary = distinct * width + count * bit_width(distinct - 1);
    if !integer {
        return (count * width <= dictionary).then_some(Encoding::PLAIN);
    }

    // Layout of DELTA_BINARY_PACKED: blocks with a minimum difference, split
    // into miniblocks packed at the width of their largest remainder.
    let deltas: Vec<i64> = values.windows(2).map(|w| w[1].wrapping_sub(w[0])).collect();
    let mut delta = 0;
    for block in deltas.chunks(4 * width as usize) {
        let min = *block.iter().min().unwrap();
        delta += width + 32;
        for mini in block.chunks(width as usize) {
            let widest = mini.iter().map(|d| d.wrapping_sub(min) as u64).max();
            delta += width * bit_width(widest.unwrap_or(0));
        }
    }
    (delta <= dictionary).then_some(Encoding::DELTA_BINARY_PACKED)
}

fn physical_sort_indices(batch: &RecordBatch, config: &TableConfig) -> Vec<usize> {
    let schema = batch.schema();
    let mut names = Vec::new();
    names.extend(
        config
            .partitioning
            .range_dimensions
            .iter()
            .map(|dimension| dimension.column.as_str()),
    );
    names.extend(
        config
            .partitioning
            .hash_dimensions
            .iter()
            .map(|dimension| dimension.column.as_str()),
    );
    names.push("__row_id");

    let mut seen = HashSet::new();
    names
        .into_iter()
        .filter(|name| seen.insert(*name))
        .filter_map(|name| schema.index_of(name).ok())
        .collect()
}

fn sort_batch(batch: &RecordBatch, sort_indices: &[usize]) -> Result<RecordBatch> {
    if batch.num_rows() <= 1 || sort_indices.is_empty() {
        return Ok(batch.clone());
    }
    let sort_columns: Vec<_> = sort_indices
        .iter()
        .map(|&index| SortColumn {
            values: batch.column(index).clone(),
            options: None,
        })
        .collect();
    let indices = lexsort_to_indices(&sort_columns, None)?;
    let columns = batch
        .columns()
        .iter()
        .map(|column| take(column.as_ref(), &indices, None).map_err(Into::into))
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

/// Write a RecordBatch to a Parquet file
pub fn write_parquet<P: AsRef<Path>>(
    path: P,
    batch: &RecordBatch,
    properties: Option<WriterProperties>,
) -> Result<()> {
    // Ensure parent directory exists
    if let Some(parent) = path.as_ref().parent() {
        std::fs::create_dir_all(parent)?;
    }

    let mut file = File::create(path.as_ref())?;
    let props = properties.unwrap_or_else(|| {
        WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_write_batch_size(8192)
            .build()
    });

    let mut writer = ArrowWriter::try_new(&mut file, batch.schema(), Some(props))?;
    writer.write(batch)?;
    writer.close()?;
    sync_parquet(&file, path.as_ref())
}

/// Write multiple batches to a single Parquet file
pub fn write_parquet_batches<P: AsRef<Path>>(
    path: P,
    schema: SchemaRef,
    batches: &[RecordBatch],
    properties: Option<WriterProperties>,
) -> Result<()> {
    if let Some(parent) = path.as_ref().parent() {
        std::fs::create_dir_all(parent)?;
    }

    let mut file = File::create(path.as_ref())?;
    let props = properties.unwrap_or_else(|| {
        WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build()
    });

    let mut writer = ArrowWriter::try_new(&mut file, schema, Some(props))?;

    for batch in batches {
        writer.write(batch)?;
    }

    writer.close()?;
    sync_parquet(&file, path.as_ref())
}

/// A catalog publication must never reference an unsynced file or directory entry.
fn sync_parquet(file: &File, path: &Path) -> Result<()> {
    file.sync_all()?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    super::sync_dir(parent)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::*;
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use std::sync::Arc;

    #[test]
    fn bloom_estimate_counts_non_null_keys_within_physical_groups() {
        let keys = StringArray::from(vec![Some("a"), None, None, Some("b"), Some("c")]);
        // The final partial group has more distinct keys than the first.
        assert_eq!(bloom_filter_ndv(&keys, 3), 2);
        assert_eq!(bloom_filter_ndv(&keys, 5), 3);
        assert_eq!(bloom_filter_ndv(&StringArray::from(vec!["a"; 9]), 4), 1);
        assert_eq!(bloom_filter_ndv(&StringArray::new_null(9), 4), 1);
        assert_eq!(bloom_filter_ndv(&StringArray::new_null(0), 4), 1);

        let numbers = Int64Array::from(vec![7; 5]);
        assert_eq!(bloom_filter_ndv(&numbers, 3), 3);
        assert_eq!(bloom_filter_ndv(&numbers, 8), 5);
    }

    #[test]
    fn bloom_filters_follow_sorted_groups_and_contain_every_sensor() {
        use parquet::file::properties::ReaderProperties;
        use parquet::file::serialized_reader::ReadOptionsBuilder;

        // Each group has 256 distinct sensors before sorting and 64 afterwards.
        let sensors = StringArray::from_iter_values((0..1024).map(|i| format!("{:03}", i % 256)));
        let batch = RecordBatch::try_from_iter([
            ("sensor", Arc::new(sensors) as ArrayRef),
            ("id", Arc::new(Int64Array::from_iter_values(0..1024))),
        ])
        .unwrap();
        let config = crate::TableBuilder::new("t", "unused")
            .add_column("sensor", "Utf8", false)
            .add_column("id", "Int64", false)
            .add_hash_dimension("sensor", 1)
            .add_hash_dimension("id", 1)
            .max_cell_rows(256)
            .build();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.parquet");
        write_table_parquet(&path, &batch, &config).unwrap();

        let props = ReaderProperties::builder()
            .set_read_bloom_filter(true)
            .build();
        let options = ReadOptionsBuilder::new()
            .with_reader_properties(props)
            .build();
        let reader =
            SerializedFileReader::new_with_options(File::open(path).unwrap(), options).unwrap();
        assert_eq!(reader.num_row_groups(), 4);
        for i in 0..4 {
            let group = reader.get_row_group(i).unwrap();
            let size = |j| group.metadata().column(j).bloom_filter_length().unwrap();
            assert!(size(0) < size(1));
            let filter = group.get_column_bloom_filter(0).unwrap();
            for key in i * 64..(i + 1) * 64 {
                assert!(filter.check(&format!("{key:03}").as_str()));
            }
        }
    }

    /// Pseudo-random but fixed, so a failure can be repeated.
    fn noise(n: i64) -> impl Iterator<Item = i64> {
        (0..n).scan(7i64, |state, _| {
            *state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            Some(*state >> 20)
        })
    }

    #[test]
    fn encodings_follow_the_values_and_keep_them_exactly() {
        const N: i64 = 20_000;
        let mut nullable: Vec<Option<i64>> = noise(N).map(Some).collect();
        nullable[3] = None;
        // Differences that overflow, without repeating a value.
        let extremes = noise(N).map(|v| match v & 3 {
            0 => i64::MIN + (v & i64::from(u32::MAX)),
            1 => i64::MAX - (v & i64::from(u32::MAX)),
            _ => v,
        });
        let columns: Vec<(&str, ArrayRef, bool)> = vec![
            // (name, values, a dictionary is expected)
            ("id", Arc::new(Int64Array::from_iter_values(0..N)), false),
            (
                "time",
                Arc::new(TimestampMicrosecondArray::from_iter_values(
                    noise(N).enumerate().map(|(i, v)| i as i64 * 1000 + (v & 31)),
                )),
                false,
            ),
            (
                "row",
                Arc::new(UInt64Array::from_iter_values(
                    (0..N as u64).map(|v| u64::MAX - 2 * N as u64 + v),
                )),
                false,
            ),
            (
                "small",
                Arc::new(Int32Array::from_iter_values((0..N).map(|v| v as i32 - 9))),
                false,
            ),
            (
                "reading",
                Arc::new(Int64Array::from_iter_values(
                    noise(N).map(|v| (v & 1023) * 1_000_003),
                )),
                true,
            ),
            (
                "code",
                Arc::new(UInt8Array::from_iter_values(noise(N).map(|v| (v & 3) as u8))),
                true,
            ),
            (
                "level",
                Arc::new(Float64Array::from_iter_values(
                    noise(N).map(|v| (v & 127) as f64 / 10.0),
                )),
                true,
            ),
            (
                "signal",
                Arc::new(Float64Array::from_iter_values(noise(N).map(|v| v as f64 / 7.0))),
                false,
            ),
            ("random", Arc::new(Int64Array::from(nullable)), false),
            ("extremes", Arc::new(Int64Array::from_iter_values(extremes)), false),
        ];
        let batch =
            RecordBatch::try_from_iter(columns.iter().map(|(n, a, _)| (*n, a.clone()))).unwrap();
        let mut table = crate::TableBuilder::new("t", "unused").chunk_rows(u64::MAX);
        table = table.add_column("id", "Int64", false);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.parquet");
        write_table_parquet(&path, &batch, &table.build()).unwrap();

        let reader = SerializedFileReader::new(File::open(&path).unwrap()).unwrap();
        for group in reader.metadata().row_groups() {
            for ((name, _, dictionary), column) in columns.iter().zip(group.columns()) {
                assert_eq!(
                    column.dictionary_page_offset().is_some(),
                    *dictionary,
                    "{name}: {:?}",
                    column.encodings()
                );
            }
        }
        let stored: Vec<_> = parquet::arrow::arrow_reader::ParquetRecordBatchReader::try_new(
            File::open(&path).unwrap(),
            N as usize,
        )
        .unwrap()
        .map(|batch| batch.unwrap())
        .collect();
        assert_eq!(stored, [batch]);
    }

    #[test]
    fn empty_and_constant_columns_are_written() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::TableBuilder::new("t", "unused")
            .add_column("id", "Int64", true)
            .build();
        for values in [vec![], vec![None; 9], vec![Some(4)], vec![Some(4); 3000]] {
            let column: ArrayRef = Arc::new(Int64Array::from(values));
            let batch =
                RecordBatch::try_from_iter_with_nullable([("id", column, true)]).unwrap();
            let path = dir.path().join("t.parquet");
            write_table_parquet(&path, &batch, &config).unwrap();
            let stored: Vec<_> = parquet::arrow::arrow_reader::ParquetRecordBatchReader::try_new(
                File::open(&path).unwrap(),
                4096,
            )
            .unwrap()
            .map(|batch| batch.unwrap())
            .collect();
            let rows: usize = stored.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(rows, batch.num_rows());
            assert!(stored.is_empty() || stored == [batch]);
        }
    }
}
