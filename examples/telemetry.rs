//! Repack one sensor recording into standard Parquet row groups. See benchmarks/README.md.
#[path = "telemetry/demo.rs"]
mod demo;

use arrow::array::{Array, Int64Array, RecordBatch, StringArray, UInt32Array};
use arrow::compute::{concat_batches, lexsort_to_indices, take, SortColumn};
use clap::{Parser, ValueEnum};
use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter};
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use std::fs::File;
use std::path::{Path, PathBuf};
use tempfile::NamedTempFile;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const MAX_ROWS: usize = 2_000_000;
const DEFAULT_TARGET: usize = 65_536;

#[derive(Clone, Copy, ValueEnum)]
enum Layout {
    /// Control: sort by the same keys, cut at a fixed row count.
    Sorted,
    /// Pool quiet sensors by time and give busy sensors their own time windows.
    Adaptive,
}

#[derive(Parser)]
enum Command {
    /// Write a synthetic recording from 100 motors, in time order.
    Generate {
        output: PathBuf,
        /// Number of ten-minute cycles (1 to 13).
        #[arg(long, default_value_t = 12, value_parser = clap::value_parser!(i64).range(1..=13))]
        cycles: i64,
        #[arg(long, default_value_t = DEFAULT_TARGET)]
        target_rows: usize,
    },
    /// Sort a single recording in memory and write a new Parquet file.
    Optimize {
        input: PathBuf,
        output: PathBuf,
        #[arg(long, value_enum, default_value = "adaptive")]
        layout: Layout,
        #[arg(long, default_value_t = DEFAULT_TARGET)]
        target_rows: usize,
        #[arg(long, default_value = "sensor")]
        sensor_column: String,
        #[arg(long, default_value = "timestamp")]
        time_column: String,
    },
}

fn fixed_ends(n: usize, target: usize) -> Vec<usize> {
    (target..n)
        .step_by(target)
        .chain(std::iter::once(n))
        .collect()
}

fn plan(
    input: &Path,
    sensor: &str,
    time: &str,
    layout: Layout,
    target: usize,
) -> Result<(RecordBatch, Vec<usize>)> {
    let source = ParquetRecordBatchReaderBuilder::try_new(File::open(input)?)?;
    let count = source.metadata().file_metadata().num_rows();
    if !(1..=MAX_ROWS as i64).contains(&count) {
        return Err(
            format!("expected 1..={MAX_ROWS} rows for in-memory sort, found {count}").into(),
        );
    }
    let schema = source.schema().clone();
    let keys = [schema.index_of(sensor)?, schema.index_of(time)?];
    let batches = source
        .with_batch_size(65536)
        .build()?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let batch = concat_batches(&schema, &batches)?;
    drop(batches);
    let ids = batch
        .column(keys[0])
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or("sensor key must be a UTF-8 string")?;
    let times = batch
        .column(keys[1])
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("time key must be an INT64 (epoch milliseconds)")?;
    if ids.null_count() != 0
        || times.null_count() != 0
        || ids.iter().flatten().any(|id| id.trim().is_empty())
    {
        return Err("null or empty key in recording".into());
    }
    let columns = keys.map(|i| SortColumn {
        values: batch.column(i).clone(),
        options: None,
    });
    let mut order = lexsort_to_indices(&columns, None)?.values().to_vec();
    let ends = match layout {
        Layout::Sorted => fixed_ends(order.len(), target),
        Layout::Adaptive => adaptive_ends(ids, times, &mut order, target),
    };
    let order = UInt32Array::from(order);
    let sorted = batch
        .columns()
        .iter()
        .map(|column| take(column, &order, None))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok((RecordBatch::try_new(schema, sorted)?, ends))
}

/// The input permutation is sorted by (sensor, time). A busy sensor gets its
/// own band. Consecutive quiet sensors share a band, ordered by time together.
/// Within each band, quantile cuts shorten windows where the sampling rate rises.
fn adaptive_ends(
    ids: &StringArray,
    times: &Int64Array,
    order: &mut [u32],
    target: usize,
) -> Vec<usize> {
    let mut busy = Vec::new();
    let sensor = |i: u32| ids.value(i as usize);
    let mut begin = 0;
    for run in order.chunk_by(|&a, &b| sensor(a) == sensor(b)) {
        let end = begin + run.len();
        if run.len() >= target {
            busy.push((begin, end));
        }
        begin = end;
    }
    let mut ends = Vec::new();
    let mut start = 0;
    let mut cut_band = |end: usize, shared: bool| {
        let n = end - start;
        if n == 0 {
            return;
        }
        if shared {
            order[start..end].sort_by_key(|&i| times.value(i as usize));
        }
        let groups = n.div_ceil(target);
        for i in 1..=groups {
            ends.push(start + ((i as u64 * n as u64) / groups as u64) as usize);
        }
        start = end;
    };
    for (begin, end) in busy {
        cut_band(begin, true);
        cut_band(end, false);
    }
    cut_band(ids.len(), true);
    ends
}

fn check_target(target: usize) -> Result<()> {
    if !(1..=MAX_ROWS).contains(&target) {
        return Err(format!("target-rows must be in 1..={MAX_ROWS}").into());
    }
    Ok(())
}

fn write_groups(output: &Path, batch: RecordBatch, ends: Vec<usize>, target: usize) -> Result<()> {
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_max_row_group_size(target)
        .build();
    let parent = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    std::fs::create_dir_all(parent)?;
    let mut temp = NamedTempFile::new_in(parent)?;
    let mut writer = ArrowWriter::try_new(temp.as_file_mut(), batch.schema(), Some(props))?;
    let mut start = 0;
    for &end in &ends {
        writer.write(&batch.slice(start, end - start))?;
        writer.flush()?;
        start = end;
    }
    writer.close()?;
    temp.as_file().sync_all()?;
    let file = temp.persist_noclobber(output)?;
    #[cfg(unix)]
    File::open(parent)?.sync_all()?;
    println!(
        "{}",
        serde_json::json!({
            "rows": batch.num_rows(), "row_groups": ends.len(), "bytes": file.metadata()?.len()
        })
    );
    Ok(())
}

fn main() -> Result<()> {
    match Command::parse() {
        Command::Generate {
            output,
            cycles,
            target_rows,
        } => {
            check_target(target_rows)?;
            let batch = demo::recording(cycles)?;
            let ends = fixed_ends(batch.num_rows(), target_rows);
            write_groups(&output, batch, ends, target_rows)
        }
        Command::Optimize {
            input,
            output,
            layout,
            target_rows,
            sensor_column,
            time_column,
        } => {
            check_target(target_rows)?;
            let (batch, ends) = plan(&input, &sensor_column, &time_column, layout, target_rows)?;
            write_groups(&output, batch, ends, target_rows)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parquet_planner_preserves_payload_and_rejects_bad_keys() {
        use arrow::array::ArrayRef;
        use std::sync::Arc;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("input.parquet");
        let batch = RecordBatch::try_from_iter([
            (
                "machine",
                Arc::new(StringArray::from(vec!["z", "a", "z", "z"])) as ArrayRef,
            ),
            ("ms", Arc::new(Int64Array::from(vec![3, -1, 0, 7]))),
            (
                "value",
                Arc::new(Int64Array::from(vec![Some(3), None, Some(0), Some(7)])),
            ),
        ])
        .unwrap();
        write_groups(&input, batch, vec![2, 4], 2).unwrap();
        let (sorted, ends) = plan(&input, "machine", "ms", Layout::Adaptive, 2).unwrap();
        assert_eq!(ends, [1, 2, 4]);
        let payload = sorted
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(
            payload,
            &Int64Array::from(vec![None, Some(0), Some(3), Some(7)])
        );
        assert!(plan(&input, "machine", "value", Layout::Adaptive, 2).is_err());
        assert!(plan(&input, "ms", "machine", Layout::Adaptive, 2).is_err());
        assert!(check_target(0).is_err());
    }

    #[test]
    fn writer_never_replaces_an_existing_recording() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("existing.parquet");
        std::fs::write(&path, b"existing").unwrap();
        let batch = demo::recording(1).unwrap().slice(0, 3);
        assert!(write_groups(&path, batch, vec![3], 3).is_err());
        assert_eq!(std::fs::read(path).unwrap(), b"existing");
    }

    #[test]
    fn quiet_neighbors_share_time_windows_but_busy_devices_are_isolated() {
        let ids = StringArray::from(vec!["a", "b", "b", "c", "c", "d", "d", "d", "d", "d", "e"]);
        let times = Int64Array::from(vec![2, 1, 4, 0, 3, 0, 1, 2, 3, 4, 0]);
        let mut order = (0..11).collect::<Vec<_>>();
        let ends = adaptive_ends(&ids, &times, &mut order, 4);
        assert_eq!(ends, vec![2, 5, 7, 10, 11]);
        assert_eq!(order, vec![3, 1, 0, 4, 2, 5, 6, 7, 8, 9, 10]);
    }

    #[test]
    fn dense_segments_are_balanced_and_bounded() {
        for target in 1..=17 {
            for n in 1..=100 {
                let ids = StringArray::from(vec!["motor"; n]);
                let times = Int64Array::from(vec![1; n]);
                let mut order = (0..n as u32).collect::<Vec<_>>();
                let ends = adaptive_ends(&ids, &times, &mut order, target);
                assert_eq!(ends.len(), n.div_ceil(target));
                assert_eq!(ends.last(), Some(&n));
                let mut start = 0;
                for end in ends {
                    assert!((1..=target).contains(&(end - start)));
                    start = end;
                }
            }
        }
    }
}
