//! Aggregates over the final rows, shared by simple predicates, composite
//! expressions and limited queries. Validity comes from Arrow's null bitmap.
use crate::{ChunkDbError, Result};
use arrow::array::*;
use arrow::datatypes::DataType;

#[derive(Default)]
pub(crate) struct NumericStats {
    count: u64,
    sum: i128,
    min: Option<i128>,
    max: Option<i128>,
    float_sum: f64,
    is_float: bool,
}

impl NumericStats {
    pub fn from_batches(batches: &[RecordBatch], column: &str) -> Result<Self> {
        let mut stats = Self::default();
        for batch in batches {
            let array = batch.column(batch.schema().index_of(column)?);
            stats.count += (array.len() - array.null_count()) as u64;
            macro_rules! integers {
                ($ty:ty) => {{
                    let values = array.as_any().downcast_ref::<$ty>().unwrap();
                    for value in values.iter().flatten() {
                        let value = i128::from(value);
                        stats.sum += value;
                        stats.min = Some(stats.min.map_or(value, |m| m.min(value)));
                        stats.max = Some(stats.max.map_or(value, |m| m.max(value)));
                    }
                }};
            }
            match array.data_type() {
                DataType::Int8 => integers!(Int8Array),
                DataType::Int16 => integers!(Int16Array),
                DataType::Int32 => integers!(Int32Array),
                DataType::Int64 => integers!(Int64Array),
                DataType::UInt8 => integers!(UInt8Array),
                DataType::UInt16 => integers!(UInt16Array),
                DataType::UInt32 => integers!(UInt32Array),
                DataType::UInt64 => integers!(UInt64Array),
                DataType::Float32 => {
                    stats.is_float = true;
                    stats.float_sum += array
                        .as_any()
                        .downcast_ref::<Float32Array>()
                        .unwrap()
                        .iter()
                        .flatten()
                        .map(f64::from)
                        .sum::<f64>();
                }
                DataType::Float64 => {
                    stats.is_float = true;
                    stats.float_sum += array
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .iter()
                        .flatten()
                        .sum::<f64>();
                }
                other => {
                    return Err(ChunkDbError::InvalidQuery(format!(
                        "numeric aggregate on {column} does not support {other:?}"
                    )))
                }
            }
        }
        Ok(stats)
    }

    fn require_integer(&self) -> Result<()> {
        if self.is_float {
            return Err(ChunkDbError::InvalidQuery(
                "integer aggregate requires an integer column".into(),
            ));
        }
        Ok(())
    }

    pub fn sum(&self) -> Result<i64> {
        self.require_integer()?;
        as_i64(self.sum)
    }

    pub fn avg(&self) -> f64 {
        if self.count == 0 {
            return 0.0;
        }
        (self.sum as f64 + self.float_sum) / self.count as f64
    }

    pub fn min(&self) -> Result<Option<i64>> {
        self.require_integer()?;
        self.min.map(as_i64).transpose()
    }

    pub fn max(&self) -> Result<Option<i64>> {
        self.require_integer()?;
        self.max.map(as_i64).transpose()
    }
}

fn as_i64(value: i128) -> Result<i64> {
    i64::try_from(value).map_err(|_| {
        ChunkDbError::InvalidQuery("integer aggregate result is outside the i64 range".into())
    })
}
