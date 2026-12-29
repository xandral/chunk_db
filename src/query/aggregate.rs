//! Aggregates over the final rows, shared by simple predicates, composite
//! expressions and limited queries. Validity comes from Arrow's null bitmap.
use crate::{ChunkDbError, Result};
use arrow::array::*;
use arrow::datatypes::*;

#[derive(Default)]
pub(crate) struct NumericStats {
    count: u64,
    sum: i128,
    min: Option<i128>,
    max: Option<i128>,
    /// Present for a floating-point column, even without rows.
    float: Option<FloatStats>,
}

/// Neumaier's compensated sum: `lost` collects what each addition rounds away.
/// Every NaN reaches all the results.
#[derive(Default)]
struct FloatStats {
    sum: f64,
    lost: f64,
    /// The sum is multiplied by `SCALE`. It starts when the numbers get close
    /// to the largest one, because their average is never larger than them.
    scaled: bool,
    min: Option<f64>,
    max: Option<f64>,
}

/// 2^-64, room for the sum of as many values as can be counted.
const SCALE: f64 = 1.0 / (1u128 << 64) as f64;

impl FloatStats {
    fn add(&mut self, value: f64) {
        if !self.scaled && self.sum.abs().max(value.abs()) > f64::MAX / 4.0 {
            self.scaled = true;
            self.sum *= SCALE;
            self.lost *= SCALE;
        }
        let term = if self.scaled { value * SCALE } else { value };
        let sum = self.sum + term;
        self.lost += if self.sum.abs() >= term.abs() {
            (self.sum - sum) + term
        } else {
            (term - sum) + self.sum
        };
        self.sum = sum;
        let wins = |better: bool| better || value.is_nan();
        self.min = Some(self.min.filter(|m| !wins(value < *m)).unwrap_or(value));
        self.max = Some(self.max.filter(|m| !wins(value > *m)).unwrap_or(value));
    }

    fn sum(&self) -> f64 {
        self.sum_over(1.0)
    }

    fn sum_over(&self, divisor: f64) -> f64 {
        // The correction has no meaning after an infinity.
        let sum = if self.sum.is_finite() { self.sum + self.lost } else { self.sum };
        sum / divisor / if self.scaled { SCALE } else { 1.0 }
    }

    fn avg(&self, count: u64) -> f64 {
        let avg = self.sum_over(count as f64);
        match (self.min, self.max) {
            // Rounding must not carry it out of the values, up to infinity.
            (Some(min), Some(max)) if min <= max && !avg.is_nan() => avg.clamp(min, max),
            _ => avg,
        }
    }
}

impl NumericStats {
    pub fn from_batches(batches: &[RecordBatch], column: &str) -> Result<Self> {
        let mut stats = Self::default();
        for batch in batches {
            let array = batch.column(batch.schema().index_of(column)?);
            stats.count += (array.len() - array.null_count()) as u64;
            match array.data_type() {
                DataType::Int8 => stats.add_integers::<Int8Type>(array),
                DataType::Int16 => stats.add_integers::<Int16Type>(array),
                DataType::Int32 => stats.add_integers::<Int32Type>(array),
                DataType::Int64 => stats.add_integers::<Int64Type>(array),
                DataType::UInt8 => stats.add_integers::<UInt8Type>(array),
                DataType::UInt16 => stats.add_integers::<UInt16Type>(array),
                DataType::UInt32 => stats.add_integers::<UInt32Type>(array),
                DataType::UInt64 => stats.add_integers::<UInt64Type>(array),
                DataType::Float32 => stats.add_floats::<Float32Type>(array),
                DataType::Float64 => stats.add_floats::<Float64Type>(array),
                other => {
                    return Err(ChunkDbError::InvalidQuery(format!(
                        "numeric aggregate on {column} does not support {other:?}"
                    )))
                }
            }
        }
        Ok(stats)
    }

    fn add_integers<T: ArrowPrimitiveType>(&mut self, array: &ArrayRef)
    where
        i128: From<T::Native>,
    {
        for value in array.as_primitive::<T>().iter().flatten() {
            let value = i128::from(value);
            self.sum += value;
            self.min = Some(self.min.map_or(value, |m| m.min(value)));
            self.max = Some(self.max.map_or(value, |m| m.max(value)));
        }
    }

    fn add_floats<T: ArrowPrimitiveType>(&mut self, array: &ArrayRef)
    where
        f64: From<T::Native>,
    {
        let stats = self.float.get_or_insert_with(FloatStats::default);
        for value in array.as_primitive::<T>().iter().flatten() {
            stats.add(f64::from(value));
        }
    }

    fn require_integer(&self) -> Result<()> {
        if self.float.is_some() {
            return Err(ChunkDbError::InvalidQuery(
                "integer aggregate on a floating-point column; use sum_f64, min_f64 or max_f64"
                    .into(),
            ));
        }
        Ok(())
    }

    pub fn sum(&self) -> Result<i64> {
        self.require_integer()?;
        as_i64(self.sum)
    }

    pub fn avg(&self) -> f64 {
        match &self.float {
            _ if self.count == 0 => 0.0,
            Some(float) => float.avg(self.count),
            None => self.sum as f64 / self.count as f64,
        }
    }

    pub fn min(&self) -> Result<Option<i64>> {
        self.require_integer()?;
        self.min.map(as_i64).transpose()
    }

    pub fn max(&self) -> Result<Option<i64>> {
        self.require_integer()?;
        self.max.map(as_i64).transpose()
    }

    pub fn sum_f64(&self) -> f64 {
        self.float.as_ref().map_or(self.sum as f64, FloatStats::sum)
    }

    pub fn min_f64(&self) -> Option<f64> {
        let integer = self.min.map(|v| v as f64);
        self.float.as_ref().map_or(integer, |float| float.min)
    }

    pub fn max_f64(&self) -> Option<f64> {
        let integer = self.max.map(|v| v as f64);
        self.float.as_ref().map_or(integer, |float| float.max)
    }
}

fn as_i64(value: i128) -> Result<i64> {
    i64::try_from(value).map_err(|_| {
        ChunkDbError::InvalidQuery("integer aggregate result is outside the i64 range".into())
    })
}
