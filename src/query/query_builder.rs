use super::aggregate::NumericStats;
use crate::api::ChunkDb;
use crate::query::filter::CompositeFilter;
use crate::Result;
use arrow::record_batch::RecordBatch;

pub struct QueryBuilder<'a> {
    db: &'a ChunkDb,
    table: Option<String>,
    columns: Option<Vec<String>>,
    filters: Vec<CompositeFilter>,
    limit: Option<usize>,
}

impl<'a> QueryBuilder<'a> {
    pub fn new(db: &'a ChunkDb) -> Self {
        Self {
            db,
            table: None,
            columns: None,
            filters: Vec::new(),
            limit: None,
        }
    }

    pub fn select(mut self, columns: &[&str]) -> Self {
        self.columns = Some(columns.iter().map(|s| s.to_string()).collect());
        self
    }

    pub fn select_all(mut self) -> Self {
        self.columns = None;
        self
    }

    pub fn from(mut self, table: &str) -> Self {
        self.table = Some(table.to_string());
        self
    }

    /// Add a filter condition. Accepts:
    /// - `Filter` (single AND condition)
    /// - `Vec<Filter>` (multiple AND conditions, e.g. from `Filter::between()`)
    /// - `CompositeFilter` (OR groups via `Filter::or()`)
    pub fn filter(mut self, f: impl Into<CompositeFilter>) -> Self {
        self.filters.push(f.into());
        self
    }

    pub fn limit(mut self, n: usize) -> Self {
        self.limit = Some(n);
        self
    }

    /// Build the final combined filter from all accumulated filters
    fn build_final_filter(&self) -> Option<CompositeFilter> {
        if self.filters.is_empty() {
            None
        } else if self.filters.len() == 1 {
            Some(self.filters[0].clone())
        } else {
            Some(CompositeFilter::And(self.filters.clone()))
        }
    }

    pub async fn execute(self) -> Result<Vec<RecordBatch>> {
        let table = self.table.as_ref().ok_or_else(|| {
            crate::ChunkDbError::InvalidQuery("Table name not specified".to_string())
        })?;

        let executor = self.db.create_executor(table)?;
        let final_filter = self.build_final_filter();
        let projection_holder = self.columns;
        let projection = projection_holder.as_deref();

        let batches = if let Some(filter) = final_filter {
            if filter.has_or() {
                executor.execute_composite(filter, projection).await?
            } else {
                let simple_filters = filter.flatten();
                executor.execute(&simple_filters, None, projection).await?
            }
        } else {
            executor.execute(&[], None, projection).await?
        };

        // Apply LIMIT
        if let Some(limit) = self.limit {
            if limit == 0 {
                // Preserve the schema so type checks also apply to empty aggregates.
                return Ok(batches.first().map(|b| b.slice(0, 0)).into_iter().collect());
            }
            let mut total_rows = 0;
            let mut limited_batches = Vec::new();

            for batch in batches {
                if total_rows >= limit {
                    break;
                }
                let remaining = limit - total_rows;
                if batch.num_rows() <= remaining {
                    total_rows += batch.num_rows();
                    limited_batches.push(batch);
                } else {
                    limited_batches.push(batch.slice(0, remaining));
                    break;
                }
            }
            Ok(limited_batches)
        } else {
            Ok(batches)
        }
    }

    /// LIMIT applies to the rows consumed by every aggregate.
    pub async fn count(self) -> Result<i64> {
        let batches = self.select(&["__row_id"]).execute().await?;
        Ok(batches.iter().map(|b| b.num_rows() as i64).sum())
    }

    async fn stats(self, column: &str) -> Result<NumericStats> {
        let batches = self.select(&[column]).execute().await?;
        NumericStats::from_batches(&batches, column)
    }

    /// Exact sum of an integer column. See [`Self::sum_f64`] for the others.
    pub async fn sum(self, column: &str) -> Result<i64> {
        self.stats(column).await?.sum()
    }

    pub async fn avg(self, column: &str) -> Result<f64> {
        Ok(self.stats(column).await?.avg())
    }

    pub async fn min(self, column: &str) -> Result<Option<i64>> {
        self.stats(column).await?.min()
    }

    pub async fn max(self, column: &str) -> Result<Option<i64>> {
        self.stats(column).await?.max()
    }

    /// Sum of any numeric column, 0 without values. Rounding errors do not
    /// accumulate with the number of rows. As in `avg`, `min_f64` and
    /// `max_f64`, a NaN among the rows makes the result NaN: exclude it with
    /// `Filter::lte(column, f64::INFINITY)`.
    pub async fn sum_f64(self, column: &str) -> Result<f64> {
        Ok(self.stats(column).await?.sum_f64())
    }

    /// Minimum of any numeric column, `None` without values.
    pub async fn min_f64(self, column: &str) -> Result<Option<f64>> {
        Ok(self.stats(column).await?.min_f64())
    }

    /// Maximum of any numeric column, `None` without values.
    pub async fn max_f64(self, column: &str) -> Result<Option<f64>> {
        Ok(self.stats(column).await?.max_f64())
    }
}
