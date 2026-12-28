//! An embedded archive of sensor measurements in open Parquet files.
//!
//! [`ChunkDb`] is the entry point. A table is a grid of files, by time window
//! and group of values, so selective queries open only the files that can
//! contain the answer. Writes and corrections are durable and visible when the
//! call returns, and queries never wait for them.
//!
//! Queries are futures that need no runtime.
//!
//! ```
//! use chunk_db::{ChunkDb, Filter, RecordBatch, TableBuilder};
//! use arrow::array::{ArrayRef, Float64Array, Int64Array};
//! use std::sync::Arc;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! # let dir = tempfile::tempdir()?;
//! # let path = dir.path().to_str().unwrap();
//! let mut db = ChunkDb::open(path)?;
//! db.create_table(
//!     TableBuilder::new("measurements", path)
//!         .add_column("time", "Int64", false)
//!         .add_column("value", "Float64", true)
//!         .add_range_dimension("time", 3_600_000)
//!         .build(),
//! )?;
//! let batch = RecordBatch::try_from_iter([
//!     ("time", Arc::new(Int64Array::from(vec![0, 1000])) as ArrayRef),
//!     ("value", Arc::new(Float64Array::from(vec![20.5, 21.0])) as ArrayRef),
//! ])?;
//! db.insert_buffered("measurements", &batch)?;
//! let later = db.select_all("measurements").filter(Filter::gte("time", 1000));
//! assert_eq!(futures::executor::block_on(later.max_f64("value"))?, Some(21.0));
//! # Ok(())
//! # }
//! ```
//!
//! Other programs find the current files in `<table>/manifest.json`.

mod error;
pub use error::{ChunkDbError, Result};

pub mod config;
pub use config::TableConfig;

pub mod storage;
pub use storage::{CellCoordinate, ChunkCoordinate, ChunkInfo};

pub mod catalog;
pub use catalog::{VersionCatalog, HashRegistry};

pub mod partitioning;

pub mod write;
pub use write::{BatchInserter, RebalanceResult};

pub mod query;
pub use query::{Filter, FilterOp, FilterValue, CompositeFilter, QueryBuilder, DirectExecutor};

pub mod concurrency;

pub mod api;
pub use api::{AdaptiveGridStats, ChunkDb, GcResult, TableBuilder};

// Re-export commonly used Arrow types
pub use arrow::array::RecordBatch;
