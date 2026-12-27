pub mod chunk_coord;
pub mod chunk_naming;
pub mod parquet_writer;
pub mod chunk_cache;
pub mod manifest;

pub use chunk_coord::{CellCoordinate, ChunkCoordinate, ChunkInfo};
pub use chunk_naming::{format_chunk_filename, parse_chunk_filename, chunk_path};
pub use parquet_writer::{write_parquet, write_parquet_batches, write_table_parquet};
pub use chunk_cache::ChunkCache;
pub(crate) use manifest::Manifest;

/// Make the names inside a directory durable: files created, renamed or
/// removed. Other systems than Unix do not support it.
pub(crate) fn sync_dir(path: &std::path::Path) -> crate::Result<()> {
    #[cfg(unix)]
    std::fs::File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}
