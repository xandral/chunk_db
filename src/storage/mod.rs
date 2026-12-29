pub mod chunk_coord;
pub mod chunk_naming;
pub mod parquet_writer;
pub mod chunk_cache;
mod format;
pub mod manifest;

pub use chunk_coord::{CellCoordinate, ChunkCoordinate, ChunkInfo};
pub use chunk_naming::{format_chunk_filename, parse_chunk_filename, chunk_path};
pub use parquet_writer::{write_parquet, write_parquet_batches, write_table_parquet};
pub use chunk_cache::ChunkCache;
pub(crate) use format::{read_format, write_format, FORMAT};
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

/// Create a directory and its missing ancestors. Their names are durable when
/// this returns, so that what is synced inside them can be found again.
pub(crate) fn create_dirs(path: &std::path::Path) -> crate::Result<()> {
    if path.is_dir() {
        return Ok(());
    }
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."));
    create_dirs(parent)?;
    match std::fs::create_dir(path) {
        Err(_) if path.is_dir() => {}
        created => created?,
    }
    sync_dir(parent)
}
