//! `<table>/manifest.json`: the current files of a table, for programs that
//! read the Parquet files without this library.
//!
//! The directory alone does not tell. It also holds the versions replaced
//! since the last garbage collection and the leftovers of a crash, and
//! reading them together would return some rows twice.
use crate::config::TableConfig;
use crate::partitioning::ColumnGroupMapper;
use crate::storage::{chunk_path, format_chunk_filename, sync_dir, ChunkInfo};
use crate::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs::File;
use std::io::{ErrorKind, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

pub const MANIFEST_FILE: &str = "manifest.json";
const MANIFEST_FORMAT: u32 = 1;

#[derive(Serialize, Deserialize)]
struct Content {
    format: u32,
    table: String,
    /// Grows with every publication: the transaction of the newest file.
    version: u64,
    /// The columns of each vertical group, besides `__row_id`.
    column_groups: Vec<Vec<String>>,
    files: Vec<Entry>,
}

#[derive(Serialize, Deserialize)]
struct Entry {
    /// Relative to the directory of the manifest.
    path: String,
    column_group: u16,
}

/// Keeps the manifest of one table equal to its last published files. Callers
/// hold the write lock of the table.
pub(crate) struct Manifest {
    base: PathBuf,
    table: String,
    column_groups: Vec<Vec<String>>,
    /// The list on disk. Holding it pins its files, so GC cannot remove what
    /// another program may be about to open, not even after a failed update.
    written: Mutex<Option<Arc<[ChunkInfo]>>>,
}

impl Manifest {
    pub fn new(config: &TableConfig, columns: &ColumnGroupMapper) -> Self {
        Self {
            base: PathBuf::from(&config.storage.base_path),
            table: config.name.clone(),
            column_groups: (0..columns.num_groups())
                .map(|group| columns.get_columns_in_group(group).to_vec())
                .collect(),
            written: Mutex::new(None),
        }
    }

    fn dir(&self) -> PathBuf {
        self.base.join(&self.table)
    }

    /// Replace the manifest if the files changed. The new content is synced
    /// before the rename: after a power failure, readers find a complete list,
    /// possibly the previous one.
    pub fn update(&self, chunks: &Arc<[ChunkInfo]>) -> Result<()> {
        let mut written = self.written.lock().unwrap();
        if written.as_ref().is_some_and(|last| Arc::ptr_eq(last, chunks)) {
            return Ok(());
        }
        let mut sorted: Vec<_> = chunks.iter().collect();
        sorted.sort_unstable_by(|a, b| {
            (a.coord.col_group, &a.coord).cmp(&(b.coord.col_group, &b.coord))
        });
        let content = Content {
            format: MANIFEST_FORMAT,
            table: self.table.clone(),
            version: chunks.iter().map(|chunk| chunk.version).max().unwrap_or(0),
            column_groups: self.column_groups.clone(),
            files: sorted
                .into_iter()
                .map(|chunk| Entry {
                    path: format!("chunks/{}", format_chunk_filename(&chunk.coord, chunk.version)),
                    column_group: chunk.coord.col_group,
                })
                .collect(),
        };
        let bytes = serde_json::to_vec_pretty(&content)
            .map_err(|error| crate::ChunkDbError::Serialization(error.to_string()))?;

        let path = self.dir().join(MANIFEST_FILE);
        let previous = match std::fs::read(&path) {
            Ok(previous) => previous,
            Err(error) if error.kind() == ErrorKind::NotFound => vec![],
            Err(error) => return Err(error.into()),
        };
        if previous != bytes {
            let next = path.with_added_extension("tmp");
            let mut file = File::create(&next)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            #[cfg(test)]
            crate::write::crash_tests::stop_at("manifest");
            std::fs::rename(&next, &path)?;
            self.retire(&previous, chunks);
        }
        *written = Some(chunks.clone());
        Ok(())
    }

    /// GC measures the age of a file from its modification time. Restart it
    /// for the files that have just left the manifest, because programs that
    /// read the previous one may still open them.
    fn retire(&self, previous: &[u8], chunks: &[ChunkInfo]) {
        // An unreadable list, such as a truncated copy, had no readers.
        let Ok(previous) = serde_json::from_slice::<Content>(previous) else {
            return;
        };
        let current: HashSet<PathBuf> = chunks
            .iter()
            .map(|chunk| chunk_path(&self.base, &self.table, &chunk.coord, chunk.version))
            .collect();
        for entry in previous.files {
            let path = self.dir().join(entry.path);
            if current.contains(&path) {
                continue;
            }
            let touched = File::options()
                .write(true)
                .open(&path)
                .and_then(|file| file.set_modified(SystemTime::now()));
            match touched {
                Err(error) if error.kind() != ErrorKind::NotFound => {
                    tracing::warn!(%error, path = %path.display(), "age of a replaced file not reset");
                }
                _ => {}
            }
        }
    }

    /// Make the last rename durable. Required before deleting any file that
    /// an older manifest may list.
    pub fn sync(&self) -> Result<()> {
        sync_dir(&self.dir())
    }
}
