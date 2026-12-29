//! `<table>/manifest.json`: the current files of a table, for programs that
//! read the Parquet files without this library.
//!
//! The directory alone does not tell. It also holds the versions replaced
//! since the last garbage collection and the leftovers of a crash, and
//! reading them together would return some rows twice.
use crate::config::TableConfig;
use crate::partitioning::ColumnGroupMapper;
use crate::storage::{format_chunk_filename, sync_dir, ChunkInfo};
use crate::{ChunkDbError, Result};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fs::File;
use std::io::{Error, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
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

impl Content {
    fn paths(&self) -> BTreeSet<&str> {
        self.files.iter().map(|file| file.path.as_str()).collect()
    }
}

/// The manifest in a directory, as bytes and content. There is no content if
/// it cannot be read: a truncated copy, which had no readers.
fn read(dir: &Path) -> Result<(Vec<u8>, Option<Content>)> {
    match std::fs::read(dir.join(MANIFEST_FILE)) {
        Ok(bytes) => {
            let content = serde_json::from_slice(&bytes).ok();
            Ok((bytes, content))
        }
        Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            Ok((vec![], None))
        }
        Err(error) => Err(error.into()),
    }
}

/// Whether a directory holds the files of a table with its name. One that
/// cannot be read, like `lost+found` at the top of a disk, is not ours.
pub(crate) fn holds_table(dir: &Path) -> bool {
    let Ok((_, Some(content))) = read(dir) else {
        return false;
    };
    !content.files.is_empty() && dir.file_name().is_some_and(|name| *name == *content.table)
}

/// A Parquet file ends with the length of its description and a mark. One
/// that was copied in part does not.
fn is_complete(path: &Path) -> std::io::Result<bool> {
    let mut file = match File::open(path) {
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        opened => opened?,
    };
    let length = file.metadata()?.len();
    if length < 12 {
        return Ok(false);
    }
    file.seek(SeekFrom::End(-8))?;
    let mut end = [0; 8];
    file.read_exact(&mut end)?;
    let [a, b, c, d, mark @ ..] = end;
    Ok(mark == *b"PAR1" && u64::from(u32::from_le_bytes([a, b, c, d])) <= length - 12)
}

/// Name the file in the errors about it.
fn about(path: &Path, error: Error) -> Error {
    Error::new(error.kind(), format!("{}: {error}", path.display()))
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

    fn content(&self, chunks: &[ChunkInfo]) -> Content {
        let mut sorted: Vec<_> = chunks.iter().collect();
        sorted.sort_unstable_by(|a, b| {
            (a.coord.col_group, &a.coord).cmp(&(b.coord.col_group, &b.coord))
        });
        Content {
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
        }
    }

    /// Refuse a table with missing files, where `chunks` are those that the
    /// catalog knows. Call it before `update`.
    pub fn check(&self, chunks: &[ChunkInfo]) -> Result<()> {
        let dir = self.dir();
        let current = self.content(chunks);
        // The manifest follows the catalog, so it can only be older. One that
        // is ahead was written with a more recent catalog than this one.
        if let (_, Some(listed)) = read(&dir)? {
            if listed.version > current.version
                || (listed.version == current.version && listed.paths() != current.paths())
            {
                return Err(ChunkDbError::Incomplete(format!(
                    "the catalog is older than the files of table {:?}",
                    self.table
                )));
            }
        }
        let checked: Vec<_> = current
            .files
            .par_iter()
            .map(|file| {
                let path = dir.join(&file.path);
                is_complete(&path).map_err(|error| about(&path, error))
            })
            .collect::<std::io::Result<_>>()?;
        let mut damaged = current.files.iter().zip(checked).filter(|(_, complete)| !complete);
        if let Some((first, _)) = damaged.next() {
            let others = match damaged.count() {
                0 => " is".to_string(),
                1 => " and 1 more file are".to_string(),
                count => format!(" and {count} more files are"),
            };
            return Err(ChunkDbError::Incomplete(format!(
                "{}{others} missing or cut",
                dir.join(&first.path).display()
            )));
        }
        Ok(())
    }

    /// Replace the manifest if the files changed. The new content is synced
    /// before the rename: after a power failure, readers find a complete list,
    /// possibly the previous one.
    pub fn update(&self, chunks: &Arc<[ChunkInfo]>) -> Result<()> {
        let mut written = self.written.lock().unwrap();
        if written.as_ref().is_some_and(|last| Arc::ptr_eq(last, chunks)) {
            return Ok(());
        }
        let content = self.content(chunks);
        let bytes = serde_json::to_vec_pretty(&content)
            .map_err(|error| ChunkDbError::Serialization(error.to_string()))?;
        let (previous, listed) = read(&self.dir())?;
        if previous != bytes {
            let path = self.dir().join(MANIFEST_FILE);
            let next = path.with_added_extension("tmp");
            let mut file = File::create(&next)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            if let Some(listed) = listed {
                self.restart_age(&listed, &content)?;
            }
            #[cfg(test)]
            crate::write::crash_tests::stop_at("manifest");
            std::fs::rename(&next, &path)?;
            #[cfg(test)]
            crate::write::crash_tests::stop_at("listed");
        }
        *written = Some(chunks.clone());
        Ok(())
    }

    /// GC measures the age of a file from its modification time. Restart it
    /// for the files that are about to leave the manifest, because programs
    /// that read the previous one may still open them. If this fails, or stops
    /// halfway, the previous list stays and GC keeps all its files.
    fn restart_age(&self, listed: &Content, next: &Content) -> Result<()> {
        let now = SystemTime::now();
        for file in listed.paths().difference(&next.paths()) {
            let path = self.dir().join(file);
            // On Unix the owner can date a file without the right to write it.
            let dated = File::options()
                .read(true)
                .write(cfg!(not(unix)))
                .open(&path)
                .and_then(|file| file.set_modified(now));
            match dated {
                Err(error) if error.kind() != ErrorKind::NotFound => {
                    return Err(about(&path, error).into());
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Make the last rename durable. Required before deleting any file that
    /// an older manifest may list.
    pub fn sync(&self) -> Result<()> {
        sync_dir(&self.dir())
    }
}
