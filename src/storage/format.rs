//! `FORMAT`: a one-line text file with the version of the on-disk layout.
use super::sync_dir;
use crate::{ChunkDbError, Result};
use std::fs::File;
use std::io::{ErrorKind, Write};
use std::path::Path;

const FORMAT_FILE: &str = "FORMAT";
const PREFIX: &str = "chunk_db format ";

/// Raise it when an earlier version of the library would misread or damage
/// the files. This version reads all the earlier formats:
///
/// - none: before the file existed;
/// - 1: the catalog keys did not have the length of the table name;
/// - 2: they have it.
pub(crate) const FORMAT: u32 = 2;

/// The version written in a database directory, `None` if there is none.
/// Fails before anything else touches a directory that is too recent.
pub(crate) fn read_format(base: &Path) -> Result<Option<u32>> {
    let text = match std::fs::read_to_string(base.join(FORMAT_FILE)) {
        Ok(text) => text,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let found = text
        .trim_end()
        .strip_prefix(PREFIX)
        .and_then(|version| version.parse().ok())
        .ok_or_else(|| {
            ChunkDbError::Config(format!("unrecognized {FORMAT_FILE} file in {}", base.display()))
        })?;
    if found > FORMAT {
        return Err(ChunkDbError::Config(format!(
            "the database uses format {found}, but this version of the library supports up to \
             format {FORMAT}; open it with a more recent version"
        )));
    }
    Ok(Some(found))
}

/// Mark the directory with the current version, once its content is durable.
pub(crate) fn write_format(base: &Path) -> Result<()> {
    let path = base.join(FORMAT_FILE);
    let next = path.with_added_extension("tmp");
    let mut file = File::create(&next)?;
    writeln!(file, "{PREFIX}{FORMAT}")?;
    file.sync_all()?;
    std::fs::rename(&next, &path)?;
    sync_dir(base)
}
