//! Write-ahead log for row patches. One checksummed frame is the commit unit
//! for every cell touched by a call. A short final frame may be discarded.
//! A complete frame with a bad checksum or invalid payload fails recovery
//! before checkpointing, preserving the original file for diagnosis.
//!
//! V2 frame (little endian) = magic, xxh3(payload), length, !length, payload.
//! The redundant length protects against treating a damaged length as EOF.
//! Legacy frames (length, checksum, payload) are still readable.
//! A batch payload contains a sequence of length-prefixed legacy patches.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use arrow::record_batch::RecordBatch;
use xxhash_rust::xxh3::xxh3_64;

use super::patch_log::{PatchEntry, PatchOp};
use crate::{ChunkDbError, Result};

const MAGIC: [u8; 4] = *b"CPW2";
const FRAME_HEADER: usize = 20;
const KIND_DELETE: u8 = 0;
const KIND_UPDATE: u8 = 1;
const KIND_INSERT: u8 = 2;
const KIND_CLEAR: u8 = 3;
const KIND_CLEAR_UP_TO: u8 = 4;
const KIND_BATCH: u8 = 5;

/// Below this size dead records are cheaper to keep than to remove.
const MIN_REWRITE: u64 = 4 << 20;

pub(crate) enum WalRecord {
    Patch { key: Vec<u8>, entry: PatchEntry },
    Clear { key: Vec<u8> },
    ClearUpTo { key: Vec<u8>, max_tx: u64 },
}

pub(crate) struct PatchWal {
    file: File,
    path: PathBuf,
    failed: bool,
    /// Current length, and the length right after the last rewrite.
    len: u64,
    rewritten: u64,
    // Checkpointing replaces the data file. Keep the lock on a stable sibling
    // until the last owner of this WAL (including cloned PatchLogs) goes away.
    lock: File,
}

/// A process that is being created has a copy of the open files of its parent
/// until its program starts. The lock would last as long as that copy if it
/// were only closed.
impl Drop for PatchWal {
    fn drop(&mut self) {
        let _ = self.lock.unlock();
    }
}

impl PatchWal {
    pub fn open(path: &Path, create: bool) -> Result<(Self, Vec<WalRecord>)> {
        let parent = path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
        if create {
            crate::storage::create_dirs(parent)?;
        } else if !path.try_exists()? {
            return Err(ChunkDbError::Serialization(format!(
                "missing WAL for an existing database at {}. Restore the complete database backup",
                path.display()
            )));
        }
        // Resolve relative paths once, before taking the lock or replaying.
        let name = path.file_name().ok_or_else(|| ChunkDbError::Config("invalid WAL path".into()))?;
        let path = parent.canonicalize()?.join(name);
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path.with_added_extension("lock"))?;
        lock.try_lock().map_err(|error| match error {
            std::fs::TryLockError::WouldBlock => std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                format!("WAL already in use at {}", path.display()),
            ),
            std::fs::TryLockError::Error(error) => error,
        })?;
        let file = OpenOptions::new().create(create).append(true).open(&path)?;
        let bytes = std::fs::read(&path)?;
        let records = replay(&bytes)?;
        Ok((
            Self {
                file,
                path,
                failed: false,
                len: bytes.len() as u64,
                rewritten: 0,
                lock,
            },
            records,
        ))
    }

    pub fn append_batch(&mut self, tx_id: u64, ops: &[(Vec<u8>, PatchOp)]) -> Result<()> {
        let payload = encode_batch(tx_id, ops.iter().map(|(key, op)| (key.as_slice(), op)))?;
        self.append(&payload)
    }

    pub fn append_clear(&mut self, key: &[u8]) -> Result<()> {
        self.append(&encode(KIND_CLEAR, key, 0, &[])?)
    }

    pub fn append_clear_up_to(&mut self, key: &[u8], max_tx: u64) -> Result<()> {
        self.append(&encode(KIND_CLEAR_UP_TO, key, max_tx, &[])?)
    }

    fn check_writable(&self) -> Result<()> {
        if self.failed {
            return Err(ChunkDbError::Serialization(
                "WAL write failed and could not be rolled back, reopen the database".into(),
            ));
        }
        Ok(())
    }

    fn append(&mut self, payload: &[u8]) -> Result<()> {
        self.check_writable()?;
        let offset = self.file.metadata()?.len();
        let write = write_frame(&mut self.file, payload)
            .and_then(|_| self.file.sync_all().map_err(Into::into));
        if write.is_err() {
            // Never append a newer transaction behind a torn record.
            self.failed = self
                .file
                .set_len(offset)
                .and_then(|_| self.file.sync_all())
                .is_err();
        } else {
            self.len = offset + FRAME_HEADER as u64 + payload.len() as u64;
        }
        write
    }

    /// True once the file has doubled since its last rewrite. Rewriting only
    /// then copies, over time, at most as many bytes as were appended.
    pub fn has_doubled(&self) -> bool {
        self.len >= (2 * self.rewritten).max(MIN_REWRITE)
    }

    /// The replacement is synced once, then atomically installed. Keep the
    /// new descriptor even if syncing the directory fails after the rename.
    pub fn rewrite<'a>(
        &mut self,
        live: impl Iterator<Item = (&'a [u8], &'a PatchEntry)>,
    ) -> Result<()> {
        self.check_writable()?;
        let tmp_path = self.path.with_added_extension("tmp");
        let mut tmp = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp_path)?;
        let mut entries: Vec<_> = live.collect();
        entries.sort_by_key(|(_, entry)| entry.tx_id);
        for group in entries.chunk_by(|a, b| a.1.tx_id == b.1.tx_id) {
            let payload = encode_batch(group[0].1.tx_id, group.iter().map(|(k, e)| (*k, &e.op)))?;
            write_frame(&mut tmp, &payload)?;
        }
        tmp.sync_all()?;
        let active = OpenOptions::new().append(true).open(&tmp_path)?;
        let len = active.metadata()?.len();
        std::fs::rename(&tmp_path, &self.path)?;
        self.file = active;
        (self.len, self.rewritten) = (len, len);
        let parent = self
            .path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        crate::storage::sync_dir(parent)
    }
}

fn length(n: usize) -> Result<u32> {
    u32::try_from(n).map_err(|_| ChunkDbError::Serialization("WAL record exceeds 4 GiB".into()))
}

fn write_frame(file: &mut File, payload: &[u8]) -> Result<()> {
    let len = length(payload.len())?;
    let mut header = [0; FRAME_HEADER];
    header[..4].copy_from_slice(&MAGIC);
    header[4..12].copy_from_slice(&xxh3_64(payload).to_le_bytes());
    header[12..16].copy_from_slice(&len.to_le_bytes());
    header[16..].copy_from_slice(&(!len).to_le_bytes());
    file.write_all(&header)?;
    #[cfg(test)]
    super::crash_tests::stop_at("wal_header");
    file.write_all(payload)?;
    Ok(())
}

fn encode(kind: u8, key: &[u8], tx_id: u64, body: &[u8]) -> Result<Vec<u8>> {
    let mut payload = Vec::with_capacity(13 + key.len() + body.len());
    payload.push(kind);
    payload.extend_from_slice(&length(key.len())?.to_le_bytes());
    payload.extend_from_slice(key);
    payload.extend_from_slice(&tx_id.to_le_bytes());
    payload.extend_from_slice(body);
    Ok(payload)
}

fn encode_batch<'a>(
    tx_id: u64,
    ops: impl Iterator<Item = (&'a [u8], &'a PatchOp)>,
) -> Result<Vec<u8>> {
    let mut payload = vec![KIND_BATCH];
    for (key, op) in ops {
        let (kind, body) = match op {
            PatchOp::Delete(ids) => (
                KIND_DELETE,
                bincode::serialize(ids).map_err(|e| ChunkDbError::Serialization(e.to_string()))?,
            ),
            PatchOp::Update(batch) => (KIND_UPDATE, batch_to_bytes(batch)?),
            PatchOp::Insert(batch) => (KIND_INSERT, batch_to_bytes(batch)?),
        };
        let patch = encode(kind, key, tx_id, &body)?;
        payload.extend_from_slice(&length(patch.len())?.to_le_bytes());
        payload.extend_from_slice(&patch);
    }
    Ok(payload)
}

fn replay(bytes: &[u8]) -> Result<Vec<WalRecord>> {
    let mut records = vec![];
    let mut pos = 0;
    while let Some(header) = bytes[pos..].get(..12) {
        let invalid = || ChunkDbError::Serialization(format!("corrupt WAL frame at byte {pos}"));
        let checksum = u64::from_le_bytes(header[4..12].try_into().unwrap());
        let (start, len) = if header[..4] == MAGIC {
            let Some(lengths) = bytes[pos..].get(12..20) else {
                break;
            };
            let len = u32::from_le_bytes(lengths[..4].try_into().unwrap());
            if !len != u32::from_le_bytes(lengths[4..].try_into().unwrap()) {
                return Err(invalid());
            }
            (pos + 20, len as usize)
        } else {
            // A damaged V2 magic must not be interpreted as a huge legacy length.
            if bytes
                .get(pos + 12)
                .is_some_and(|&kind| kind > KIND_CLEAR_UP_TO)
                || bytes[pos..]
                    .get(12..20)
                    .is_some_and(|v| v[..4].iter().zip(&v[4..]).all(|(a, b)| *a == !*b))
            {
                return Err(invalid());
            }
            (
                pos + 12,
                u32::from_le_bytes(header[..4].try_into().unwrap()) as usize,
            )
        };
        let Some(payload) = bytes[start..].get(..len) else {
            break;
        };
        if xxh3_64(payload) != checksum {
            return Err(invalid());
        }
        if let Some(mut body) = payload.strip_prefix(&[KIND_BATCH]) {
            if body.is_empty() {
                return Err(invalid());
            }
            let mut tx_id = None;
            while !body.is_empty() {
                let len = u32::from_le_bytes(body.get(..4).ok_or_else(invalid)?.try_into().unwrap())
                    as usize;
                let patch =
                    parse_payload(body.get(4..4 + len).ok_or_else(invalid)?).ok_or_else(invalid)?;
                let WalRecord::Patch { entry, .. } = &patch else {
                    return Err(invalid());
                };
                if tx_id
                    .replace(entry.tx_id)
                    .is_some_and(|tx| tx != entry.tx_id)
                {
                    return Err(invalid());
                }
                records.push(patch);
                body = &body[4 + len..];
            }
        } else {
            records.push(parse_payload(payload).ok_or_else(invalid)?);
        }
        pos = start + len;
    }
    Ok(records)
}

fn parse_payload(payload: &[u8]) -> Option<WalRecord> {
    let kind = *payload.first()?;
    let key_len = u32::from_le_bytes(payload.get(1..5)?.try_into().ok()?) as usize;
    let key = payload.get(5..5 + key_len)?.to_vec();
    let tx_pos = 5 + key_len;
    let tx_id = u64::from_le_bytes(payload.get(tx_pos..tx_pos + 8)?.try_into().ok()?);
    let body = payload.get(tx_pos + 8..)?;

    let record = match kind {
        KIND_DELETE => WalRecord::Patch {
            key,
            entry: PatchEntry {
                tx_id,
                op: PatchOp::Delete(bincode::deserialize(body).ok()?),
            },
        },
        KIND_UPDATE => WalRecord::Patch {
            key,
            entry: PatchEntry {
                tx_id,
                op: PatchOp::Update(batch_from_bytes(body).ok()?),
            },
        },
        KIND_INSERT => WalRecord::Patch {
            key,
            entry: PatchEntry {
                tx_id,
                op: PatchOp::Insert(batch_from_bytes(body).ok()?),
            },
        },
        KIND_CLEAR if body.is_empty() => WalRecord::Clear { key },
        KIND_CLEAR_UP_TO if body.is_empty() => WalRecord::ClearUpTo { key, max_tx: tx_id },
        _ => return None,
    };
    Some(record)
}

fn batch_to_bytes(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    let mut writer = arrow::ipc::writer::StreamWriter::try_new(&mut buf, batch.schema().as_ref())?;
    writer.write(batch)?;
    writer.finish()?;
    drop(writer);
    Ok(buf)
}

fn batch_from_bytes(bytes: &[u8]) -> Result<RecordBatch> {
    let mut reader = arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)?;
    reader
        .next()
        .ok_or_else(|| ChunkDbError::Serialization("empty IPC stream in WAL record".into()))?
        .map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn every_short_prefix_of_a_multi_cell_frame_recovers_only_the_previous_commit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("patches.wal");
        let (mut wal, _) = PatchWal::open(&path, true).unwrap();
        wal.append_batch(1, &[(b"base".to_vec(), PatchOp::Delete(vec![1]))])
            .unwrap();
        let start = fs::metadata(&path).unwrap().len() as usize;
        let ops: Vec<_> = (0..64)
            .map(|i| (vec![i], PatchOp::Delete(vec![i as u64])))
            .collect();
        wal.append_batch(2, &ops).unwrap();
        drop(wal);
        let bytes = fs::read(&path).unwrap();
        for end in start..bytes.len() {
            assert_eq!(replay(&bytes[..end]).unwrap().len(), 1, "cut at {end}");
        }
        let records = replay(&bytes).unwrap();
        assert_eq!(records.len(), 65);
        for (i, record) in records.iter().skip(1).enumerate() {
            let WalRecord::Patch { key, entry } = record else {
                panic!("unexpected clear")
            };
            assert_eq!(key, &[i as u8]);
            assert_eq!(entry.tx_id, 2);
        }
    }

    #[test]
    fn complete_damage_including_length_and_magic_is_rejected_without_rewriting() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("patches.wal");
        let (mut wal, _) = PatchWal::open(&path, true).unwrap();
        for i in 1..=3 {
            wal.append_batch(i, &[(b"key".to_vec(), PatchOp::Delete(vec![i]))])
                .unwrap();
        }
        drop(wal);
        let bytes = fs::read(&path).unwrap();
        let size = bytes.len() / 3;
        for offset in size..size * 2 {
            let mut corrupted = bytes.clone();
            corrupted[offset] ^= 0x80;
            assert!(replay(&corrupted).is_err(), "offset {offset}");
            if offset == size + 4 {
                fs::write(&path, &corrupted).unwrap();
                assert!(crate::write::PatchLog::with_wal(&path).is_err());
                assert_eq!(fs::read(&path).unwrap(), corrupted);
            }
        }
    }

    #[test]
    fn closing_releases_the_lock_even_if_another_process_has_a_copy_of_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("patches.wal");
        let (wal, _) = PatchWal::open(&path, true).unwrap();
        let _copy = wal.lock.try_clone().unwrap();
        assert!(PatchWal::open(&path, true).is_err());
        drop(wal);
        PatchWal::open(&path, true).unwrap();
    }

    #[test]
    fn legacy_frames_are_recovered_and_checkpointed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("patches.wal");
        let mut bytes = vec![];
        for tx in 1..=3u64 {
            let payload = encode(
                KIND_DELETE,
                b"key",
                tx,
                &bincode::serialize(&vec![tx]).unwrap(),
            )
            .unwrap();
            bytes.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            bytes.extend_from_slice(&xxh3_64(&payload).to_le_bytes());
            bytes.extend(payload);
        }
        fs::write(&path, &bytes).unwrap();
        let log = crate::write::PatchLog::with_wal(&path).unwrap();
        assert_eq!(log.total_entries(), 3);
        assert!(fs::read(&path).unwrap().starts_with(&MAGIC));
        drop(log);
        assert_eq!(
            crate::write::PatchLog::with_wal(&path)
                .unwrap()
                .total_entries(),
            3
        );
    }
}
