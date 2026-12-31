//! SQLite serializes writers and holds one committed file operation until it
//! is synced. Retrying an operation never appends the same batch twice.
use crate::store::{StorageBackend, remove_if_present, safe_dialogue_filename};
use crate::{Result, TelostateError};
use rusqlite::{OptionalExtension, Transaction, params};
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};

#[derive(Default)]
pub(crate) struct LogHead {
    pub revision: u64,
    pub byte_len: u64,
    pub digest: [u8; 32],
}

pub(crate) fn inconsistent_log(id: &str) -> TelostateError {
    TelostateError::InvalidArgument(format!("inconsistent JSONL history for dialogue {id}"))
}

impl LogHead {
    pub fn read(tx: &Transaction<'_>, id: &str) -> Result<Option<Self>> {
        Ok(tx
            .query_row(
                "SELECT revision, byte_len, digest FROM telostate_log_heads WHERE dialogue_id = ?1",
                [id],
                |row| {
                    Ok(Self {
                        revision: row.get(0)?,
                        byte_len: row.get(1)?,
                        digest: row.get(2)?,
                    })
                },
            )
            .optional()?)
    }

    pub fn save(&self, tx: &Transaction<'_>, id: &str) -> Result<()> {
        tx.execute(
            "INSERT OR REPLACE INTO telostate_log_heads VALUES (?1, ?2, ?3, ?4)",
            params![id, self.revision, self.byte_len, self.digest],
        )?;
        Ok(())
    }

    pub fn advance(&mut self, line: &[u8]) {
        self.digest = *blake3::Hasher::new()
            .update(&self.digest)
            .update(line)
            .finalize()
            .as_bytes();
        self.revision += 1;
    }
}

impl StorageBackend {
    pub(crate) fn queue_append(
        &self,
        tx: &Transaction<'_>,
        id: &str,
        revision: u64,
        lines: &[String],
    ) -> Result<()> {
        let mut head = LogHead::read(tx, id)?.unwrap_or_default();
        let filename = safe_dialogue_filename(id);
        let offset = match self {
            Self::Disk { entries_dir, .. } => match fs::metadata(entries_dir.join(filename)) {
                Ok(meta) if meta.is_file() => meta.len(),
                Ok(_) => return Err(inconsistent_log(id)),
                Err(e) if e.kind() == ErrorKind::NotFound => 0,
                Err(e) => return Err(e.into()),
            },
            Self::Memory { jsonl_logs, .. } => {
                u64::try_from(jsonl_logs.borrow().get(&filename).map_or(0, Vec::len))
                    .map_err(|_| inconsistent_log(id))?
            }
        };
        if offset != head.byte_len {
            return Err(inconsistent_log(id));
        }
        let mut bytes = Vec::new();
        for line in lines {
            head.advance(line.as_bytes());
            bytes.extend_from_slice(line.as_bytes());
            bytes.push(b'\n');
        }
        if head.revision != revision {
            return Err(inconsistent_log(id));
        }
        head.byte_len = offset
            .checked_add(u64::try_from(bytes.len()).map_err(|_| inconsistent_log(id))?)
            .ok_or_else(|| inconsistent_log(id))?;
        head.save(tx, id)?;
        tx.execute(
            "INSERT INTO telostate_pending_log VALUES (1, ?1, ?2, ?3)",
            params![id, offset, bytes],
        )?;
        Ok(())
    }

    pub(crate) fn queue_delete(&self, tx: &Transaction<'_>, id: &str) -> Result<()> {
        // Revision zero is a tombstone until a new creation starts at one.
        LogHead::default().save(tx, id)?;
        tx.execute(
            "INSERT INTO telostate_pending_log VALUES (1, ?1, 0, NULL)",
            [id],
        )?;
        Ok(())
    }

    pub(crate) fn flush_pending_log(&self, tx: &Transaction<'_>) -> Result<()> {
        let pending = tx
            .query_row(
                "SELECT dialogue_id, start_offset, append_bytes FROM telostate_pending_log",
                [],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, u64>(1)?,
                        row.get::<_, Option<Vec<u8>>>(2)?,
                    ))
                },
            )
            .optional()?;
        let Some((id, offset, bytes)) = pending else {
            return Ok(());
        };
        let name = safe_dialogue_filename(&id);
        match self {
            Self::Disk { entries_dir, .. } => {
                let path = entries_dir.join(name);
                if let Some(bytes) = bytes {
                    let mut file = OpenOptions::new()
                        .read(true)
                        .append(true)
                        .create(offset == 0)
                        .open(path)?;
                    let written = file
                        .metadata()?
                        .len()
                        .checked_sub(offset)
                        .ok_or_else(|| inconsistent_log(&id))?;
                    let n = usize::try_from(written).map_err(|_| inconsistent_log(&id))?;
                    let (prefix, rest) = bytes
                        .split_at_checked(n)
                        .ok_or_else(|| inconsistent_log(&id))?;
                    if !prefix.is_empty() {
                        let mut tail = vec![0; n];
                        file.seek(SeekFrom::Start(offset))?;
                        file.read_exact(&mut tail)?;
                        if tail != prefix {
                            return Err(inconsistent_log(&id));
                        }
                    }
                    file.write_all(rest)?;
                    file.sync_data()?;
                } else {
                    remove_if_present(&path)?;
                }
                #[cfg(unix)]
                if offset == 0 {
                    fs::File::open(entries_dir)?.sync_all()?;
                }
            }
            Self::Memory { jsonl_logs, .. } => {
                let mut logs = jsonl_logs.borrow_mut();
                if let Some(bytes) = bytes {
                    let log = logs.entry(name).or_default();
                    log.truncate(usize::try_from(offset).map_err(|_| inconsistent_log(&id))?);
                    log.extend(bytes);
                } else {
                    logs.remove(&name);
                }
            }
        }
        tx.execute("DELETE FROM telostate_pending_log", [])?;
        Ok(())
    }
}
