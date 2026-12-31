use crate::model::{ArchivedEpoch, TriadRecord, TriadStatus};
use crate::{Result, TelostateError};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS telostate_triads (
    telos_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    epoch INTEGER NOT NULL,
    origin_json TEXT NOT NULL,
    working_json TEXT NOT NULL,
    telos_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_telostate_triads_status
    ON telostate_triads (status);

CREATE TABLE IF NOT EXISTS telostate_epoch_archives (
    telos_id TEXT NOT NULL,
    epoch INTEGER NOT NULL,
    origin_json TEXT NOT NULL,
    working_json TEXT NOT NULL,
    telos_json TEXT NOT NULL,
    PRIMARY KEY (telos_id, epoch),
    FOREIGN KEY (telos_id) REFERENCES telostate_triads(telos_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS telostate_dialogues (
    dialogue_id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    status TEXT NOT NULL,
    active_leaf_id TEXT,
    telos_id TEXT,
    revision INTEGER NOT NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    meta_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_telostate_dialogues_updated
    ON telostate_dialogues (status, updated_at_ms DESC, dialogue_id DESC);
CREATE INDEX IF NOT EXISTS idx_telostate_dialogues_telos
    ON telostate_dialogues (telos_id);

CREATE TABLE IF NOT EXISTS telostate_entries (
    entry_id TEXT PRIMARY KEY,
    dialogue_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    parent_id TEXT,
    kind TEXT NOT NULL,
    actor_id TEXT,
    causation_id TEXT,
    correlation_id TEXT,
    workspace_commit TEXT,
    finalized INTEGER NOT NULL,
    created_at_ms INTEGER NOT NULL,
    search_text TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    blobs_json TEXT NOT NULL,
    UNIQUE (dialogue_id, seq),
    FOREIGN KEY (dialogue_id) REFERENCES telostate_dialogues(dialogue_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_telostate_entries_dialogue_seq
    ON telostate_entries (dialogue_id, seq);
CREATE INDEX IF NOT EXISTS idx_telostate_entries_parent
    ON telostate_entries (dialogue_id, parent_id);

CREATE VIRTUAL TABLE IF NOT EXISTS telostate_entries_fts USING fts5(
    entry_id UNINDEXED,
    dialogue_id UNINDEXED,
    kind UNINDEXED,
    search_text
);

CREATE TABLE IF NOT EXISTS telostate_submissions (
    submission_id TEXT PRIMARY KEY,
    dialogue_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    actor_id TEXT,
    kind TEXT NOT NULL,
    status TEXT NOT NULL,
    placed_entry_id TEXT,
    payload_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    UNIQUE (dialogue_id, idempotency_key),
    FOREIGN KEY (dialogue_id) REFERENCES telostate_dialogues(dialogue_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_telostate_submissions_dialogue_status
    ON telostate_submissions (dialogue_id, status, created_at_ms ASC);

CREATE TABLE IF NOT EXISTS telostate_tasks (
    task_id TEXT PRIMARY KEY,
    dialogue_id TEXT NOT NULL,
    parent_task_id TEXT,
    submission_id TEXT,
    kind TEXT NOT NULL,
    actor_id TEXT,
    phase TEXT NOT NULL,
    replay_policy TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    max_attempts INTEGER NOT NULL,
    external_session_id TEXT,
    workspace_commit TEXT,
    watchdog_deadline_ms INTEGER,
    intent_json TEXT NOT NULL,
    outcome_json TEXT,
    error_code TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    FOREIGN KEY (dialogue_id) REFERENCES telostate_dialogues(dialogue_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_telostate_tasks_dialogue_phase
    ON telostate_tasks (dialogue_id, phase, updated_at_ms DESC);
CREATE INDEX IF NOT EXISTS idx_telostate_tasks_parent
    ON telostate_tasks (parent_task_id);
CREATE INDEX IF NOT EXISTS idx_telostate_tasks_phase
    ON telostate_tasks (phase);

CREATE TABLE IF NOT EXISTS telostate_documents (
    dialogue_id TEXT NOT NULL,
    doc_id TEXT NOT NULL,
    doc_kind TEXT NOT NULL,
    revision INTEGER NOT NULL,
    snapshot_json TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (dialogue_id, doc_id)
);
CREATE INDEX IF NOT EXISTS idx_telostate_documents_kind
    ON telostate_documents (dialogue_id, doc_kind);

CREATE TABLE IF NOT EXISTS telostate_document_deltas (
    dialogue_id TEXT NOT NULL,
    doc_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    delta_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY (dialogue_id, doc_id, revision),
    FOREIGN KEY (dialogue_id, doc_id) REFERENCES telostate_documents(dialogue_id, doc_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS telostate_schema_head (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    revision INTEGER NOT NULL CHECK (revision >= 0),
    digest TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS telostate_log_heads (
    dialogue_id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK (revision >= 0),
    byte_len INTEGER NOT NULL,
    digest BLOB NOT NULL
);

CREATE TABLE IF NOT EXISTS telostate_pending_log (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    dialogue_id TEXT NOT NULL,
    start_offset INTEGER NOT NULL,
    append_bytes BLOB
);

CREATE TABLE IF NOT EXISTS telostate_schemas (
    schema_id TEXT PRIMARY KEY,
    target_kind TEXT NOT NULL,
    target_name TEXT NOT NULL,
    spec_json TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    UNIQUE (target_kind, target_name)
);

CREATE TABLE IF NOT EXISTS schema_projections (
    target_kind TEXT NOT NULL,
    target_id TEXT NOT NULL,
    dialogue_id TEXT NOT NULL,
    schema_id TEXT NOT NULL,
    field_name TEXT NOT NULL,
    val_text TEXT NOT NULL,
    val_int INTEGER,
    PRIMARY KEY (target_kind, dialogue_id, target_id, field_name, val_text)
);
CREATE INDEX IF NOT EXISTS idx_schema_projections_schema_field
    ON schema_projections (schema_id, field_name, val_text);
CREATE INDEX IF NOT EXISTS idx_schema_projections_dialogue_schema_field
    ON schema_projections (dialogue_id, schema_id, field_name, val_text);
CREATE INDEX IF NOT EXISTS idx_schema_projections_schema_field_int
    ON schema_projections (schema_id, field_name, val_int);
"#;

static TMP_COUNTER: AtomicU64 = AtomicU64::new(1);

pub(crate) enum StorageBackend {
    Disk {
        entries_dir: PathBuf,
        blob_pool: BlobPool,
        schemas_path: PathBuf,
    },
    Memory {
        blobs: RefCell<BTreeMap<String, Vec<u8>>>,
        jsonl_logs: RefCell<BTreeMap<String, Vec<u8>>>,
    },
}

pub struct Store {
    pub(crate) conn: Connection,
    pub(crate) backend: StorageBackend,
}

#[derive(Debug, thiserror::Error)]
#[error("SQLite committed but file synchronization failed; reconcile before retrying: {0}")]
struct PendingSync(#[source] TelostateError);

pub(crate) fn pending_sync(error: TelostateError) -> TelostateError {
    std::io::Error::other(PendingSync(error)).into()
}

const DEFAULT_DATABASE: &str = "telostate.sqlite3";
const OWNER: &str = ".telostate-owner";

// Publish a complete basename without replacing a concurrent first opener's claim.
// A relative identity survives moving the whole root and losing the SQLite file.
fn bind_root(root: &Path, db: &Path) -> Result<()> {
    let name = db
        .file_name()
        .ok_or_else(|| TelostateError::InvalidArgument("expected a database filename".into()))?;
    if name == OWNER
        || name == "schemas.json"
        || db.is_symlink()
        || (db.try_exists()? && !db.is_file())
    {
        return Err(TelostateError::InvalidArgument(
            "expected a regular database file".into(),
        ));
    }
    let marker = root.join(OWNER);
    let conflict = || {
        TelostateError::InvalidArgument(
            "data root belongs to another database or has ambiguous ownership; use a separate root"
                .into(),
        )
    };
    if !marker.try_exists()? {
        for entry in fs::read_dir(root)? {
            let path = entry?.path();
            if path != db
                && path
                    .extension()
                    .and_then(|s| s.to_str())
                    .is_some_and(|ext| {
                        matches!(
                            ext.to_ascii_lowercase().as_str(),
                            "db" | "sqlite" | "sqlite3"
                        )
                    })
                && path.is_file()
            {
                return Err(conflict());
            }
        }
        stage_file(
            root,
            |file| Ok(file.write_all(name.as_encoded_bytes())?),
            |tmp, ()| {
                match fs::hard_link(tmp, &marker) {
                    Ok(()) => (),
                    Err(e) if e.kind() == ErrorKind::AlreadyExists => (),
                    Err(e) => return Err(e.into()),
                }
                Ok(fs::remove_file(tmp)?)
            },
        )?;
        #[cfg(unix)]
        fs::File::open(root)?.sync_all()?;
    }
    if fs::read(marker)? != name.as_encoded_bytes() {
        return Err(conflict());
    }
    Ok(())
}

impl Store {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let db_path = path.as_ref();
        let parent = db_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(parent)?;
        let blob_dir = parent.join("blobs");
        let parent = parent.canonicalize()?;
        let name = db_path.file_name().ok_or_else(|| {
            TelostateError::InvalidArgument("expected a database filename".into())
        })?;
        let db_path = parent.join(name);
        bind_root(&parent, &db_path)?;
        let entries_dir = parent.join("entries");
        let blob_pool = BlobPool::open(blob_dir)?;
        ensure_private_dir(&entries_dir)?;

        let conn = Connection::open(db_path)?;
        let mut store = Self::init(
            conn,
            StorageBackend::Disk {
                entries_dir,
                blob_pool,
                schemas_path: parent.join("schemas.json"),
            },
        )?;
        store.reconcile_jsonl_index()?;
        Ok(store)
    }

    pub fn open_root(root_dir: impl AsRef<Path>) -> Result<Self> {
        let root = root_dir.as_ref();
        ensure_private_dir(root)?;
        Self::open(root.join(DEFAULT_DATABASE))
    }

    pub fn blob_pool(&self) -> Option<&BlobPool> {
        match &self.backend {
            StorageBackend::Disk { blob_pool, .. } => Some(blob_pool),
            StorageBackend::Memory { .. } => None,
        }
    }

    pub fn blobs_dir(&self) -> Option<&Path> {
        self.blob_pool().map(BlobPool::blobs_dir)
    }

    pub fn blob_path(&self, hash: &str) -> Result<Option<PathBuf>> {
        if let Some(pool) = self.blob_pool() {
            return pool.blob_path(hash).map(Some);
        }
        validate_blob_digest(hash)?;
        Ok(None)
    }

    pub fn has_blob(&self, hash: &str) -> Result<bool> {
        match &self.backend {
            StorageBackend::Disk { blob_pool, .. } => blob_pool.has_blob(hash),
            StorageBackend::Memory { blobs, .. } => {
                validate_blob_digest(hash)?;
                Ok(blobs.borrow().contains_key(hash))
            }
        }
    }

    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        Self::init(
            conn,
            StorageBackend::Memory {
                blobs: RefCell::new(BTreeMap::new()),
                jsonl_logs: RefCell::new(BTreeMap::new()),
            },
        )
    }

    fn init(mut conn: Connection, backend: StorageBackend) -> Result<Self> {
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.pragma_update(None, "fullfsync", "ON")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.pragma_update(None, "trusted_schema", "OFF")?;
        conn.busy_timeout(std::time::Duration::from_millis(8000))?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let cold: bool = tx.query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name LIKE 'telostate_%')",
            [], |row| row.get(0))?;
        tx.execute_batch(SCHEMA_SQL)?;
        crate::schema::initialize_registry(&tx, &backend, cold)?;
        tx.commit()?;
        Ok(Self { conn, backend })
    }

    pub fn with_immediate_tx<T>(
        &mut self,
        f: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let out = f(&tx)?;
        tx.commit()?;
        Ok(out)
    }

    pub(crate) fn with_immediate_tx_and_backend<T>(
        &mut self,
        f: impl FnOnce(&Transaction<'_>, &StorageBackend) -> Result<T>,
    ) -> Result<T> {
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.backend.flush_pending_log(&tx)?;
        let out = f(&tx, &self.backend)?;
        let pending: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM telostate_pending_log)",
            [],
            |row| row.get(0),
        )?;
        tx.commit()?;
        if pending {
            // Another writer may have drained our operation already. Always read
            // the current operation under the new lock, never a captured path.
            self.flush_committed_log().map_err(pending_sync)?;
        }
        Ok(out)
    }

    fn flush_committed_log(&mut self) -> Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.backend.flush_pending_log(&tx)?;
        tx.commit()?;
        Ok(())
    }

    pub fn get_triad(&self, telos_id: &str) -> Result<TriadRecord> {
        read_triad(&self.conn, telos_id)?
            .ok_or_else(|| TelostateError::NotFound(format!("triad {telos_id}")))
    }

    pub fn list_archives(&self, telos_id: &str) -> Result<Vec<ArchivedEpoch>> {
        let mut stmt = self.conn.prepare(
            "SELECT telos_id, epoch, origin_json, working_json, telos_json
             FROM telostate_epoch_archives
             WHERE telos_id = ?1
             ORDER BY epoch ASC",
        )?;
        let rows = stmt.query_map(params![telos_id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, u32>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
            ))
        })?;
        let mut out = Vec::new();
        for item in rows {
            let (id, ep, oj, wj, tj) = item?;
            out.push(ArchivedEpoch {
                telos_id: id,
                epoch: ep,
                origin: serde_json::from_str(&oj)?,
                final_working: serde_json::from_str(&wj)?,
                telos_snapshot: serde_json::from_str(&tj)?,
            });
        }
        Ok(out)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredBlob {
    pub digest: String,
    pub size_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct BlobPool {
    blobs_dir: PathBuf,
}

impl BlobPool {
    pub fn open(blobs_dir: impl AsRef<Path>) -> Result<Self> {
        let blobs_dir = blobs_dir.as_ref().to_owned();
        ensure_private_dir(&blobs_dir)?;
        ensure_private_dir(&blobs_dir.join("tmp"))?;
        Ok(Self { blobs_dir })
    }

    pub fn blobs_dir(&self) -> &Path {
        &self.blobs_dir
    }

    pub fn blob_path(&self, hash: &str) -> Result<PathBuf> {
        validate_blob_digest(hash)?;
        Ok(self.blobs_dir.join(&hash[..2]).join(hash))
    }

    pub fn has_blob(&self, hash: &str) -> Result<bool> {
        match fs::metadata(self.blob_path(hash)?) {
            Ok(info) => Ok(info.is_file()),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
            Err(err) => Err(err.into()),
        }
    }

    pub fn put_bytes(&self, bytes: &[u8]) -> Result<StoredBlob> {
        self.put_reader(bytes)
    }

    pub fn put_reader<R: Read>(&self, mut reader: R) -> Result<StoredBlob> {
        stage_file(
            &self.blobs_dir.join("tmp"),
            |file| {
                let mut hasher = blake3::Hasher::new();
                let mut buf = [0u8; 64 * 1024];
                loop {
                    let n = match reader.read(&mut buf) {
                        Ok(0) => break,
                        Ok(n) => n,
                        Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                        Err(e) => return Err(e.into()),
                    };
                    hasher.update(&buf[..n]);
                    file.write_all(&buf[..n])?;
                }
                Ok(StoredBlob {
                    digest: hasher.finalize().to_hex().to_string(),
                    size_bytes: hasher.count(),
                })
            },
            |tmp, blob| {
                let target = self.blob_path(&blob.digest)?;
                ensure_private_dir(&self.blobs_dir.join(&blob.digest[..2]))?;
                if target.is_file() {
                    fs::remove_file(tmp)?;
                } else if let Err(err) = fs::rename(tmp, &target) {
                    if !target.is_file() {
                        return Err(err.into());
                    }
                    fs::remove_file(tmp)?;
                }
                Ok(())
            },
        )
    }

    pub fn get_bytes(&self, hash: &str) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.open_reader(hash)?.read_to_end(&mut bytes)?;
        Ok(bytes)
    }

    pub fn open_reader(&self, hash: &str) -> Result<fs::File> {
        fs::File::open(self.blob_path(hash)?).map_err(|e| match e.kind() {
            ErrorKind::NotFound => TelostateError::NotFound(format!("blob {hash}")),
            _ => e.into(),
        })
    }
}

// Only clean up files we created. A stale file from a prior process may share a PID.
fn stage_file<T>(
    dir: &Path,
    write: impl FnOnce(&mut fs::File) -> Result<T>,
    publish: impl FnOnce(&Path, &T) -> Result<()>,
) -> Result<T> {
    let (tmp, mut file) = loop {
        let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp = dir.join(format!(".telostate.{}.{seq}.tmp", std::process::id()));
        match fs::File::create_new(&tmp) {
            Ok(file) => break (tmp, file),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e.into()),
        }
    };
    let result = (|| {
        let value = write(&mut file)?;
        file.sync_data()?;
        drop(file);
        publish(&tmp, &value)?;
        Ok(value)
    })();
    if result.is_err() {
        remove_if_present(&tmp)?;
    }
    result
}

pub(crate) fn remove_if_present(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

impl StorageBackend {
    pub(crate) fn mirror_schemas(&self, bytes: &[u8]) -> Result<()> {
        let Self::Disk { schemas_path, .. } = self else {
            return Ok(());
        };
        let dir = schemas_path.parent().unwrap_or_else(|| Path::new("."));
        stage_file(
            dir,
            |file| Ok(file.write_all(bytes)?),
            |tmp, ()| {
                fs::rename(tmp, schemas_path)?;
                #[cfg(unix)]
                fs::File::open(dir)?.sync_all()?;
                Ok(())
            },
        )
    }

    pub(crate) fn put_blob_reader(&self, mut reader: impl Read) -> Result<StoredBlob> {
        match self {
            Self::Disk { blob_pool, .. } => blob_pool.put_reader(reader),
            Self::Memory { blobs, .. } => {
                let mut bytes = Vec::new();
                let size_bytes = u64::try_from(reader.read_to_end(&mut bytes)?)
                    .map_err(|_| TelostateError::InvalidArgument("blob too large".into()))?;
                let digest = blake3::hash(&bytes).to_hex().to_string();
                blobs.borrow_mut().entry(digest.clone()).or_insert(bytes);
                Ok(StoredBlob { digest, size_bytes })
            }
        }
    }

    pub(crate) fn get_blob_bytes(&self, digest: &str) -> Result<Vec<u8>> {
        match self {
            Self::Disk { blob_pool, .. } => blob_pool.get_bytes(digest),
            Self::Memory { blobs, .. } => {
                validate_blob_digest(digest)?;
                blobs
                    .borrow()
                    .get(digest)
                    .cloned()
                    .ok_or_else(|| TelostateError::NotFound(format!("blob {digest}")))
            }
        }
    }

    pub(crate) fn list_jsonl_sources(&self) -> Result<Vec<JsonlSource>> {
        match self {
            StorageBackend::Disk { entries_dir, .. } => {
                let mut paths = Vec::new();
                if entries_dir.exists() {
                    for entry in fs::read_dir(entries_dir)? {
                        let entry = entry?;
                        let path = entry.path();
                        if path.is_file()
                            && path.extension().and_then(|s| s.to_str()) == Some("jsonl")
                        {
                            paths.push(path);
                        }
                    }
                }
                paths.sort();
                Ok(paths.into_iter().map(JsonlSource::File).collect())
            }
            StorageBackend::Memory { jsonl_logs, .. } => {
                let logs = jsonl_logs.borrow();
                Ok(logs
                    .iter()
                    .map(|(name, lines)| JsonlSource::Memory {
                        name: name.clone(),
                        bytes: lines.clone(),
                    })
                    .collect())
            }
        }
    }
}

pub(crate) enum JsonlSource {
    File(PathBuf),
    Memory { name: String, bytes: Vec<u8> },
}

impl JsonlSource {
    pub(crate) fn label(&self) -> String {
        match self {
            JsonlSource::File(p) => p.display().to_string(),
            JsonlSource::Memory { name, .. } => name.clone(),
        }
    }
}

fn is_windows_reserved_stem(id: &str) -> bool {
    let stem = id
        .split('.')
        .next()
        .unwrap_or(id)
        .trim_end_matches([' ', '.']);
    let upper = stem.to_ascii_uppercase();
    matches!(upper.as_str(), "CON" | "PRN" | "AUX" | "NUL")
        || matches!(
            upper.as_bytes(),
            [b'C', b'O', b'M', b'1'..=b'9'] | [b'L', b'P', b'T', b'1'..=b'9']
        )
}

pub(crate) fn safe_dialogue_filename(dialogue_id: &str) -> String {
    let is_simple = !dialogue_id.is_empty()
        && dialogue_id.len() <= 96
        && !dialogue_id.contains("--")
        && !dialogue_id.ends_with(['.', ' '])
        && !is_windows_reserved_stem(dialogue_id)
        && dialogue_id
            .bytes()
            .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_'));
    if is_simple {
        format!("{dialogue_id}.jsonl")
    } else {
        let prefix: String = dialogue_id
            .bytes()
            .filter_map(|b| match b {
                b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' => Some(char::from(b)),
                b'A'..=b'Z' => Some(char::from(b.to_ascii_lowercase())),
                _ => None,
            })
            .take(32)
            .collect();
        let hash = blake3::hash(dialogue_id.as_bytes()).to_hex();
        let short = &hash[..16];
        if prefix.is_empty() {
            format!("dlg--{short}.jsonl")
        } else {
            format!("{prefix}--{short}.jsonl")
        }
    }
}

pub(crate) fn validate_blob_digest(digest: &str) -> Result<()> {
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(TelostateError::InvalidArgument(format!(
            "invalid blob digest: {digest}"
        )));
    }
    Ok(())
}

fn ensure_private_dir(path: &Path) -> Result<()> {
    fs::create_dir_all(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

pub(crate) fn read_triad(conn: &Connection, telos_id: &str) -> Result<Option<TriadRecord>> {
    let raw = conn
        .query_row(
            "SELECT telos_id, status, origin_json, working_json, telos_json
             FROM telostate_triads WHERE telos_id = ?1",
            params![telos_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                ))
            },
        )
        .optional()?;
    let Some((id, status_str, oj, wj, tj)) = raw else {
        return Ok(None);
    };
    Ok(Some(TriadRecord {
        telos_id: id,
        status: TriadStatus::parse(&status_str)?,
        origin: serde_json::from_str(&oj)?,
        working: serde_json::from_str(&wj)?,
        telos: serde_json::from_str(&tj)?,
    }))
}

pub(crate) fn upsert_triad(tx: &Transaction<'_>, rec: &TriadRecord) -> Result<()> {
    let oj = serde_json::to_string(&rec.origin)?;
    let wj = serde_json::to_string(&rec.working)?;
    let tj = serde_json::to_string(&rec.telos)?;
    tx.execute(
        "INSERT INTO telostate_triads (telos_id, status, epoch, origin_json, working_json, telos_json)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(telos_id) DO UPDATE SET
            status = excluded.status,
            epoch = excluded.epoch,
            origin_json = excluded.origin_json,
            working_json = excluded.working_json,
            telos_json = excluded.telos_json",
        params![rec.telos_id, rec.status.as_str(), rec.origin.epoch, oj, wj, tj],
    )?;
    Ok(())
}

pub(crate) fn insert_epoch_archive(tx: &Transaction<'_>, arch: &ArchivedEpoch) -> Result<()> {
    let oj = serde_json::to_string(&arch.origin)?;
    let wj = serde_json::to_string(&arch.final_working)?;
    let tj = serde_json::to_string(&arch.telos_snapshot)?;
    tx.execute(
        "INSERT INTO telostate_epoch_archives (telos_id, epoch, origin_json, working_json, telos_json)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![arch.telos_id, arch.epoch, oj, wj, tj],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{is_windows_reserved_stem, safe_dialogue_filename};

    #[test]
    fn safe_dialogue_filename_handles_ntfs_illegal_chars_and_reserved_devices() {
        assert_eq!(safe_dialogue_filename("room-1_ok"), "room-1_ok.jsonl");

        for reserved in [
            "con",
            "CON",
            "prn",
            "AUX",
            "nul",
            "NUL",
            "com1",
            "COM9",
            "lpt1",
            "LPT9",
            "con.txt",
            "NUL.jsonl",
            "com3.log",
            "aux ",
            "prn.",
        ] {
            assert!(
                is_windows_reserved_stem(reserved),
                "expected reserved DOS device stem for {reserved:?}"
            );
            let name = safe_dialogue_filename(reserved);
            assert!(
                name.contains("--") && name.ends_with(".jsonl"),
                "expected hashed fallback for {reserved:?}, got {name:?}"
            );
            assert!(!is_windows_reserved_stem(&name));
        }

        for unsafe_id in [
            "a:b",
            "a\\b",
            "a/b",
            "a*b?c<d>e|f\"g",
            "trailing.",
            "trailing ",
            "COM1:stream",
        ] {
            let name = safe_dialogue_filename(unsafe_id);
            assert!(name.ends_with(".jsonl"), "bad suffix for {unsafe_id:?}");
            assert!(
                !name
                    .chars()
                    .any(|c| matches!(c, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*')),
                "illegal NTFS char remained for {unsafe_id:?}: {name:?}"
            );
        }

        assert!(!is_windows_reserved_stem("console"));
        assert!(!is_windows_reserved_stem("com10"));
        assert!(!is_windows_reserved_stem("lpt0"));
        assert_eq!(safe_dialogue_filename("console"), "console.jsonl");
    }
}
