use crate::journal::{LogHead, inconsistent_log};
use crate::schema::{self, SchemaSpec, SchemaTarget};
use crate::store::{JsonlSource, StorageBackend, Store};
use crate::{Result, TelostateError};
use rusqlite::{Connection, OptionalExtension, Transaction, params, types::Value as SqlValue};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

pub const INLINE_PAYLOAD_LIMIT: usize = 16 * 1024;
pub const DOCUMENT_DELTA_RETENTION: usize = 64;
pub const SYSTEM_PAYLOAD_ROLE: &str = "system_payload";
pub const SYSTEM_PAYLOAD_MEDIA_TYPE: &str = "application/json";

const SYSTEM_PAYLOAD_STUB_KEY: &str = "$telostate_blob";

// SQLite interprets a negative LIMIT as unbounded. Keep the explicit
// LIMIT -1 used for offset-only queries distinct from caller input.
pub(crate) fn page_value(value: usize) -> Result<i64> {
    i64::try_from(value).map_err(|_| {
        TelostateError::InvalidArgument("pagination exceeds SQLite integer range".into())
    })
}

static ID_COUNTER: AtomicU64 = AtomicU64::new(1);

pub fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

pub(crate) fn generate_id(prefix: &str, now_ms: i64) -> String {
    let seq = ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let pid = std::process::id();
    let mut hasher = blake3::Hasher::new();
    hasher.update(prefix.as_bytes());
    hasher.update(&nanos.to_le_bytes());
    hasher.update(&pid.to_le_bytes());
    hasher.update(&seq.to_le_bytes());
    let hex = hasher.finalize().to_hex();
    format!("{prefix}-{now_ms}-{}", &hex[..12])
}

fn default_true() -> bool {
    true
}

fn default_empty_object() -> Value {
    Value::Object(Map::new())
}

pub(crate) fn deserialize_double_option<'de, T, D>(
    deserializer: D,
) -> std::result::Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Deserialize::deserialize(deserializer).map(Some)
}

fn present_payload<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

pub(crate) fn require_non_empty(field: &str, value: &str) -> Result<()> {
    if value.trim().is_empty() {
        return Err(TelostateError::InvalidArgument(format!(
            "{field} must not be empty"
        )));
    }
    Ok(())
}

fn ensure_json_object(field: &str, value: &Value) -> Result<()> {
    if !value.is_object() {
        return Err(TelostateError::InvalidArgument(format!(
            "{field} must be a JSON object"
        )));
    }
    Ok(())
}

// ============================================================================
// Primitive 1 — Dialogue
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DialogueStatus {
    Active,
    Archived,
}

impl DialogueStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Archived => "archived",
        }
    }

    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "active" => Ok(Self::Active),
            "archived" => Ok(Self::Archived),
            other => Err(TelostateError::InvalidArgument(format!(
                "unknown dialogue status: {other}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Dialogue {
    pub dialogue_id: String,
    pub title: String,
    pub status: DialogueStatus,
    #[serde(default)]
    pub active_leaf_id: Option<String>,
    #[serde(default)]
    pub telos_id: Option<String>,
    pub revision: u64,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    #[serde(default = "default_empty_object")]
    pub meta: Value,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CreateDialogueRequest {
    #[serde(default, alias = "dialogueId", alias = "id")]
    pub dialogue_id: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub status: Option<DialogueStatus>,
    #[serde(default, alias = "telosId")]
    pub telos_id: Option<String>,
    #[serde(default)]
    pub meta: Option<Value>,
    #[serde(default, alias = "createdAtMs")]
    pub created_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListDialoguesRequest {
    #[serde(default)]
    pub include_archived: bool,
    #[serde(default)]
    pub status: Option<DialogueStatus>,
    #[serde(default)]
    pub telos_id: Option<String>,
    #[serde(default)]
    pub meta_filter: Option<BTreeMap<String, Value>>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub offset: Option<usize>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PatchDialogueRequest {
    #[serde(alias = "dialogueId", alias = "id")]
    pub dialogue_id: String,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub status: Option<DialogueStatus>,
    #[serde(
        default,
        alias = "activeLeafId",
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_double_option"
    )]
    pub active_leaf_id: Option<Option<String>>,
    #[serde(
        default,
        alias = "telosId",
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_double_option"
    )]
    pub telos_id: Option<Option<String>>,
    #[serde(default, alias = "metaMerge")]
    pub meta_merge: Option<Value>,
    #[serde(default, alias = "metaReplace")]
    pub meta_replace: Option<Value>,
    #[serde(default, alias = "expectedRevision")]
    pub expected_revision: Option<u64>,
    #[serde(default, alias = "updatedAtMs")]
    pub updated_at_ms: Option<i64>,
}

// ============================================================================
// Primitive 2 — Entry + CAS Blobs + Append-Only JSONL + FTS5
// ============================================================================

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobRef {
    pub digest: String,
    pub size_bytes: u64,
    pub media_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Entry {
    pub entry_id: String,
    pub dialogue_id: String,
    pub seq: u64,
    #[serde(default)]
    pub parent_id: Option<String>,
    pub kind: String,
    #[serde(default)]
    pub actor_id: Option<String>,
    #[serde(default)]
    pub causation_id: Option<String>,
    #[serde(default)]
    pub correlation_id: Option<String>,
    #[serde(default)]
    pub workspace_commit: Option<String>,
    pub finalized: bool,
    pub created_at_ms: i64,
    pub search_text: String,
    pub payload: Value,
    #[serde(default)]
    pub blobs: Vec<BlobRef>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntryRequest {
    pub dialogue_id: String,
    #[serde(default)]
    pub entry_id: Option<String>,
    #[serde(default)]
    pub parent_id: Option<String>,
    #[serde(default)]
    pub use_active_leaf_as_parent: Option<bool>,
    #[serde(default)]
    pub advance_active_leaf: Option<bool>,
    pub kind: String,
    #[serde(default)]
    pub actor_id: Option<String>,
    #[serde(default)]
    pub causation_id: Option<String>,
    #[serde(default)]
    pub correlation_id: Option<String>,
    #[serde(default)]
    pub workspace_commit: Option<String>,
    #[serde(default = "default_true")]
    pub finalized: bool,
    #[serde(default)]
    pub created_at_ms: Option<i64>,
    #[serde(default)]
    pub search_text: String,
    #[serde(default)]
    pub payload: Value,
    #[serde(default)]
    pub blobs: Vec<BlobRef>,
}

impl Default for AppendEntryRequest {
    fn default() -> Self {
        Self {
            dialogue_id: String::new(),
            entry_id: None,
            parent_id: None,
            use_active_leaf_as_parent: None,
            advance_active_leaf: None,
            kind: String::new(),
            actor_id: None,
            causation_id: None,
            correlation_id: None,
            workspace_commit: None,
            finalized: true,
            created_at_ms: None,
            search_text: String::new(),
            payload: Value::Null,
            blobs: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateEntryRequest {
    #[serde(alias = "dialogueId")]
    pub dialogue_id: String,
    #[serde(alias = "entryId")]
    pub entry_id: String,
    #[serde(default)]
    pub finalized: Option<bool>,
    #[serde(default, alias = "searchText")]
    pub search_text: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_payload"
    )]
    pub payload: Option<Value>,
    #[serde(default)]
    pub blobs: Option<Vec<BlobRef>>,
    #[serde(
        default,
        alias = "workspaceCommit",
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_double_option"
    )]
    pub workspace_commit: Option<Option<String>>,
    #[serde(default, alias = "updatedAtMs")]
    pub updated_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListEntriesRequest {
    pub dialogue_id: String,
    #[serde(default)]
    pub before_seq: Option<u64>,
    #[serde(default)]
    pub after_seq: Option<u64>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub leaf_id: Option<String>,
    #[serde(default)]
    pub active_branch_only: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CheckoutLeafRequest {
    pub dialogue_id: String,
    #[serde(default)]
    pub leaf_id: Option<String>,
    #[serde(default)]
    pub updated_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ForkDialogueRequest {
    #[serde(alias = "sourceDialogueId", alias = "source")]
    pub source_dialogue_id: String,
    #[serde(default, alias = "newDialogueId")]
    pub new_dialogue_id: String,
    #[serde(default, alias = "atEntryId")]
    pub at_entry_id: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default, alias = "telosId")]
    pub telos_id: Option<String>,
    #[serde(default)]
    pub meta: Option<Value>,
    #[serde(default, alias = "createdAtMs")]
    pub created_at_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ForkDialogueResult {
    pub dialogue: Dialogue,
    pub copied_entries: usize,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SearchEntriesRequest {
    pub query: String,
    #[serde(default)]
    pub dialogue_id: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RebuildReport {
    pub files_scanned: usize,
    pub dialogues_rebuilt: usize,
    pub entries_rebuilt: usize,
    pub patches_applied: usize,
    pub truncated_torn_lines: usize,
}

// ============================================================================
// Primitive 3 — Submission
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubmissionStatus {
    Queued,
    Placed,
    Done,
    Unanswered,
}

impl SubmissionStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Placed => "placed",
            Self::Done => "done",
            Self::Unanswered => "unanswered",
        }
    }

    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "queued" => Ok(Self::Queued),
            "placed" => Ok(Self::Placed),
            "done" => Ok(Self::Done),
            "unanswered" => Ok(Self::Unanswered),
            other => Err(TelostateError::InvalidArgument(format!(
                "unknown submission status: {other}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Submission {
    pub submission_id: String,
    pub dialogue_id: String,
    pub idempotency_key: String,
    #[serde(default)]
    pub actor_id: Option<String>,
    pub kind: String,
    pub status: SubmissionStatus,
    #[serde(default)]
    pub placed_entry_id: Option<String>,
    pub payload: Value,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EnqueueSubmissionRequest {
    #[serde(default)]
    pub submission_id: Option<String>,
    pub dialogue_id: String,
    pub idempotency_key: String,
    #[serde(default)]
    pub actor_id: Option<String>,
    pub kind: String,
    #[serde(default)]
    pub payload: Value,
    #[serde(default)]
    pub created_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateSubmissionStatusRequest {
    #[serde(alias = "submissionId")]
    pub submission_id: String,
    pub status: SubmissionStatus,
    #[serde(
        default,
        alias = "placedEntryId",
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_double_option"
    )]
    pub placed_entry_id: Option<Option<String>>,
    #[serde(default, alias = "updatedAtMs")]
    pub updated_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListSubmissionsRequest {
    #[serde(default)]
    pub dialogue_id: Option<String>,
    #[serde(default)]
    pub status: Option<SubmissionStatus>,
    #[serde(default)]
    pub limit: Option<usize>,
}

// ============================================================================
// Primitive 4 — Task (Effect-Sandwich Checkpoint & Crash Auto-Resume)
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskPhase {
    Pending,
    InFlight,
    Suspended,
    Settled,
    InDoubt,
    Failed,
    Cancelled,
}

impl TaskPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::InFlight => "in_flight",
            Self::Suspended => "suspended",
            Self::Settled => "settled",
            Self::InDoubt => "in_doubt",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "pending" => Ok(Self::Pending),
            "in_flight" => Ok(Self::InFlight),
            "suspended" => Ok(Self::Suspended),
            "settled" => Ok(Self::Settled),
            "in_doubt" => Ok(Self::InDoubt),
            "failed" => Ok(Self::Failed),
            "cancelled" => Ok(Self::Cancelled),
            other => Err(TelostateError::InvalidArgument(format!(
                "unknown task phase: {other}"
            ))),
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Settled | Self::Failed | Self::Cancelled)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayPolicy {
    #[default]
    ReplaySafe,
    NonReplayable,
}

impl ReplayPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReplaySafe => "replay_safe",
            Self::NonReplayable => "non_replayable",
        }
    }

    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "replay_safe" => Ok(Self::ReplaySafe),
            "non_replayable" => Ok(Self::NonReplayable),
            other => Err(TelostateError::InvalidArgument(format!(
                "unknown replay policy: {other}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Task {
    pub task_id: String,
    pub dialogue_id: String,
    #[serde(default)]
    pub parent_task_id: Option<String>,
    #[serde(default)]
    pub submission_id: Option<String>,
    pub kind: String,
    #[serde(default)]
    pub actor_id: Option<String>,
    pub phase: TaskPhase,
    pub replay_policy: ReplayPolicy,
    pub attempt: u32,
    pub max_attempts: u32,
    #[serde(default)]
    pub external_session_id: Option<String>,
    #[serde(default)]
    pub workspace_commit: Option<String>,
    #[serde(default)]
    pub watchdog_deadline_ms: Option<i64>,
    pub intent: Value,
    #[serde(default)]
    pub outcome: Option<Value>,
    #[serde(default)]
    pub error_code: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BeginTaskRequest {
    #[serde(default, alias = "taskId")]
    pub task_id: Option<String>,
    #[serde(alias = "dialogueId")]
    pub dialogue_id: String,
    #[serde(default, alias = "parentTaskId")]
    pub parent_task_id: Option<String>,
    #[serde(default, alias = "submissionId")]
    pub submission_id: Option<String>,
    pub kind: String,
    #[serde(default, alias = "actorId")]
    pub actor_id: Option<String>,
    #[serde(default, alias = "initialPhase")]
    pub initial_phase: Option<TaskPhase>,
    #[serde(default, alias = "replayPolicy")]
    pub replay_policy: ReplayPolicy,
    #[serde(default, alias = "maxAttempts")]
    pub max_attempts: Option<u32>,
    #[serde(default, alias = "externalSessionId")]
    pub external_session_id: Option<String>,
    #[serde(default, alias = "workspaceCommit")]
    pub workspace_commit: Option<String>,
    #[serde(default, alias = "watchdogDeadlineMs")]
    pub watchdog_deadline_ms: Option<i64>,
    #[serde(default)]
    pub intent: Value,
    #[serde(default, alias = "createdAtMs")]
    pub created_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MarkTaskInFlightRequest {
    pub task_id: String,
    #[serde(default)]
    pub watchdog_deadline_ms: Option<i64>,
    #[serde(default)]
    pub updated_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BindTaskExternalSessionRequest {
    pub task_id: String,
    pub external_session_id: String,
    #[serde(default)]
    pub workspace_commit: Option<String>,
    #[serde(default)]
    pub updated_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SuspendTaskRequest {
    pub task_id: String,
    #[serde(default)]
    pub reason: Option<Value>,
    #[serde(default)]
    pub updated_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WakeTaskRequest {
    pub task_id: String,
    #[serde(default)]
    pub updated_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SettleTaskRequest {
    pub task_id: String,
    #[serde(default)]
    pub outcome: Option<Value>,
    #[serde(default)]
    pub workspace_commit: Option<String>,
    #[serde(default)]
    pub updated_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FailTaskRequest {
    pub task_id: String,
    pub error_code: String,
    #[serde(default)]
    pub outcome: Option<Value>,
    #[serde(default)]
    pub updated_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CancelTaskRequest {
    pub task_id: String,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub updated_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListTasksRequest {
    #[serde(default)]
    pub dialogue_id: Option<String>,
    #[serde(default)]
    pub parent_task_id: Option<String>,
    #[serde(default)]
    pub phases: Vec<TaskPhase>,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BootRecoveryReport {
    pub resumable: Vec<Task>,
    pub exhausted: Vec<Task>,
    pub in_doubt: Vec<Task>,
    pub suspended_count: usize,
}

// ============================================================================
// Primitive 5 — Document (Mutable State Projections + Compacted Deltas)
// ============================================================================

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Document {
    pub dialogue_id: String,
    pub doc_id: String,
    pub doc_kind: String,
    pub revision: u64,
    pub snapshot: Value,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DocumentDelta {
    pub dialogue_id: String,
    pub doc_id: String,
    pub revision: u64,
    pub delta: Value,
    pub created_at_ms: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PutDocumentRequest {
    #[serde(default, alias = "dialogueId")]
    pub dialogue_id: String,
    #[serde(alias = "docId")]
    pub doc_id: String,
    #[serde(alias = "docKind")]
    pub doc_kind: String,
    #[serde(default)]
    pub snapshot: Value,
    #[serde(default)]
    pub delta: Option<Value>,
    #[serde(default, alias = "expectedRevision")]
    pub expected_revision: Option<u64>,
    #[serde(default, alias = "updatedAtMs")]
    pub updated_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListDocumentsRequest {
    #[serde(default)]
    pub dialogue_id: Option<String>,
    #[serde(default)]
    pub doc_kind: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
}

// ============================================================================
// Canonical Append-Only JSONL Log Format
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum JsonlRecord {
    Dialogue {
        dialogue: Dialogue,
    },
    Append {
        entry: Entry,
        dialogue_updated_at_ms: i64,
        dialogue_revision: u64,
        advance_active_leaf: bool,
    },
    Patch {
        dialogue_id: String,
        entry_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        finalized: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        search_text: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "present_payload"
        )]
        payload: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        blobs: Option<Vec<BlobRef>>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "deserialize_double_option"
        )]
        workspace_commit: Option<Option<String>>,
        updated_at_ms: i64,
        dialogue_revision: u64,
    },
}

// ============================================================================
// Store Implementation for the 5 Dialogue Primitives
// ============================================================================

impl Store {
    // ------------------------------------------------------------------------
    // CAS Blobs
    // ------------------------------------------------------------------------

    pub fn put_blob(&self, bytes: &[u8], media_type: &str) -> Result<BlobRef> {
        self.put_blob_reader(bytes, media_type)
    }

    pub fn put_blob_reader<R: std::io::Read>(
        &self,
        reader: R,
        media_type: &str,
    ) -> Result<BlobRef> {
        require_non_empty("media_type", media_type)?;
        let blob = self.backend.put_blob_reader(reader)?;
        Ok(BlobRef {
            digest: blob.digest,
            size_bytes: blob.size_bytes,
            media_type: media_type.to_string(),
            role: None,
        })
    }

    pub fn get_blob(&self, digest: &str) -> Result<Vec<u8>> {
        self.backend.get_blob_bytes(digest)
    }

    // ------------------------------------------------------------------------
    // Primitive 1 — Dialogue
    // ------------------------------------------------------------------------

    pub fn create_dialogue(&mut self, req: CreateDialogueRequest) -> Result<Dialogue> {
        let now = req.created_at_ms.unwrap_or_else(now_unix_ms);
        let dialogue_id = if req.dialogue_id.trim().is_empty() {
            generate_id("dlg", now)
        } else {
            req.dialogue_id
        };
        let meta = req.meta.unwrap_or_else(default_empty_object);
        ensure_json_object("meta", &meta)?;
        let status = req.status.unwrap_or(DialogueStatus::Active);

        self.with_immediate_tx_and_backend(|tx, backend| {
            if let Some(existing) = read_dialogue(tx, &dialogue_id)? {
                return Err(TelostateError::RevisionConflict {
                    resource: format!("dialogue:{dialogue_id}"),
                    expected: 0,
                    actual: existing.revision,
                });
            }
            let dialogue = Dialogue {
                dialogue_id,
                title: req.title,
                status,
                active_leaf_id: None,
                telos_id: req.telos_id,
                revision: 1,
                created_at_ms: now,
                updated_at_ms: now,
                meta,
            };
            let line = serde_json::to_string(&JsonlRecord::Dialogue {
                dialogue: dialogue.clone(),
            })?;
            backend.queue_append(tx, &dialogue.dialogue_id, dialogue.revision, &[line])?;
            upsert_dialogue_row(tx, &dialogue)?;
            Ok(dialogue)
        })
    }

    pub fn upsert_dialogue(&mut self, req: CreateDialogueRequest) -> Result<Dialogue> {
        require_non_empty("dialogue_id", &req.dialogue_id)?;
        let incoming_meta = req.meta;
        if let Some(ref m) = incoming_meta {
            ensure_json_object("meta", m)?;
        }
        let now = req.created_at_ms.unwrap_or_else(now_unix_ms);

        self.with_immediate_tx_and_backend(|tx, backend| {
            let dialogue = if let Some(mut existing) = read_dialogue(tx, &req.dialogue_id)? {
                existing.title = req.title;
                if let Some(status) = req.status {
                    existing.status = status;
                }
                if req.telos_id.is_some() {
                    existing.telos_id = req.telos_id;
                }
                if let Some(m) = incoming_meta {
                    merge_json_object(&mut existing.meta, m)?;
                }
                existing.revision += 1;
                existing.updated_at_ms = now;
                existing
            } else {
                Dialogue {
                    dialogue_id: req.dialogue_id,
                    title: req.title,
                    status: req.status.unwrap_or(DialogueStatus::Active),
                    active_leaf_id: None,
                    telos_id: req.telos_id,
                    revision: 1,
                    created_at_ms: now,
                    updated_at_ms: now,
                    meta: incoming_meta.unwrap_or_else(default_empty_object),
                }
            };
            let line = serde_json::to_string(&JsonlRecord::Dialogue {
                dialogue: dialogue.clone(),
            })?;
            backend.queue_append(tx, &dialogue.dialogue_id, dialogue.revision, &[line])?;
            upsert_dialogue_row(tx, &dialogue)?;
            Ok(dialogue)
        })
    }

    pub fn get_dialogue(&self, dialogue_id: &str) -> Result<Dialogue> {
        read_dialogue(&self.conn, dialogue_id)?
            .ok_or_else(|| TelostateError::NotFound(format!("dialogue {dialogue_id}")))
    }

    pub fn list_dialogues(&self, req: ListDialoguesRequest) -> Result<Vec<Dialogue>> {
        let mut sql = String::from(
            "SELECT dialogue_id, title, status, active_leaf_id, telos_id, revision, created_at_ms, updated_at_ms, meta_json
             FROM telostate_dialogues WHERE 1=1",
        );
        let mut args: Vec<SqlValue> = Vec::new();
        if let Some(status) = req.status {
            sql.push_str(" AND status = ?");
            args.push(SqlValue::Text(status.as_str().into()));
        } else if !req.include_archived {
            sql.push_str(" AND status != 'archived'");
        }
        if let Some(ref telos_id) = req.telos_id {
            sql.push_str(" AND telos_id = ?");
            args.push(SqlValue::Text(telos_id.clone()));
        }
        sql.push_str(" ORDER BY updated_at_ms DESC, dialogue_id DESC");

        let has_meta_filter = req
            .meta_filter
            .as_ref()
            .is_some_and(|filter| !filter.is_empty());
        if !has_meta_filter {
            if let Some(limit) = req.limit {
                sql.push_str(" LIMIT ?");
                args.push(SqlValue::Integer(page_value(limit)?));
                if let Some(offset) = req.offset {
                    sql.push_str(" OFFSET ?");
                    args.push(SqlValue::Integer(page_value(offset)?));
                }
            } else if let Some(offset) = req.offset {
                sql.push_str(" LIMIT -1 OFFSET ?");
                args.push(SqlValue::Integer(page_value(offset)?));
            }
        }

        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(args), row_to_dialogue_raw)?;
        let mut dialogues = Vec::new();
        for item in rows {
            let dlg = parse_dialogue_raw(item?)?;
            if let Some(ref filter) = req.meta_filter
                && !meta_matches(&dlg.meta, filter)
            {
                continue;
            }
            dialogues.push(dlg);
        }

        if has_meta_filter {
            let offset = req.offset.unwrap_or(0);
            let iter = dialogues.into_iter().skip(offset);
            dialogues = match req.limit {
                Some(limit) => iter.take(limit).collect(),
                None => iter.collect(),
            };
        }
        Ok(dialogues)
    }

    pub fn patch_dialogue(&mut self, req: PatchDialogueRequest) -> Result<Dialogue> {
        require_non_empty("dialogue_id", &req.dialogue_id)?;
        if req.meta_merge.is_some() && req.meta_replace.is_some() {
            return Err(TelostateError::InvalidArgument(
                "specify either meta_merge or meta_replace, not both".into(),
            ));
        }
        if let Some(ref m) = req.meta_merge {
            ensure_json_object("meta_merge", m)?;
        }
        if let Some(ref m) = req.meta_replace {
            ensure_json_object("meta_replace", m)?;
        }
        let now = req.updated_at_ms.unwrap_or_else(now_unix_ms);

        self.with_immediate_tx_and_backend(|tx, backend| {
            let mut dlg = read_dialogue(tx, &req.dialogue_id)?
                .ok_or_else(|| TelostateError::NotFound(format!("dialogue {}", req.dialogue_id)))?;
            if let Some(expected) = req.expected_revision
                && dlg.revision != expected
            {
                return Err(TelostateError::RevisionConflict {
                    resource: format!("dialogue:{}", dlg.dialogue_id),
                    expected,
                    actual: dlg.revision,
                });
            }
            if let Some(title) = req.title {
                dlg.title = title;
            }
            if let Some(status) = req.status {
                dlg.status = status;
            }
            if let Some(active_leaf_opt) = req.active_leaf_id {
                if let Some(ref leaf_id) = active_leaf_opt {
                    verify_entry_in_dialogue(tx, &dlg.dialogue_id, leaf_id)?;
                }
                dlg.active_leaf_id = active_leaf_opt;
            }
            if let Some(telos_opt) = req.telos_id {
                dlg.telos_id = telos_opt;
            }
            if let Some(replace) = req.meta_replace {
                dlg.meta = replace;
            } else if let Some(merge) = req.meta_merge {
                merge_json_object(&mut dlg.meta, merge)?;
            }
            dlg.revision += 1;
            dlg.updated_at_ms = now;

            let line = serde_json::to_string(&JsonlRecord::Dialogue {
                dialogue: dlg.clone(),
            })?;
            backend.queue_append(tx, &dlg.dialogue_id, dlg.revision, &[line])?;
            upsert_dialogue_row(tx, &dlg)?;
            Ok(dlg)
        })
    }

    pub fn delete_dialogue(&mut self, dialogue_id: &str) -> Result<bool> {
        require_non_empty("dialogue_id", dialogue_id)?;
        self.with_immediate_tx_and_backend(|tx, backend| {
            tx.execute(
                "DELETE FROM schema_projections WHERE dialogue_id = ?1",
                [dialogue_id],
            )?;
            tx.execute(
                "DELETE FROM telostate_entries_fts WHERE dialogue_id = ?1",
                params![dialogue_id],
            )?;
            tx.execute(
                "DELETE FROM telostate_documents WHERE dialogue_id = ?1",
                params![dialogue_id],
            )?;
            let deleted = tx.execute(
                "DELETE FROM telostate_dialogues WHERE dialogue_id = ?1",
                params![dialogue_id],
            )?;
            if deleted > 0 {
                backend.queue_delete(tx, dialogue_id)?;
            }
            Ok(deleted > 0)
        })
    }

    // ------------------------------------------------------------------------
    // Primitive 2 — Entry + Branching + Search + JSONL Recovery
    // ------------------------------------------------------------------------

    pub fn append_entry(&mut self, req: AppendEntryRequest) -> Result<Entry> {
        require_non_empty("dialogue_id", &req.dialogue_id)?;
        require_non_empty("kind", &req.kind)?;
        let now = req.created_at_ms.unwrap_or_else(now_unix_ms);
        let use_active_leaf = req.use_active_leaf_as_parent.unwrap_or(true);
        let advance_leaf = req.advance_active_leaf.unwrap_or(true);

        let raw_payload = req.payload;
        self.with_immediate_tx_and_backend(|tx, backend| {
            let mut dlg = read_dialogue(tx, &req.dialogue_id)?
                .ok_or_else(|| TelostateError::NotFound(format!("dialogue {}", req.dialogue_id)))?;

            let entry_id = match req.entry_id {
                Some(id) => {
                    require_non_empty("entry_id", &id)?;
                    if read_stored_entry(tx, &id)?.is_some() {
                        return Err(TelostateError::RevisionConflict {
                            resource: format!("entry:{id}"),
                            expected: 0,
                            actual: 1,
                        });
                    }
                    id
                }
                None => generate_id("ent", now),
            };

            let parent_id = match req.parent_id {
                Some(pid) => {
                    verify_entry_in_dialogue(tx, &req.dialogue_id, &pid)?;
                    Some(pid)
                }
                None if use_active_leaf => dlg.active_leaf_id.clone(),
                None => None,
            };

            let next_seq: u64 = tx.query_row(
                "SELECT COALESCE(MAX(seq), 0) + 1 FROM telostate_entries WHERE dialogue_id = ?1",
                params![&req.dialogue_id],
                |row| row.get(0),
            )?;

            schema::validate_and_project(
                tx,
                "entry",
                &req.kind,
                &req.dialogue_id,
                &entry_id,
                &raw_payload,
            )?;
            let (stored_payload, stored_blobs) =
                prepare_payload_for_storage(backend, &raw_payload, req.blobs)?;

            let stored_entry = Entry {
                entry_id: entry_id.clone(),
                dialogue_id: req.dialogue_id.clone(),
                seq: next_seq,
                parent_id,
                kind: req.kind,
                actor_id: req.actor_id,
                causation_id: req.causation_id,
                correlation_id: req.correlation_id,
                workspace_commit: req.workspace_commit,
                finalized: req.finalized,
                created_at_ms: now,
                search_text: req.search_text,
                payload: stored_payload,
                blobs: stored_blobs,
            };

            dlg.revision += 1;
            dlg.updated_at_ms = now;
            if advance_leaf {
                dlg.active_leaf_id = Some(entry_id);
            }

            let line = serde_json::to_string(&JsonlRecord::Append {
                entry: stored_entry.clone(),
                dialogue_updated_at_ms: dlg.updated_at_ms,
                dialogue_revision: dlg.revision,
                advance_active_leaf: advance_leaf,
            })?;
            backend.queue_append(tx, &dlg.dialogue_id, dlg.revision, &[line])?;

            insert_entry_row(tx, &stored_entry)?;
            upsert_entry_fts(tx, &stored_entry)?;
            upsert_dialogue_row(tx, &dlg)?;

            let mut hydrated = stored_entry;
            hydrated.payload = raw_payload;
            Ok(hydrated)
        })
    }

    pub fn update_entry(&mut self, req: UpdateEntryRequest) -> Result<Entry> {
        require_non_empty("dialogue_id", &req.dialogue_id)?;
        require_non_empty("entry_id", &req.entry_id)?;
        let now = req.updated_at_ms.unwrap_or_else(now_unix_ms);

        self.with_immediate_tx_and_backend(|tx, backend| {
            let mut dlg = read_dialogue(tx, &req.dialogue_id)?
                .ok_or_else(|| TelostateError::NotFound(format!("dialogue {}", req.dialogue_id)))?;
            let mut entry = read_stored_entry(tx, &req.entry_id)?
                .ok_or_else(|| TelostateError::NotFound(format!("entry {}", req.entry_id)))?;
            if entry.dialogue_id != req.dialogue_id {
                return Err(TelostateError::NotFound(format!(
                    "entry {} in dialogue {}",
                    req.entry_id, req.dialogue_id
                )));
            }

            if let Some(finalized) = req.finalized {
                entry.finalized = finalized;
            }
            if let Some(ref search_text) = req.search_text {
                entry.search_text = search_text.clone();
            }
            if let Some(ref wc_opt) = req.workspace_commit {
                entry.workspace_commit = wc_opt.clone();
            }

            let mut patched_payload = None;
            let mut patched_blobs = None;
            if let Some(new_payload) = req.payload {
                schema::validate_and_project(
                    tx,
                    "entry",
                    &entry.kind,
                    &entry.dialogue_id,
                    &entry.entry_id,
                    &new_payload,
                )?;
                let base_blobs = req.blobs.unwrap_or_else(|| entry.blobs.clone());
                let (stored_payload, stored_blobs) =
                    prepare_payload_for_storage(backend, &new_payload, base_blobs)?;
                entry.payload = stored_payload.clone();
                entry.blobs = stored_blobs.clone();
                patched_payload = Some(stored_payload);
                patched_blobs = Some(stored_blobs);
            } else if let Some(new_blobs) = req.blobs {
                let existing_sys: Vec<BlobRef> = entry
                    .blobs
                    .iter()
                    .filter(|b| b.role.as_deref() == Some(SYSTEM_PAYLOAD_ROLE))
                    .cloned()
                    .collect();
                let mut merged: Vec<BlobRef> = new_blobs
                    .into_iter()
                    .filter(|b| b.role.as_deref() != Some(SYSTEM_PAYLOAD_ROLE))
                    .collect();
                merged.extend(existing_sys);
                entry.blobs = merged.clone();
                patched_blobs = Some(merged);
            }

            dlg.revision += 1;
            dlg.updated_at_ms = now;

            let line = serde_json::to_string(&JsonlRecord::Patch {
                dialogue_id: req.dialogue_id,
                entry_id: req.entry_id,
                finalized: req.finalized,
                search_text: req.search_text,
                payload: patched_payload,
                blobs: patched_blobs,
                workspace_commit: req.workspace_commit,
                updated_at_ms: now,
                dialogue_revision: dlg.revision,
            })?;
            backend.queue_append(tx, &dlg.dialogue_id, dlg.revision, &[line])?;

            insert_entry_row(tx, &entry)?;
            upsert_entry_fts(tx, &entry)?;
            upsert_dialogue_row(tx, &dlg)?;

            rehydrate_entry(backend, entry)
        })
    }

    pub fn finalize_entry(&mut self, mut req: UpdateEntryRequest) -> Result<Entry> {
        req.finalized = Some(true);
        self.update_entry(req)
    }

    pub fn get_entry(&self, entry_id: &str) -> Result<Entry> {
        let entry = read_stored_entry(&self.conn, entry_id)?
            .ok_or_else(|| TelostateError::NotFound(format!("entry {entry_id}")))?;
        rehydrate_entry(&self.backend, entry)
    }

    pub fn list_entries(&self, req: ListEntriesRequest) -> Result<Vec<Entry>> {
        require_non_empty("dialogue_id", &req.dialogue_id)?;
        let dlg = self.get_dialogue(&req.dialogue_id)?;

        let target_leaf = match req.leaf_id {
            Some(leaf) => Some(leaf),
            None if req.active_branch_only => dlg.active_leaf_id.clone(),
            None => None,
        };

        let mut stored = if let Some(leaf) = target_leaf {
            resolve_lineage(&self.conn, &req.dialogue_id, &leaf)?
        } else if req.active_branch_only {
            Vec::new()
        } else {
            load_all_entries_for_dialogue(&self.conn, &req.dialogue_id)?
        };

        if let Some(after) = req.after_seq {
            stored.retain(|e| e.seq > after);
        }
        if let Some(before) = req.before_seq {
            stored.retain(|e| e.seq < before);
        }
        if let Some(limit) = req.limit {
            if req.before_seq.is_some() && req.after_seq.is_none() {
                let len = stored.len();
                if len > limit {
                    stored = stored.split_off(len - limit);
                }
            } else {
                stored.truncate(limit);
            }
        }

        stored
            .into_iter()
            .map(|entry| rehydrate_entry(&self.backend, entry))
            .collect()
    }

    pub fn checkout_leaf(
        &mut self,
        dialogue_id: &str,
        leaf_id: Option<String>,
    ) -> Result<Dialogue> {
        self.checkout_leaf_at(CheckoutLeafRequest {
            dialogue_id: dialogue_id.to_string(),
            leaf_id,
            updated_at_ms: None,
        })
    }

    pub fn checkout_leaf_at(&mut self, req: CheckoutLeafRequest) -> Result<Dialogue> {
        require_non_empty("dialogue_id", &req.dialogue_id)?;
        let now = req.updated_at_ms.unwrap_or_else(now_unix_ms);

        self.with_immediate_tx_and_backend(|tx, backend| {
            let mut dlg = read_dialogue(tx, &req.dialogue_id)?
                .ok_or_else(|| TelostateError::NotFound(format!("dialogue {}", req.dialogue_id)))?;
            if let Some(ref leaf) = req.leaf_id {
                verify_entry_in_dialogue(tx, &req.dialogue_id, leaf)?;
            }
            dlg.active_leaf_id = req.leaf_id;
            dlg.revision += 1;
            dlg.updated_at_ms = now;

            let line = serde_json::to_string(&JsonlRecord::Dialogue {
                dialogue: dlg.clone(),
            })?;
            backend.queue_append(tx, &dlg.dialogue_id, dlg.revision, &[line])?;
            upsert_dialogue_row(tx, &dlg)?;
            Ok(dlg)
        })
    }

    pub fn fork_dialogue(&mut self, req: ForkDialogueRequest) -> Result<ForkDialogueResult> {
        require_non_empty("source_dialogue_id", &req.source_dialogue_id)?;
        let now = req.created_at_ms.unwrap_or_else(now_unix_ms);
        let new_dialogue_id = if req.new_dialogue_id.trim().is_empty() {
            generate_id("dlg", now)
        } else {
            req.new_dialogue_id
        };
        if req.source_dialogue_id == new_dialogue_id {
            return Err(TelostateError::InvalidArgument(
                "new_dialogue_id must differ from source_dialogue_id".into(),
            ));
        }
        if let Some(ref m) = req.meta {
            ensure_json_object("meta", m)?;
        }

        self.with_immediate_tx_and_backend(|tx, backend| {
            let source = read_dialogue(tx, &req.source_dialogue_id)?.ok_or_else(|| {
                TelostateError::NotFound(format!("dialogue {}", req.source_dialogue_id))
            })?;
            if let Some(existing) = read_dialogue(tx, &new_dialogue_id)? {
                return Err(TelostateError::RevisionConflict {
                    resource: format!("dialogue:{new_dialogue_id}"),
                    expected: 0,
                    actual: existing.revision,
                });
            }

            let target_leaf = req.at_entry_id.or(source.active_leaf_id.clone());
            let ancestry = match target_leaf {
                Some(ref leaf_id) => resolve_lineage(tx, &req.source_dialogue_id, leaf_id)?,
                None => Vec::new(),
            };

            let mut new_dlg = Dialogue {
                dialogue_id: new_dialogue_id.clone(),
                title: req.title.unwrap_or_else(|| source.title.clone()),
                status: DialogueStatus::Active,
                active_leaf_id: None,
                telos_id: req.telos_id.or(source.telos_id.clone()),
                revision: 1,
                created_at_ms: now,
                updated_at_ms: now,
                meta: req.meta.unwrap_or_else(|| source.meta.clone()),
            };

            let mut lines = Vec::with_capacity(ancestry.len() + 1);
            lines.push(serde_json::to_string(&JsonlRecord::Dialogue {
                dialogue: new_dlg.clone(),
            })?);

            let mut id_map: BTreeMap<String, String> = BTreeMap::new();
            let mut copied = Vec::with_capacity(ancestry.len());
            for (idx, old_entry) in ancestry.into_iter().enumerate() {
                let seq = u64::try_from(idx + 1)
                    .map_err(|_| TelostateError::InvalidArgument("lineage too long".into()))?;
                let new_entry_id = format!("{new_dialogue_id}:{seq}");
                let new_parent = old_entry
                    .parent_id
                    .as_ref()
                    .and_then(|old_p| id_map.get(old_p).cloned());
                id_map.insert(old_entry.entry_id.clone(), new_entry_id.clone());

                // Share stored payload stubs and CAS BlobRefs zero-copy.
                let new_entry = Entry {
                    entry_id: new_entry_id.clone(),
                    dialogue_id: new_dialogue_id.clone(),
                    seq,
                    parent_id: new_parent,
                    kind: old_entry.kind,
                    actor_id: old_entry.actor_id,
                    causation_id: old_entry.causation_id,
                    correlation_id: old_entry.correlation_id,
                    workspace_commit: old_entry.workspace_commit,
                    finalized: old_entry.finalized,
                    created_at_ms: old_entry.created_at_ms,
                    search_text: old_entry.search_text,
                    payload: old_entry.payload,
                    blobs: old_entry.blobs,
                };

                new_dlg.revision += 1;
                new_dlg.active_leaf_id = Some(new_entry_id);
                lines.push(serde_json::to_string(&JsonlRecord::Append {
                    entry: new_entry.clone(),
                    dialogue_updated_at_ms: now,
                    dialogue_revision: new_dlg.revision,
                    advance_active_leaf: true,
                })?);
                project_stored_entry(tx, backend, &new_entry)?;
                copied.push(new_entry);
            }

            backend.queue_append(tx, &new_dlg.dialogue_id, new_dlg.revision, &lines)?;
            upsert_dialogue_row(tx, &new_dlg)?;
            for entry in &copied {
                insert_entry_row(tx, entry)?;
                upsert_entry_fts(tx, entry)?;
            }

            Ok(ForkDialogueResult {
                dialogue: new_dlg,
                copied_entries: copied.len(),
            })
        })
    }

    pub fn search_entries(&self, req: SearchEntriesRequest) -> Result<Vec<Entry>> {
        let query = req.query.trim();
        if query.is_empty() {
            return Ok(Vec::new());
        }
        let limit = page_value(req.limit.unwrap_or(20).max(1))?;

        let raw_entries = match run_fts_search(&self.conn, query, req.dialogue_id.as_deref(), limit)
        {
            Ok(rows) => rows,
            Err(TelostateError::Storage(_)) => {
                let escaped = escape_fts_query(query);
                if escaped.is_empty() {
                    return Ok(Vec::new());
                }
                run_fts_search(&self.conn, &escaped, req.dialogue_id.as_deref(), limit)?
            }
            Err(e) => return Err(e),
        };

        raw_entries
            .into_iter()
            .map(|entry| rehydrate_entry(&self.backend, entry))
            .collect()
    }

    pub fn reconcile_jsonl_index(&mut self) -> Result<RebuildReport> {
        self.replay_jsonl_sources(false)
    }

    pub fn rebuild_index_from_jsonl(&mut self) -> Result<RebuildReport> {
        self.replay_jsonl_sources(true)
    }

    fn replay_jsonl_sources(&mut self, full_rebuild: bool) -> Result<RebuildReport> {
        let report = self.with_immediate_tx_and_backend(|tx, backend| {
            let mut report = RebuildReport::default();
            let restored = schema::restore_schemas(tx, backend)?;
            if restored || full_rebuild {
                tx.execute("DELETE FROM schema_projections", [])?;
            }

            for source in backend.list_jsonl_sources()? {
                report.files_scanned += 1;
                let parsed = parse_jsonl_source(tx, &source)?;
                report.truncated_torn_lines += parsed.truncated_torn_lines;
                let Some(file_state) = parsed.state else { continue };
                let dlg_id = &file_state.dialogue.dialogue_id;
                let mut ordered: Vec<&Entry> = file_state.entries.values().collect();
                ordered.sort_by_key(|e| e.seq);
                if let Some(current) = read_dialogue(tx, dlg_id)? {
                    if current.revision > file_state.dialogue.revision {
                        continue;
                    }
                    if !full_rebuild && current == file_state.dialogue &&
                        load_all_entries_for_dialogue(tx, dlg_id)?.iter().eq(ordered.iter().copied()) {
                        continue;
                    }
                }
                upsert_dialogue_row(tx, &file_state.dialogue)?;
                if !restored && !full_rebuild {
                    tx.execute("DELETE FROM schema_projections WHERE target_kind = 'entry' AND dialogue_id = ?1", [dlg_id])?;
                }
                tx.execute(
                    "DELETE FROM telostate_entries_fts WHERE dialogue_id = ?1",
                    params![dlg_id],
                )?;
                tx.execute(
                    "DELETE FROM telostate_entries WHERE dialogue_id = ?1",
                    params![dlg_id],
                )?;

                for entry in ordered {
                    if read_stored_entry(tx, &entry.entry_id)?.is_some() {
                        return Err(inconsistent_log(dlg_id));
                    }
                    insert_entry_row(tx, entry)?;
                    upsert_entry_fts(tx, entry)?;
                    if !restored && !full_rebuild {
                        project_stored_entry(tx, backend, entry)?;
                    }
                    report.entries_rebuilt += 1;
                }
                report.dialogues_rebuilt += 1;
                report.patches_applied += file_state.patches_applied;
            }

            for spec in schema::read_specs(tx)? {
                if restored || full_rebuild || matches!(spec.target, SchemaTarget::DocumentNamespace(_)) {
                    if !restored && !full_rebuild {
                        tx.execute("DELETE FROM schema_projections WHERE schema_id = ?1", [&spec.schema_id])?;
                    }
                    backfill_schema(tx, backend, &spec)?;
                }
            }
            Ok(report)
        })?;
        self.sync_schema_mirror()?;
        Ok(report)
    }

    // ------------------------------------------------------------------------
    // Primitive 3 — Submission (Idempotent Inbound Inbox)
    // ------------------------------------------------------------------------

    pub fn enqueue_submission(&mut self, req: EnqueueSubmissionRequest) -> Result<Submission> {
        require_non_empty("dialogue_id", &req.dialogue_id)?;
        require_non_empty("idempotency_key", &req.idempotency_key)?;
        require_non_empty("kind", &req.kind)?;
        let now = req.created_at_ms.unwrap_or_else(now_unix_ms);

        self.with_immediate_tx(|tx| {
            if read_dialogue(tx, &req.dialogue_id)?.is_none() {
                return Err(TelostateError::NotFound(format!(
                    "dialogue {}",
                    req.dialogue_id
                )));
            }

            if let Some(existing) =
                read_submission_by_idempotency(tx, &req.dialogue_id, &req.idempotency_key)?
            {
                return Ok(existing);
            }

            let submission_id = match req.submission_id {
                Some(id) => {
                    require_non_empty("submission_id", &id)?;
                    id
                }
                None => generate_id("sub", now),
            };

            let sub = Submission {
                submission_id,
                dialogue_id: req.dialogue_id,
                idempotency_key: req.idempotency_key,
                actor_id: req.actor_id,
                kind: req.kind,
                status: SubmissionStatus::Queued,
                placed_entry_id: None,
                payload: req.payload,
                created_at_ms: now,
                updated_at_ms: now,
            };

            let payload_json = serde_json::to_string(&sub.payload)?;
            tx.execute(
                "INSERT INTO telostate_submissions (
                    submission_id, dialogue_id, idempotency_key, actor_id, kind,
                    status, placed_entry_id, payload_json, created_at_ms, updated_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                params![
                    sub.submission_id,
                    sub.dialogue_id,
                    sub.idempotency_key,
                    sub.actor_id,
                    sub.kind,
                    sub.status.as_str(),
                    sub.placed_entry_id,
                    payload_json,
                    sub.created_at_ms,
                    sub.updated_at_ms,
                ],
            )?;
            Ok(sub)
        })
    }

    pub fn update_submission_status(
        &mut self,
        req: UpdateSubmissionStatusRequest,
    ) -> Result<Submission> {
        require_non_empty("submission_id", &req.submission_id)?;
        let now = req.updated_at_ms.unwrap_or_else(now_unix_ms);

        self.with_immediate_tx(|tx| {
            let mut sub = read_submission(tx, &req.submission_id)?.ok_or_else(|| {
                TelostateError::NotFound(format!("submission {}", req.submission_id))
            })?;
            sub.status = req.status;
            if let Some(placed_opt) = req.placed_entry_id {
                sub.placed_entry_id = placed_opt;
            }
            sub.updated_at_ms = now;

            tx.execute(
                "UPDATE telostate_submissions
                 SET status = ?2, placed_entry_id = ?3, updated_at_ms = ?4
                 WHERE submission_id = ?1",
                params![
                    sub.submission_id,
                    sub.status.as_str(),
                    sub.placed_entry_id,
                    sub.updated_at_ms,
                ],
            )?;
            Ok(sub)
        })
    }

    pub fn get_submission(&self, submission_id: &str) -> Result<Submission> {
        read_submission(&self.conn, submission_id)?
            .ok_or_else(|| TelostateError::NotFound(format!("submission {submission_id}")))
    }

    pub fn list_submissions(&self, req: ListSubmissionsRequest) -> Result<Vec<Submission>> {
        let mut sql = String::from(
            "SELECT submission_id, dialogue_id, idempotency_key, actor_id, kind,
                    status, placed_entry_id, payload_json, created_at_ms, updated_at_ms
             FROM telostate_submissions WHERE 1=1",
        );
        let mut args: Vec<SqlValue> = Vec::new();
        if let Some(dialogue_id) = req.dialogue_id {
            sql.push_str(" AND dialogue_id = ?");
            args.push(SqlValue::Text(dialogue_id));
        }
        if let Some(status) = req.status {
            sql.push_str(" AND status = ?");
            args.push(SqlValue::Text(status.as_str().into()));
        }
        sql.push_str(" ORDER BY created_at_ms ASC, submission_id ASC");
        if let Some(limit) = req.limit {
            sql.push_str(" LIMIT ?");
            args.push(SqlValue::Integer(page_value(limit)?));
        }

        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(args), row_to_submission_raw)?;
        let mut out = Vec::new();
        for item in rows {
            out.push(parse_submission_raw(item?)?);
        }
        Ok(out)
    }

    // ------------------------------------------------------------------------
    // Primitive 4 — Task (Effect-Sandwich Checkpoint & Crash Auto-Resume)
    // ------------------------------------------------------------------------

    pub fn begin_task(&mut self, req: BeginTaskRequest) -> Result<Task> {
        require_non_empty("dialogue_id", &req.dialogue_id)?;
        require_non_empty("kind", &req.kind)?;
        let initial_phase = req.initial_phase.unwrap_or(TaskPhase::Pending);
        if !matches!(initial_phase, TaskPhase::Pending | TaskPhase::InFlight) {
            return Err(TelostateError::InvalidArgument(format!(
                "begin_task initial_phase must be pending or in_flight, got {}",
                initial_phase.as_str()
            )));
        }
        let max_attempts = req.max_attempts.unwrap_or(3).max(1);
        let attempt = if initial_phase == TaskPhase::InFlight {
            1
        } else {
            0
        };
        let now = req.created_at_ms.unwrap_or_else(now_unix_ms);

        self.with_immediate_tx(|tx| {
            if read_dialogue(tx, &req.dialogue_id)?.is_none() {
                return Err(TelostateError::NotFound(format!(
                    "dialogue {}",
                    req.dialogue_id
                )));
            }
            let task_id = match req.task_id {
                Some(id) => {
                    require_non_empty("task_id", &id)?;
                    id
                }
                None => generate_id("tsk", now),
            };

            let task = Task {
                task_id,
                dialogue_id: req.dialogue_id,
                parent_task_id: req.parent_task_id,
                submission_id: req.submission_id,
                kind: req.kind,
                actor_id: req.actor_id,
                phase: initial_phase,
                replay_policy: req.replay_policy,
                attempt,
                max_attempts,
                external_session_id: req.external_session_id,
                workspace_commit: req.workspace_commit,
                watchdog_deadline_ms: req.watchdog_deadline_ms,
                intent: req.intent,
                outcome: None,
                error_code: None,
                created_at_ms: now,
                updated_at_ms: now,
            };
            insert_task_row(tx, &task)?;
            Ok(task)
        })
    }

    pub fn mark_task_in_flight(&mut self, req: MarkTaskInFlightRequest) -> Result<Task> {
        require_non_empty("task_id", &req.task_id)?;
        let now = req.updated_at_ms.unwrap_or_else(now_unix_ms);

        self.with_immediate_tx(|tx| {
            let mut task = read_task(tx, &req.task_id)?
                .ok_or_else(|| TelostateError::NotFound(format!("task {}", req.task_id)))?;
            if !matches!(task.phase, TaskPhase::Pending | TaskPhase::InFlight) {
                return Err(TelostateError::InvalidStateTransition {
                    resource: format!("task:{}", task.task_id),
                    from: task.phase.as_str().into(),
                    to: TaskPhase::InFlight.as_str().into(),
                });
            }
            task.phase = TaskPhase::InFlight;
            task.attempt = task.attempt.max(1);
            if req.watchdog_deadline_ms.is_some() {
                task.watchdog_deadline_ms = req.watchdog_deadline_ms;
            }
            task.updated_at_ms = now;
            update_task_row(tx, &task)?;
            Ok(task)
        })
    }

    pub fn bind_task_external_session(
        &mut self,
        req: BindTaskExternalSessionRequest,
    ) -> Result<Task> {
        require_non_empty("task_id", &req.task_id)?;
        require_non_empty("external_session_id", &req.external_session_id)?;
        let now = req.updated_at_ms.unwrap_or_else(now_unix_ms);

        self.with_immediate_tx(|tx| {
            let mut task = read_task(tx, &req.task_id)?
                .ok_or_else(|| TelostateError::NotFound(format!("task {}", req.task_id)))?;
            task.external_session_id = Some(req.external_session_id);
            if req.workspace_commit.is_some() {
                task.workspace_commit = req.workspace_commit;
            }
            task.updated_at_ms = now;
            update_task_row(tx, &task)?;
            Ok(task)
        })
    }

    pub fn suspend_task(&mut self, req: SuspendTaskRequest) -> Result<Task> {
        require_non_empty("task_id", &req.task_id)?;
        let now = req.updated_at_ms.unwrap_or_else(now_unix_ms);

        self.with_immediate_tx(|tx| {
            let mut task = read_task(tx, &req.task_id)?
                .ok_or_else(|| TelostateError::NotFound(format!("task {}", req.task_id)))?;
            if !matches!(task.phase, TaskPhase::Pending | TaskPhase::InFlight) {
                return Err(TelostateError::InvalidStateTransition {
                    resource: format!("task:{}", task.task_id),
                    from: task.phase.as_str().into(),
                    to: TaskPhase::Suspended.as_str().into(),
                });
            }
            task.phase = TaskPhase::Suspended;
            task.watchdog_deadline_ms = None;
            if req.reason.is_some() {
                task.outcome = req.reason;
            }
            task.updated_at_ms = now;
            update_task_row(tx, &task)?;
            Ok(task)
        })
    }

    pub fn wake_task(&mut self, req: WakeTaskRequest) -> Result<Task> {
        require_non_empty("task_id", &req.task_id)?;
        let now = req.updated_at_ms.unwrap_or_else(now_unix_ms);

        self.with_immediate_tx(|tx| {
            let mut task = read_task(tx, &req.task_id)?
                .ok_or_else(|| TelostateError::NotFound(format!("task {}", req.task_id)))?;
            if task.phase != TaskPhase::Suspended {
                return Err(TelostateError::InvalidStateTransition {
                    resource: format!("task:{}", task.task_id),
                    from: task.phase.as_str().into(),
                    to: TaskPhase::Pending.as_str().into(),
                });
            }
            task.phase = TaskPhase::Pending;
            task.updated_at_ms = now;
            update_task_row(tx, &task)?;
            Ok(task)
        })
    }

    pub fn settle_task(&mut self, req: SettleTaskRequest) -> Result<Task> {
        require_non_empty("task_id", &req.task_id)?;
        let now = req.updated_at_ms.unwrap_or_else(now_unix_ms);

        self.with_immediate_tx(|tx| {
            let mut task = read_task(tx, &req.task_id)?
                .ok_or_else(|| TelostateError::NotFound(format!("task {}", req.task_id)))?;
            if task.phase.is_terminal() {
                return Err(TelostateError::InvalidStateTransition {
                    resource: format!("task:{}", task.task_id),
                    from: task.phase.as_str().into(),
                    to: TaskPhase::Settled.as_str().into(),
                });
            }
            task.phase = TaskPhase::Settled;
            task.outcome = req.outcome;
            task.error_code = None;
            task.watchdog_deadline_ms = None;
            if req.workspace_commit.is_some() {
                task.workspace_commit = req.workspace_commit;
            }
            task.updated_at_ms = now;
            update_task_row(tx, &task)?;
            Ok(task)
        })
    }

    pub fn fail_task(&mut self, req: FailTaskRequest) -> Result<Task> {
        require_non_empty("task_id", &req.task_id)?;
        require_non_empty("error_code", &req.error_code)?;
        let now = req.updated_at_ms.unwrap_or_else(now_unix_ms);

        self.with_immediate_tx(|tx| {
            let mut task = read_task(tx, &req.task_id)?
                .ok_or_else(|| TelostateError::NotFound(format!("task {}", req.task_id)))?;
            if task.phase.is_terminal() {
                return Err(TelostateError::InvalidStateTransition {
                    resource: format!("task:{}", task.task_id),
                    from: task.phase.as_str().into(),
                    to: TaskPhase::Failed.as_str().into(),
                });
            }
            task.phase = TaskPhase::Failed;
            task.error_code = Some(req.error_code);
            if req.outcome.is_some() {
                task.outcome = req.outcome;
            }
            task.watchdog_deadline_ms = None;
            task.updated_at_ms = now;
            update_task_row(tx, &task)?;
            Ok(task)
        })
    }

    pub fn cancel_task(&mut self, req: CancelTaskRequest) -> Result<Task> {
        require_non_empty("task_id", &req.task_id)?;
        let now = req.updated_at_ms.unwrap_or_else(now_unix_ms);

        self.with_immediate_tx(|tx| {
            let mut task = read_task(tx, &req.task_id)?
                .ok_or_else(|| TelostateError::NotFound(format!("task {}", req.task_id)))?;
            if task.phase.is_terminal() {
                return Err(TelostateError::InvalidStateTransition {
                    resource: format!("task:{}", task.task_id),
                    from: task.phase.as_str().into(),
                    to: TaskPhase::Cancelled.as_str().into(),
                });
            }
            task.phase = TaskPhase::Cancelled;
            task.error_code = req.reason.or_else(|| Some("cancelled".into()));
            task.watchdog_deadline_ms = None;
            task.updated_at_ms = now;
            update_task_row(tx, &task)?;
            Ok(task)
        })
    }

    pub fn get_task(&self, task_id: &str) -> Result<Task> {
        read_task(&self.conn, task_id)?
            .ok_or_else(|| TelostateError::NotFound(format!("task {task_id}")))
    }

    pub fn list_tasks(&self, req: ListTasksRequest) -> Result<Vec<Task>> {
        let mut sql = String::from(
            "SELECT task_id, dialogue_id, parent_task_id, submission_id, kind, actor_id,
                    phase, replay_policy, attempt, max_attempts, external_session_id,
                    workspace_commit, watchdog_deadline_ms, intent_json, outcome_json,
                    error_code, created_at_ms, updated_at_ms
             FROM telostate_tasks WHERE 1=1",
        );
        let mut args: Vec<SqlValue> = Vec::new();
        if let Some(dialogue_id) = req.dialogue_id {
            sql.push_str(" AND dialogue_id = ?");
            args.push(SqlValue::Text(dialogue_id));
        }
        if let Some(parent_task_id) = req.parent_task_id {
            sql.push_str(" AND parent_task_id = ?");
            args.push(SqlValue::Text(parent_task_id));
        }
        if !req.phases.is_empty() {
            let placeholders = vec!["?"; req.phases.len()].join(", ");
            sql.push_str(&format!(" AND phase IN ({placeholders})"));
            for phase in req.phases {
                args.push(SqlValue::Text(phase.as_str().into()));
            }
        }
        if let Some(kind) = req.kind {
            sql.push_str(" AND kind = ?");
            args.push(SqlValue::Text(kind));
        }
        sql.push_str(" ORDER BY created_at_ms ASC, task_id ASC");
        if let Some(limit) = req.limit {
            sql.push_str(" LIMIT ?");
            args.push(SqlValue::Integer(page_value(limit)?));
        }

        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(args), row_to_task_raw)?;
        let mut out = Vec::new();
        for item in rows {
            out.push(parse_task_raw(item?)?);
        }
        Ok(out)
    }

    pub fn recover_tasks_on_boot(&mut self, now_ms: i64) -> Result<BootRecoveryReport> {
        self.with_immediate_tx(|tx| {
            let suspended_count: usize = tx.query_row(
                "SELECT COUNT(*) FROM telostate_tasks WHERE phase = 'suspended'",
                [],
                |row| row.get::<_, usize>(0),
            )?;

            let in_flight_tasks = {
                let mut stmt = tx.prepare(
                    "SELECT task_id, dialogue_id, parent_task_id, submission_id, kind, actor_id,
                            phase, replay_policy, attempt, max_attempts, external_session_id,
                            workspace_commit, watchdog_deadline_ms, intent_json, outcome_json,
                            error_code, created_at_ms, updated_at_ms
                     FROM telostate_tasks
                     WHERE phase = 'in_flight'
                     ORDER BY created_at_ms ASC, task_id ASC",
                )?;
                let rows = stmt.query_map([], row_to_task_raw)?;
                let mut tasks = Vec::new();
                for item in rows {
                    tasks.push(parse_task_raw(item?)?);
                }
                tasks
            };

            let mut report = BootRecoveryReport {
                suspended_count,
                ..Default::default()
            };

            for mut task in in_flight_tasks {
                task.updated_at_ms = now_ms;
                task.watchdog_deadline_ms = None;
                match task.replay_policy {
                    ReplayPolicy::ReplaySafe => {
                        if task.attempt < task.max_attempts {
                            task.phase = TaskPhase::Pending;
                            task.attempt += 1;
                            update_task_row(tx, &task)?;
                            report.resumable.push(task);
                        } else {
                            task.phase = TaskPhase::Failed;
                            task.error_code = Some("max_attempts_exceeded".into());
                            update_task_row(tx, &task)?;
                            report.exhausted.push(task);
                        }
                    }
                    ReplayPolicy::NonReplayable => {
                        task.phase = TaskPhase::InDoubt;
                        update_task_row(tx, &task)?;
                        report.in_doubt.push(task);
                    }
                }
            }

            Ok(report)
        })
    }

    // ------------------------------------------------------------------------
    // Primitive 5 — Document (Mutable State Projections + Compacted Deltas)
    // ------------------------------------------------------------------------

    pub fn put_document(&mut self, req: PutDocumentRequest) -> Result<Document> {
        require_non_empty("doc_id", &req.doc_id)?;
        require_non_empty("doc_kind", &req.doc_kind)?;
        let now = req.updated_at_ms.unwrap_or_else(now_unix_ms);

        self.with_immediate_tx(|tx| {
            let existing = read_document(tx, &req.dialogue_id, &req.doc_id)?;
            let current_rev = existing.as_ref().map_or(0, |d| d.revision);
            if let Some(expected) = req.expected_revision
                && current_rev != expected
            {
                return Err(TelostateError::RevisionConflict {
                    resource: format!("document:{}:{}", req.dialogue_id, req.doc_id),
                    expected,
                    actual: current_rev,
                });
            }

            let next_rev = current_rev + 1;
            let doc = Document {
                dialogue_id: req.dialogue_id,
                doc_id: req.doc_id,
                doc_kind: req.doc_kind,
                revision: next_rev,
                snapshot: req.snapshot,
                updated_at_ms: now,
            };
            write_document(tx, &doc, req.delta.as_ref())?;
            Ok(doc)
        })
    }

    pub fn merge_document(
        &mut self,
        dialogue_id: &str,
        doc_id: &str,
        patch: Value,
        expected_revision: Option<u64>,
        doc_kind: Option<String>,
        updated_at_ms: Option<i64>,
    ) -> Result<Document> {
        require_non_empty("doc_id", doc_id)?;
        ensure_json_object("patch", &patch)?;
        let now = updated_at_ms.unwrap_or_else(now_unix_ms);

        self.with_immediate_tx(|tx| {
            let existing = read_document(tx, dialogue_id, doc_id)?;
            let current_rev = existing.as_ref().map_or(0, |d| d.revision);
            if let Some(expected) = expected_revision
                && current_rev != expected
            {
                return Err(TelostateError::RevisionConflict {
                    resource: format!("document:{dialogue_id}:{doc_id}"),
                    expected,
                    actual: current_rev,
                });
            }
            let (mut snapshot, resolved_kind) = match existing {
                Some(doc) => (doc.snapshot, doc_kind.unwrap_or(doc.doc_kind)),
                None => (
                    default_empty_object(),
                    doc_kind.unwrap_or_else(|| "state".into()),
                ),
            };
            merge_json_object(&mut snapshot, patch.clone())?;
            let next_rev = current_rev + 1;
            let doc = Document {
                dialogue_id: dialogue_id.to_owned(),
                doc_id: doc_id.to_owned(),
                doc_kind: resolved_kind,
                revision: next_rev,
                snapshot,
                updated_at_ms: now,
            };
            write_document(tx, &doc, Some(&patch))?;
            Ok(doc)
        })
    }

    pub fn get_document(&self, dialogue_id: &str, doc_id: &str) -> Result<Document> {
        read_document(&self.conn, dialogue_id, doc_id)?
            .ok_or_else(|| TelostateError::NotFound(format!("document {dialogue_id}:{doc_id}")))
    }

    pub fn list_documents(&self, req: ListDocumentsRequest) -> Result<Vec<Document>> {
        let mut sql = String::from(
            "SELECT dialogue_id, doc_id, doc_kind, revision, snapshot_json, updated_at_ms
             FROM telostate_documents WHERE 1=1",
        );
        let mut args: Vec<SqlValue> = Vec::new();
        if let Some(dialogue_id) = req.dialogue_id {
            sql.push_str(" AND dialogue_id = ?");
            args.push(SqlValue::Text(dialogue_id));
        }
        if let Some(doc_kind) = req.doc_kind {
            sql.push_str(" AND doc_kind = ?");
            args.push(SqlValue::Text(doc_kind));
        }
        sql.push_str(" ORDER BY updated_at_ms DESC, dialogue_id ASC, doc_id ASC");
        if let Some(limit) = req.limit {
            sql.push_str(" LIMIT ?");
            args.push(SqlValue::Integer(page_value(limit)?));
        }

        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(args), row_to_document_raw)?;
        let mut out = Vec::new();
        for item in rows {
            out.push(parse_document_raw(item?)?);
        }
        Ok(out)
    }

    pub fn list_document_deltas(
        &self,
        dialogue_id: &str,
        doc_id: &str,
        since_revision: u64,
    ) -> Result<Vec<DocumentDelta>> {
        let mut stmt = self.conn.prepare(
            "SELECT dialogue_id, doc_id, revision, delta_json, created_at_ms
             FROM telostate_document_deltas
             WHERE dialogue_id = ?1 AND doc_id = ?2 AND revision > ?3
             ORDER BY revision ASC",
        )?;
        let rows = stmt.query_map(params![dialogue_id, doc_id, since_revision], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, u64>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })?;
        let mut out = Vec::new();
        for item in rows {
            let (dlg_id, d_id, rev, delta_json, created_at_ms) = item?;
            out.push(DocumentDelta {
                dialogue_id: dlg_id,
                doc_id: d_id,
                revision: rev,
                delta: serde_json::from_str(&delta_json)?,
                created_at_ms,
            });
        }
        Ok(out)
    }

    pub fn delete_document(&mut self, dialogue_id: &str, doc_id: &str) -> Result<bool> {
        require_non_empty("doc_id", doc_id)?;
        self.with_immediate_tx(|tx| {
            schema::clear_target(tx, "document", dialogue_id, doc_id)?;
            let deleted = tx.execute(
                "DELETE FROM telostate_documents WHERE dialogue_id = ?1 AND doc_id = ?2",
                params![dialogue_id, doc_id],
            )?;
            Ok(deleted > 0)
        })
    }
}

// ============================================================================
// Internal Helpers
// ============================================================================

fn write_document(tx: &Transaction<'_>, doc: &Document, delta: Option<&Value>) -> Result<()> {
    require_non_empty("doc_kind", &doc.doc_kind)?;
    schema::validate_and_project(
        tx,
        "document",
        &doc.doc_kind,
        &doc.dialogue_id,
        &doc.doc_id,
        &doc.snapshot,
    )?;
    let snapshot_json = serde_json::to_string(&doc.snapshot)?;
    tx.execute(
        "INSERT INTO telostate_documents (
                    dialogue_id, doc_id, doc_kind, revision, snapshot_json, updated_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(dialogue_id, doc_id) DO UPDATE SET
                    doc_kind = excluded.doc_kind,
                    revision = excluded.revision,
                    snapshot_json = excluded.snapshot_json,
                    updated_at_ms = excluded.updated_at_ms",
        params![
            doc.dialogue_id,
            doc.doc_id,
            doc.doc_kind,
            doc.revision,
            snapshot_json,
            doc.updated_at_ms,
        ],
    )?;

    if let Some(delta_val) = delta {
        let delta_json = serde_json::to_string(delta_val)?;
        tx.execute(
            "INSERT OR REPLACE INTO telostate_document_deltas (
                        dialogue_id, doc_id, revision, delta_json, created_at_ms
                     ) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                doc.dialogue_id,
                doc.doc_id,
                doc.revision,
                delta_json,
                doc.updated_at_ms,
            ],
        )?;
        tx.execute(
            "DELETE FROM telostate_document_deltas
                     WHERE dialogue_id = ?1 AND doc_id = ?2
                       AND revision NOT IN (
                           SELECT revision FROM telostate_document_deltas
                           WHERE dialogue_id = ?1 AND doc_id = ?2
                           ORDER BY revision DESC
                           LIMIT ?3
                       )",
            params![doc.dialogue_id, doc.doc_id, DOCUMENT_DELTA_RETENTION],
        )?;
    }

    Ok(())
}

fn project_stored_entry(
    tx: &Transaction<'_>,
    backend: &StorageBackend,
    entry: &Entry,
) -> Result<()> {
    if let Some(spec) = schema::active_schema(tx, "entry", &entry.kind)?
        && !spec.indexes.is_empty()
    {
        let hydrated = rehydrate_entry(backend, entry.clone())?;
        spec.project(tx, &entry.dialogue_id, &entry.entry_id, &hydrated.payload)?;
    }
    Ok(())
}

// Historical records may predate validation. Index matching values without rewriting history.
pub(crate) fn backfill_schema(
    tx: &Transaction<'_>,
    backend: &StorageBackend,
    spec: &SchemaSpec,
) -> Result<()> {
    if spec.indexes.is_empty() {
        return Ok(());
    }
    match &spec.target {
        SchemaTarget::EntryKind(kind) => {
            let mut stmt = tx.prepare(
                "SELECT entry_id, dialogue_id, seq, parent_id, kind, actor_id,
                    causation_id, correlation_id, workspace_commit, finalized,
                    created_at_ms, search_text, payload_json, blobs_json
                 FROM telostate_entries WHERE kind = ?1",
            )?;
            for row in stmt.query_map([kind], row_to_entry_raw)? {
                let entry = rehydrate_entry(backend, parse_entry_raw(row?)?)?;
                spec.project(tx, &entry.dialogue_id, &entry.entry_id, &entry.payload)?;
            }
        }
        SchemaTarget::DocumentNamespace(name) => {
            let mut stmt = tx.prepare("SELECT dialogue_id, doc_id, snapshot_json FROM telostate_documents WHERE doc_kind = ?1")?;
            let mut rows = stmt.query([name])?;
            while let Some(row) = rows.next()? {
                let snapshot = serde_json::from_str(&row.get::<_, String>(2)?)?;
                spec.project(
                    tx,
                    &row.get::<_, String>(0)?,
                    &row.get::<_, String>(1)?,
                    &snapshot,
                )?;
            }
        }
    }
    Ok(())
}

fn merge_json_object(target: &mut Value, patch: Value) -> Result<()> {
    let Value::Object(patch_map) = patch else {
        return Err(TelostateError::InvalidArgument(
            "meta patch must be a JSON object".into(),
        ));
    };
    let mut target_map = match target.take() {
        Value::Object(map) => map,
        _ => Map::new(),
    };
    for (k, v) in patch_map {
        if v.is_null() {
            target_map.remove(&k);
        } else {
            target_map.insert(k, v);
        }
    }
    *target = Value::Object(target_map);
    Ok(())
}

fn meta_matches(meta: &Value, filter: &BTreeMap<String, Value>) -> bool {
    let Some(obj) = meta.as_object() else {
        return false;
    };
    filter.iter().all(|(k, v)| obj.get(k) == Some(v))
}

fn prepare_payload_for_storage(
    backend: &StorageBackend,
    payload: &Value,
    blobs: Vec<BlobRef>,
) -> Result<(Value, Vec<BlobRef>)> {
    let mut cleaned: Vec<BlobRef> = blobs
        .into_iter()
        .filter(|b| b.role.as_deref() != Some(SYSTEM_PAYLOAD_ROLE))
        .collect();
    let encoded = serde_json::to_vec(payload)?;
    if encoded.len() > INLINE_PAYLOAD_LIMIT {
        let blob = backend.put_blob_reader(encoded.as_slice())?;
        let blob_ref = BlobRef {
            digest: blob.digest,
            size_bytes: blob.size_bytes,
            media_type: SYSTEM_PAYLOAD_MEDIA_TYPE.to_string(),
            role: Some(SYSTEM_PAYLOAD_ROLE.to_string()),
        };
        let stub = json!({ SYSTEM_PAYLOAD_STUB_KEY: blob_ref });
        cleaned.push(blob_ref);
        Ok((stub, cleaned))
    } else {
        Ok((payload.clone(), cleaned))
    }
}

fn rehydrate_entry(backend: &StorageBackend, mut entry: Entry) -> Result<Entry> {
    // An inline JSON object may use the same key. Only the store can assign this role.
    if let Some(blob) = entry
        .blobs
        .iter()
        .find(|b| b.role.as_deref() == Some(SYSTEM_PAYLOAD_ROLE))
    {
        let bytes = backend.get_blob_bytes(&blob.digest)?;
        entry.payload = serde_json::from_slice(&bytes)?;
    }
    Ok(entry)
}

fn verify_entry_in_dialogue(conn: &Connection, dialogue_id: &str, entry_id: &str) -> Result<()> {
    let found: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM telostate_entries WHERE entry_id = ?1 AND dialogue_id = ?2",
            params![entry_id, dialogue_id],
            |row| row.get(0),
        )
        .optional()?;
    if found.is_none() {
        return Err(TelostateError::NotFound(format!(
            "entry {entry_id} in dialogue {dialogue_id}"
        )));
    }
    Ok(())
}

type DialogueRaw = (
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    u64,
    i64,
    i64,
    String,
);

fn row_to_dialogue_raw(row: &rusqlite::Row<'_>) -> rusqlite::Result<DialogueRaw> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
        row.get(8)?,
    ))
}

fn parse_dialogue_raw(raw: DialogueRaw) -> Result<Dialogue> {
    let (
        dialogue_id,
        title,
        status_str,
        active_leaf_id,
        telos_id,
        revision,
        created_at_ms,
        updated_at_ms,
        meta_json,
    ) = raw;
    Ok(Dialogue {
        dialogue_id,
        title,
        status: DialogueStatus::parse(&status_str)?,
        active_leaf_id,
        telos_id,
        revision,
        created_at_ms,
        updated_at_ms,
        meta: serde_json::from_str(&meta_json)?,
    })
}

fn read_dialogue(conn: &Connection, dialogue_id: &str) -> Result<Option<Dialogue>> {
    let raw = conn
        .query_row(
            "SELECT dialogue_id, title, status, active_leaf_id, telos_id, revision,
                    created_at_ms, updated_at_ms, meta_json
             FROM telostate_dialogues WHERE dialogue_id = ?1",
            params![dialogue_id],
            row_to_dialogue_raw,
        )
        .optional()?;
    raw.map(parse_dialogue_raw).transpose()
}

fn upsert_dialogue_row(tx: &Transaction<'_>, dlg: &Dialogue) -> Result<()> {
    let meta_json = serde_json::to_string(&dlg.meta)?;
    tx.execute(
        "INSERT INTO telostate_dialogues (
            dialogue_id, title, status, active_leaf_id, telos_id, revision,
            created_at_ms, updated_at_ms, meta_json
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT(dialogue_id) DO UPDATE SET
            title = excluded.title,
            status = excluded.status,
            active_leaf_id = excluded.active_leaf_id,
            telos_id = excluded.telos_id,
            revision = excluded.revision,
            created_at_ms = excluded.created_at_ms,
            updated_at_ms = excluded.updated_at_ms,
            meta_json = excluded.meta_json",
        params![
            dlg.dialogue_id,
            dlg.title,
            dlg.status.as_str(),
            dlg.active_leaf_id,
            dlg.telos_id,
            dlg.revision,
            dlg.created_at_ms,
            dlg.updated_at_ms,
            meta_json,
        ],
    )?;
    Ok(())
}

type EntryRaw = (
    String,
    String,
    u64,
    Option<String>,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    i64,
    i64,
    String,
    String,
    String,
);

fn row_to_entry_raw(row: &rusqlite::Row<'_>) -> rusqlite::Result<EntryRaw> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
        row.get(8)?,
        row.get(9)?,
        row.get(10)?,
        row.get(11)?,
        row.get(12)?,
        row.get(13)?,
    ))
}

fn parse_entry_raw(raw: EntryRaw) -> Result<Entry> {
    let (
        entry_id,
        dialogue_id,
        seq,
        parent_id,
        kind,
        actor_id,
        causation_id,
        correlation_id,
        workspace_commit,
        finalized_int,
        created_at_ms,
        search_text,
        payload_json,
        blobs_json,
    ) = raw;
    Ok(Entry {
        entry_id,
        dialogue_id,
        seq,
        parent_id,
        kind,
        actor_id,
        causation_id,
        correlation_id,
        workspace_commit,
        finalized: finalized_int != 0,
        created_at_ms,
        search_text,
        payload: serde_json::from_str(&payload_json)?,
        blobs: serde_json::from_str(&blobs_json)?,
    })
}

fn read_stored_entry(conn: &Connection, entry_id: &str) -> Result<Option<Entry>> {
    let raw = conn
        .query_row(
            "SELECT entry_id, dialogue_id, seq, parent_id, kind, actor_id,
                    causation_id, correlation_id, workspace_commit, finalized,
                    created_at_ms, search_text, payload_json, blobs_json
             FROM telostate_entries WHERE entry_id = ?1",
            params![entry_id],
            row_to_entry_raw,
        )
        .optional()?;
    raw.map(parse_entry_raw).transpose()
}

fn load_all_entries_for_dialogue(conn: &Connection, dialogue_id: &str) -> Result<Vec<Entry>> {
    let mut stmt = conn.prepare(
        "SELECT entry_id, dialogue_id, seq, parent_id, kind, actor_id,
                causation_id, correlation_id, workspace_commit, finalized,
                created_at_ms, search_text, payload_json, blobs_json
         FROM telostate_entries
         WHERE dialogue_id = ?1
         ORDER BY seq ASC",
    )?;
    let rows = stmt.query_map(params![dialogue_id], row_to_entry_raw)?;
    let mut out = Vec::new();
    for item in rows {
        out.push(parse_entry_raw(item?)?);
    }
    Ok(out)
}

fn resolve_lineage(conn: &Connection, dialogue_id: &str, leaf_id: &str) -> Result<Vec<Entry>> {
    let all = load_all_entries_for_dialogue(conn, dialogue_id)?;
    let by_id: BTreeMap<String, Entry> = all
        .into_iter()
        .map(|entry| (entry.entry_id.clone(), entry))
        .collect();

    if !by_id.contains_key(leaf_id) {
        return Err(TelostateError::NotFound(format!(
            "entry {leaf_id} in dialogue {dialogue_id}"
        )));
    }

    let mut visited = HashSet::new();
    let mut chain = Vec::new();
    let mut current = Some(leaf_id.to_string());
    while let Some(id) = current {
        if !visited.insert(id.clone()) {
            return Err(TelostateError::InvalidArgument(format!(
                "cycle detected in entry lineage at {id}"
            )));
        }
        let Some(entry) = by_id.get(&id) else {
            break;
        };
        current = entry.parent_id.clone();
        chain.push(entry.clone());
    }
    chain.reverse();
    Ok(chain)
}

fn insert_entry_row(tx: &Transaction<'_>, entry: &Entry) -> Result<()> {
    let payload_json = serde_json::to_string(&entry.payload)?;
    let blobs_json = serde_json::to_string(&entry.blobs)?;
    tx.execute(
        "INSERT INTO telostate_entries (
            entry_id, dialogue_id, seq, parent_id, kind, actor_id,
            causation_id, correlation_id, workspace_commit, finalized,
            created_at_ms, search_text, payload_json, blobs_json
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
         ON CONFLICT(entry_id) DO UPDATE SET
            dialogue_id = excluded.dialogue_id,
            seq = excluded.seq,
            parent_id = excluded.parent_id,
            kind = excluded.kind,
            actor_id = excluded.actor_id,
            causation_id = excluded.causation_id,
            correlation_id = excluded.correlation_id,
            workspace_commit = excluded.workspace_commit,
            finalized = excluded.finalized,
            created_at_ms = excluded.created_at_ms,
            search_text = excluded.search_text,
            payload_json = excluded.payload_json,
            blobs_json = excluded.blobs_json",
        params![
            entry.entry_id,
            entry.dialogue_id,
            entry.seq,
            entry.parent_id,
            entry.kind,
            entry.actor_id,
            entry.causation_id,
            entry.correlation_id,
            entry.workspace_commit,
            i64::from(entry.finalized),
            entry.created_at_ms,
            entry.search_text,
            payload_json,
            blobs_json,
        ],
    )?;
    Ok(())
}

fn upsert_entry_fts(tx: &Transaction<'_>, entry: &Entry) -> Result<()> {
    tx.execute(
        "DELETE FROM telostate_entries_fts WHERE entry_id = ?1",
        params![entry.entry_id],
    )?;
    tx.execute(
        "INSERT INTO telostate_entries_fts (entry_id, dialogue_id, kind, search_text)
         VALUES (?1, ?2, ?3, ?4)",
        params![
            entry.entry_id,
            entry.dialogue_id,
            entry.kind,
            entry.search_text,
        ],
    )?;
    Ok(())
}

fn run_fts_search(
    conn: &Connection,
    fts_query: &str,
    dialogue_id: Option<&str>,
    limit: i64,
) -> Result<Vec<Entry>> {
    let mut out = Vec::new();
    if let Some(dlg_id) = dialogue_id {
        let mut stmt = conn.prepare(
            "SELECT e.entry_id, e.dialogue_id, e.seq, e.parent_id, e.kind, e.actor_id,
                    e.causation_id, e.correlation_id, e.workspace_commit, e.finalized,
                    e.created_at_ms, e.search_text, e.payload_json, e.blobs_json
             FROM telostate_entries_fts f
             JOIN telostate_entries e ON e.entry_id = f.entry_id
             WHERE f.search_text MATCH ?1 AND f.dialogue_id = ?2
             ORDER BY bm25(telostate_entries_fts), e.seq DESC
             LIMIT ?3",
        )?;
        let rows = stmt.query_map(params![fts_query, dlg_id, limit], row_to_entry_raw)?;
        for item in rows {
            out.push(parse_entry_raw(item?)?);
        }
    } else {
        let mut stmt = conn.prepare(
            "SELECT e.entry_id, e.dialogue_id, e.seq, e.parent_id, e.kind, e.actor_id,
                    e.causation_id, e.correlation_id, e.workspace_commit, e.finalized,
                    e.created_at_ms, e.search_text, e.payload_json, e.blobs_json
             FROM telostate_entries_fts f
             JOIN telostate_entries e ON e.entry_id = f.entry_id
             WHERE f.search_text MATCH ?1
             ORDER BY bm25(telostate_entries_fts), e.seq DESC
             LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![fts_query, limit], row_to_entry_raw)?;
        for item in rows {
            out.push(parse_entry_raw(item?)?);
        }
    }
    Ok(out)
}

fn escape_fts_query(raw: &str) -> String {
    raw.split_whitespace()
        .map(|tok| format!("\"{}\"", tok.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(" ")
}

struct ReplayedDialogueState {
    dialogue: Dialogue,
    entries: BTreeMap<String, Entry>,
    patches_applied: usize,
}

struct ParsedJsonlFile {
    state: Option<ReplayedDialogueState>,
    truncated_torn_lines: usize,
}

fn parse_jsonl_source(tx: &Transaction<'_>, source: &JsonlSource) -> Result<ParsedJsonlFile> {
    use std::io::Write;

    let raw = match source {
        JsonlSource::File(path) => fs::read(path)?,
        JsonlSource::Memory { bytes, .. } => bytes.clone(),
    };
    let mut head = LogHead::default();
    let mut checkpoint = None;
    let mut dialogue: Option<Dialogue> = None;
    let mut entries: BTreeMap<String, Entry> = BTreeMap::new();
    let mut patches_applied = 0usize;
    let mut truncated_torn_lines = 0;
    let mut end = 0;
    for line in raw.split_inclusive(|b| *b == b'\n') {
        let trimmed = line.trim_ascii();
        if trimmed.is_empty() {
            end += line.len();
            continue;
        }
        let rec = match serde_json::from_slice::<JsonlRecord>(trimmed) {
            Ok(rec) => rec,
            Err(e)
                if (e.is_eof() || e.is_syntax())
                    && raw
                        .get(end + line.len()..)
                        .is_some_and(|rest| rest.trim_ascii().is_empty()) =>
            {
                truncated_torn_lines = 1;
                break;
            }
            Err(err) => {
                return Err(TelostateError::InvalidArgument(format!(
                    "corrupt jsonl record in {}: {err}",
                    source.label()
                )));
            }
        };
        end += line.len();
        let (id, revision) = match &rec {
            JsonlRecord::Dialogue { dialogue } => (&dialogue.dialogue_id, dialogue.revision),
            JsonlRecord::Append {
                entry,
                dialogue_revision,
                ..
            } => (&entry.dialogue_id, *dialogue_revision),
            JsonlRecord::Patch {
                dialogue_id,
                dialogue_revision,
                ..
            } => (dialogue_id, *dialogue_revision),
        };
        if head.revision == 0 {
            let name = crate::store::safe_dialogue_filename(id);
            let matches_name = match source {
                JsonlSource::File(path) => path.file_name().is_some_and(|n| n == name.as_str()),
                JsonlSource::Memory { name: key, .. } => *key == name,
            };
            if !matches_name || !matches!(rec, JsonlRecord::Dialogue { .. }) {
                return Err(inconsistent_log(id));
            }
            checkpoint = LogHead::read(tx, id)?;
            if checkpoint.as_ref().is_some_and(|h| h.revision == 0) {
                return Ok(ParsedJsonlFile {
                    state: None,
                    truncated_torn_lines: 0,
                });
            }
        }
        head.advance(trimmed);
        if revision != head.revision
            || dialogue.as_ref().is_some_and(|d| d.dialogue_id != *id)
            || checkpoint
                .as_ref()
                .is_some_and(|h| h.revision == revision && h.digest != head.digest)
        {
            return Err(inconsistent_log(id));
        }
        match rec {
            JsonlRecord::Dialogue { dialogue: d } => {
                dialogue = Some(d);
            }
            JsonlRecord::Append {
                entry,
                dialogue_updated_at_ms,
                dialogue_revision,
                advance_active_leaf,
            } => {
                let dlg = dialogue
                    .as_mut()
                    .ok_or_else(|| inconsistent_log(&entry.dialogue_id))?;
                if entry.seq
                    != u64::try_from(entries.len())
                        .map_err(|_| inconsistent_log(&dlg.dialogue_id))?
                        + 1
                    || entries.contains_key(&entry.entry_id)
                {
                    return Err(inconsistent_log(&dlg.dialogue_id));
                }
                if advance_active_leaf {
                    dlg.active_leaf_id = Some(entry.entry_id.clone());
                }
                dlg.revision = dialogue_revision;
                dlg.updated_at_ms = dialogue_updated_at_ms;
                entries.insert(entry.entry_id.clone(), entry);
            }
            JsonlRecord::Patch {
                dialogue_id,
                entry_id,
                finalized,
                search_text,
                payload,
                blobs,
                workspace_commit,
                updated_at_ms,
                dialogue_revision,
            } => {
                if let Some(entry) = entries.get_mut(&entry_id) {
                    if let Some(f) = finalized {
                        entry.finalized = f;
                    }
                    if let Some(st) = search_text {
                        entry.search_text = st;
                    }
                    if let Some(p) = payload {
                        entry.payload = p;
                    }
                    if let Some(b) = blobs {
                        entry.blobs = b;
                    }
                    if let Some(wc) = workspace_commit {
                        entry.workspace_commit = wc;
                    }
                    patches_applied += 1;
                } else {
                    return Err(inconsistent_log(&dialogue_id));
                }
                let dlg = dialogue
                    .as_mut()
                    .ok_or_else(|| inconsistent_log(&dialogue_id))?;
                dlg.revision = dialogue_revision;
                dlg.updated_at_ms = updated_at_ms;
            }
        }
    }

    if let JsonlSource::File(path) = source {
        if truncated_torn_lines > 0 {
            let file = fs::OpenOptions::new().write(true).open(path)?;
            file.set_len(u64::try_from(end).map_err(|_| inconsistent_log(&source.label()))?)?;
            file.sync_data()?;
        } else if !raw.is_empty() && !raw.ends_with(b"\n") {
            let mut file = fs::OpenOptions::new().append(true).open(path)?;
            file.write_all(b"\n")?;
            file.sync_data()?;
            end += 1;
        }
    }
    if let Some(dlg) = &dialogue {
        if checkpoint
            .as_ref()
            .is_some_and(|h| h.revision > head.revision)
        {
            return Ok(ParsedJsonlFile {
                state: None,
                truncated_torn_lines,
            });
        }
        head.byte_len = u64::try_from(end).map_err(|_| inconsistent_log(&dlg.dialogue_id))?;
        if checkpoint
            .as_ref()
            .is_none_or(|h| h.revision != head.revision || h.byte_len != head.byte_len)
        {
            head.save(tx, &dlg.dialogue_id)?;
        }
    }
    Ok(ParsedJsonlFile {
        state: dialogue.map(|d| ReplayedDialogueState {
            dialogue: d,
            entries,
            patches_applied,
        }),
        truncated_torn_lines,
    })
}

type SubmissionRaw = (
    String,
    String,
    String,
    Option<String>,
    String,
    String,
    Option<String>,
    String,
    i64,
    i64,
);

fn row_to_submission_raw(row: &rusqlite::Row<'_>) -> rusqlite::Result<SubmissionRaw> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
        row.get(8)?,
        row.get(9)?,
    ))
}

fn parse_submission_raw(raw: SubmissionRaw) -> Result<Submission> {
    let (
        submission_id,
        dialogue_id,
        idempotency_key,
        actor_id,
        kind,
        status_str,
        placed_entry_id,
        payload_json,
        created_at_ms,
        updated_at_ms,
    ) = raw;
    Ok(Submission {
        submission_id,
        dialogue_id,
        idempotency_key,
        actor_id,
        kind,
        status: SubmissionStatus::parse(&status_str)?,
        placed_entry_id,
        payload: serde_json::from_str(&payload_json)?,
        created_at_ms,
        updated_at_ms,
    })
}

fn read_submission(conn: &Connection, submission_id: &str) -> Result<Option<Submission>> {
    let raw = conn
        .query_row(
            "SELECT submission_id, dialogue_id, idempotency_key, actor_id, kind,
                    status, placed_entry_id, payload_json, created_at_ms, updated_at_ms
             FROM telostate_submissions WHERE submission_id = ?1",
            params![submission_id],
            row_to_submission_raw,
        )
        .optional()?;
    raw.map(parse_submission_raw).transpose()
}

fn read_submission_by_idempotency(
    conn: &Connection,
    dialogue_id: &str,
    idempotency_key: &str,
) -> Result<Option<Submission>> {
    let raw = conn
        .query_row(
            "SELECT submission_id, dialogue_id, idempotency_key, actor_id, kind,
                    status, placed_entry_id, payload_json, created_at_ms, updated_at_ms
             FROM telostate_submissions
             WHERE dialogue_id = ?1 AND idempotency_key = ?2",
            params![dialogue_id, idempotency_key],
            row_to_submission_raw,
        )
        .optional()?;
    raw.map(parse_submission_raw).transpose()
}

type TaskRaw = (
    String,
    String,
    Option<String>,
    Option<String>,
    String,
    Option<String>,
    String,
    String,
    u32,
    u32,
    Option<String>,
    Option<String>,
    Option<i64>,
    String,
    Option<String>,
    Option<String>,
    i64,
    i64,
);

fn row_to_task_raw(row: &rusqlite::Row<'_>) -> rusqlite::Result<TaskRaw> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
        row.get(8)?,
        row.get(9)?,
        row.get(10)?,
        row.get(11)?,
        row.get(12)?,
        row.get(13)?,
        row.get(14)?,
        row.get(15)?,
        row.get(16)?,
        row.get(17)?,
    ))
}

fn parse_task_raw(raw: TaskRaw) -> Result<Task> {
    let (
        task_id,
        dialogue_id,
        parent_task_id,
        submission_id,
        kind,
        actor_id,
        phase_str,
        replay_str,
        attempt,
        max_attempts,
        external_session_id,
        workspace_commit,
        watchdog_deadline_ms,
        intent_json,
        outcome_json,
        error_code,
        created_at_ms,
        updated_at_ms,
    ) = raw;
    let outcome = outcome_json
        .as_deref()
        .map(serde_json::from_str)
        .transpose()?;
    Ok(Task {
        task_id,
        dialogue_id,
        parent_task_id,
        submission_id,
        kind,
        actor_id,
        phase: TaskPhase::parse(&phase_str)?,
        replay_policy: ReplayPolicy::parse(&replay_str)?,
        attempt,
        max_attempts,
        external_session_id,
        workspace_commit,
        watchdog_deadline_ms,
        intent: serde_json::from_str(&intent_json)?,
        outcome,
        error_code,
        created_at_ms,
        updated_at_ms,
    })
}

fn read_task(conn: &Connection, task_id: &str) -> Result<Option<Task>> {
    let raw = conn
        .query_row(
            "SELECT task_id, dialogue_id, parent_task_id, submission_id, kind, actor_id,
                    phase, replay_policy, attempt, max_attempts, external_session_id,
                    workspace_commit, watchdog_deadline_ms, intent_json, outcome_json,
                    error_code, created_at_ms, updated_at_ms
             FROM telostate_tasks WHERE task_id = ?1",
            params![task_id],
            row_to_task_raw,
        )
        .optional()?;
    raw.map(parse_task_raw).transpose()
}

fn insert_task_row(tx: &Transaction<'_>, task: &Task) -> Result<()> {
    let intent_json = serde_json::to_string(&task.intent)?;
    let outcome_json = task
        .outcome
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    tx.execute(
        "INSERT INTO telostate_tasks (
            task_id, dialogue_id, parent_task_id, submission_id, kind, actor_id,
            phase, replay_policy, attempt, max_attempts, external_session_id,
            workspace_commit, watchdog_deadline_ms, intent_json, outcome_json,
            error_code, created_at_ms, updated_at_ms
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)",
        params![
            task.task_id,
            task.dialogue_id,
            task.parent_task_id,
            task.submission_id,
            task.kind,
            task.actor_id,
            task.phase.as_str(),
            task.replay_policy.as_str(),
            task.attempt,
            task.max_attempts,
            task.external_session_id,
            task.workspace_commit,
            task.watchdog_deadline_ms,
            intent_json,
            outcome_json,
            task.error_code,
            task.created_at_ms,
            task.updated_at_ms,
        ],
    )?;
    Ok(())
}

fn update_task_row(tx: &Transaction<'_>, task: &Task) -> Result<()> {
    let intent_json = serde_json::to_string(&task.intent)?;
    let outcome_json = task
        .outcome
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    tx.execute(
        "UPDATE telostate_tasks SET
            phase = ?2,
            attempt = ?3,
            external_session_id = ?4,
            workspace_commit = ?5,
            watchdog_deadline_ms = ?6,
            intent_json = ?7,
            outcome_json = ?8,
            error_code = ?9,
            updated_at_ms = ?10
         WHERE task_id = ?1",
        params![
            task.task_id,
            task.phase.as_str(),
            task.attempt,
            task.external_session_id,
            task.workspace_commit,
            task.watchdog_deadline_ms,
            intent_json,
            outcome_json,
            task.error_code,
            task.updated_at_ms,
        ],
    )?;
    Ok(())
}

type DocumentRaw = (String, String, String, u64, String, i64);

fn row_to_document_raw(row: &rusqlite::Row<'_>) -> rusqlite::Result<DocumentRaw> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
    ))
}

fn parse_document_raw(raw: DocumentRaw) -> Result<Document> {
    let (dialogue_id, doc_id, doc_kind, revision, snapshot_json, updated_at_ms) = raw;
    Ok(Document {
        dialogue_id,
        doc_id,
        doc_kind,
        revision,
        snapshot: serde_json::from_str(&snapshot_json)?,
        updated_at_ms,
    })
}

fn read_document(conn: &Connection, dialogue_id: &str, doc_id: &str) -> Result<Option<Document>> {
    let raw = conn
        .query_row(
            "SELECT dialogue_id, doc_id, doc_kind, revision, snapshot_json, updated_at_ms
             FROM telostate_documents
             WHERE dialogue_id = ?1 AND doc_id = ?2",
            params![dialogue_id, doc_id],
            row_to_document_raw,
        )
        .optional()?;
    raw.map(parse_document_raw).transpose()
}
