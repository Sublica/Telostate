# Telostate Architecture

Telostate is a host-agnostic Rust state engine (`telostate` crate and CLI binary) with a Go client SDK (`sdk/go`). It persists long-running agent execution state as the `<Origin S0, Working St, Telos S*>` goal-closure triad alongside five durable dialogue runtime primitives.

## State Triad

Every tracked execution record (`TriadRecord`) holds a `telos_id`, a lifecycle `status` (`active`, `waiting`, `closed`, or `abandoned`), and three state anchors:

- **Origin (`OriginState`, `S0`)** — epoch-scoped starting baseline containing `epoch`, `summary`, optional `baseline_ref`, and non-regression `invariants`. `S0` is read-only within an epoch; advancing the baseline requires an explicit `advance_epoch` transition, which writes the completed epoch to `telostate_epoch_archives` before replacing `S0` with the next epoch.
- **Working (`WorkingState`, `St`)** — single capacity-bounded cache unifying continuation frontier (`focus`, optional `blocker`) and key-value `slots` (`DEFAULT_MAX_WORKING_SLOTS = 32`, minimum `1`). Each slot tracks `value`, `revision`, and `touched_seq`; overflowing `max_slots` evicts the least-recently touched entry. `rewind_to_origin` clears polluted working state back to `S0` while preserving `S0` and `S*`.
- **Telos (`TelosSpec`, `S*`)** — concise `objective`, `revision`, and explicit `ClosureCondition` entries (`condition_id`, `description`, `satisfied`, optional `evidence_ref` and `evidence_digest`). `try_close` transitions to `closed` only when every condition is satisfied with bound evidence and no `S0` baseline regression is reported.

## Dialogue Runtime Primitives

`telostate::dialogue` adds five orthogonal primitives built directly onto `Store` and exposed through `Custodian`, `telostate.runtime.v1`, and `sdk/go`:

1. **`Dialogue` (`telostate_dialogues`)**:
   - Holds `dialogue_id`, `title`, `status` (`active | archived`), `active_leaf_id`, optional `telos_id` linking to a triad, monotonic `revision`, `created_at_ms`, `updated_at_ms`, and an open JSON object `meta` for host-defined metadata.
   - Supports optimistic CAS updates (`expected_revision`) returning `revision_conflict` on mismatch.
2. **`Entry` (`entries/<safe_id>.jsonl`, `blobs/<2hex>/<64hex>`, `telostate_entries`, `telostate_entries_fts`)**:
   - Tree/DAG transcript (`parent_id`, monotonic 1-based `seq` per dialogue, `kind`, `actor_id`, `causation_id`, `correlation_id`, optional `workspace_commit`, `finalized`, `search_text`, `payload`, `blobs`).
   - Each transcript mutation commits its JSONL batch, starting byte offset and dialogue checkpoint in SQLite with the corresponding rows. Deletion commits a tombstone and queues file removal. A second `IMMEDIATE` transaction synchronizes the file and clears the pending operation. Every subsequent transcript writer drains pending work under the same lock before making changes. A partial append resumes only when the existing suffix matches the committed bytes.
   - Payloads whose serialized JSON exceeds `INLINE_PAYLOAD_LIMIT` (`16 KiB`) are automatically offloaded into BLAKE3 content-addressed `blobs/` as `system_payload` blobs, stored as compact stubs in JSONL and SQLite, and transparently rehydrated on read.
   - Supports cursor pagination (`before_seq` / `after_seq` / `limit`), active-branch or arbitrary-leaf lineage resolution, in-place `checkout_leaf`, zero-copy blob-sharing `fork_dialogue`, FTS5 full-text search, and full index reconstruction (`rebuild_index_from_jsonl`) with torn trailing-line truncation.
3. **`Submission` (`telostate_submissions`)**:
   - Idempotent inbound inbox with `UNIQUE(dialogue_id, idempotency_key)` and lifecycle status (`queued | placed | done | unanswered`). Retrying `enqueue_submission` returns the existing record without duplication.
4. **`Task` (`telostate_tasks`)**:
   - Effect-sandwich execution checkpoints (`pending | in_flight | suspended | settled | in_doubt | failed | cancelled`) with `replay_policy` (`replay_safe | non_replayable`), retry budget (`attempt`, `max_attempts`), `external_session_id`, `workspace_commit`, `watchdog_deadline_ms`, `intent`, and `outcome`.
   - `recover_tasks_on_boot(now_ms)` atomically reconciles `in_flight` tasks on restart: `replay_safe` tasks below `max_attempts` transition to `pending` (`attempt += 1`), exhausted `replay_safe` tasks transition to `failed` (`max_attempts_exceeded`), `non_replayable` tasks transition to `in_doubt` without re-execution, and `suspended` tasks stay parked with zero idle work.
5. **`Document` (`telostate_documents`, `telostate_document_deltas`)**:
   - Mutable JSON state projections keyed by `(dialogue_id, doc_id)` (allowing `dialogue_id = ""` for store-wide documents), guarded by optimistic CAS `expected_revision`, with an append-only delta log automatically compacted to the latest 64 revisions per document.

## Persistence

`Store` (`crates/telostate/src/store.rs`) wraps SQLite via `rusqlite` (`bundled`, `fallible_uint`) configured with:

- `journal_mode = WAL`, `synchronous = FULL`, `fullfsync = ON`, `foreign_keys = ON`, `trusted_schema = OFF`, `busy_timeout = 8000ms`.
- Constructors: `Store::open_root(root_dir)` (`<root>/telostate.sqlite3`, `<root>/entries/`, `<root>/blobs/` with `0700` directory permissions on Unix), `Store::open(db_path)` (sibling `entries/` and `blobs/`), and `Store::open_in_memory()` (pure in-memory SQLite, blobs, and JSONL logs for tests).
- Use one root per database. The first open binds `.telostate-owner` to the database filename. Existing single-database roots upgrade in place. An unmarked directory with conflicting database names must be separated before opening. Keep the marker when moving the root.
- File-backed opens run `reconcile_jsonl_index()`. Both reconciliation and full rebuild take the SQLite write lock before listing logs or truncating a torn tail. Replay checks consecutive dialogue revisions, entry sequences and a rolling BLAKE3 digest at the committed revision. Older files cannot replace newer rows. Restore a stale or conflicting file from backup before appending to that history.
- If synchronization fails after commit, the error reports that SQLite committed. Reopen or reconcile and inspect state before retrying the mutation. Preserve the database and WAL during recovery. Losing SQLite before synchronization also loses any pending appends, removals or registry updates.
- All tables are created idempotently with `CREATE TABLE IF NOT EXISTS` and transitions run inside `IMMEDIATE` transactions.

## Runtime schemas

Each `SchemaSpec` binds a unique `schema_id` to one `entry_kind` (matched against `Entry.kind`) or `document_namespace` (matched against `Document.doc_kind`). The host supplies all definitions. `register_schema` takes a spec directly and `register_schemas` accepts an object with a `specs` array. An identical definition is a no-op. Reusing either key replaces conflicting definitions and their projections. Batch order determines the final bindings.

- `PayloadSchema` supports string, integer, number, boolean, object and array types, nullable values, required fields, properties, enums and recursive array items. `additional_properties` accepts true (default), false or a schema for each extra value.
- Appends and payload updates validate before blob offload and JSONL append. Document writes validate the resulting snapshot, including after a merge. A rejection returns `schema_validation_failed` with the schema ID, target and JSON path. Invalid definitions return `invalid_argument`. Unregistered targets accept arbitrary JSON.
- Each index declares a field name, path and scalar kind (`text`, `int` or `bool`). Paths accept JSON Pointer escapes (`/a~1b/~0key`), dot notation (`$.owner.id`), numeric array indices and array wildcards (`items.*.name` or `items[].name`). A terminal array yields one row per distinct matching scalar. Integer projections use signed 64-bit values. Boolean projections store true/false text and 1/0. Text has no integer value.
- `query_by_schema_field` matches the typed value and orders by dialogue ID and target ID before applying offset and limit. Omitting `dialogue_id` searches all dialogues. An empty string selects store-wide documents. `include_payload` loads the current entry payload or document snapshot. Updates, forks and deletions maintain projections in the same SQLite transaction as the record.

### Index recovery

The registry lives in `telostate_schemas`. Registration backfills `schema_projections` from matching historical records without retroactive validation. SQLite commits the registry, its monotonic revision and a BLAKE3 digest together. Under a fresh write lock the publisher reads the current committed state and atomically replaces `schemas.json` with `{revision, digest, schemas}`. Removing the last schema publishes an empty list at the next revision.

A healthy database repairs stale, missing or damaged mirrors. Missing schema rows can be recovered only when the mirror matches both the committed revision and digest. A new database can import a verified mirror or a legacy array from a pre-0.3.1 root. A damaged versioned mirror stops cold recovery without overwriting the file. Rebuilt entries are indexed from their full payloads, including JSON retrieved from `system_payload` blobs. Existing SQLite documents are reindexed from their snapshots. Keep a database backup for documents and other SQLite-only state. JSONL and blobs recover the transcript after database loss.

### Shared content storage

`BlobPool` hashes the original bytes with BLAKE3 while streaming 64 KiB chunks to `blobs/tmp/`. It syncs and closes the file, then moves it to `blobs/<first two hex digits>/<64 lowercase hex digits>` or discards the duplicate. The pool and staging directories have Unix mode `0700`. All disk handles sharing the directory use the same content addresses. An in-memory store supports blob reads, writes and existence checks and has no filesystem paths.

## Protocol & Binaries

- **CLI (`crates/telostate/src/bin/telostate.rs`)**: supports `--root <dir>` and `--db <sqlite-path>` across `serve`, `create`, `patch`, `evidence`, `close`, `rewind`, `advance-epoch`, and `anchor`.
- **Wire protocol (`telostate.runtime.v1`, `crates/telostate/src/protocol.rs`)**: NDJSON request/response envelopes on stdin/stdout when running `telostate serve`.
  - Triad operations: `describe`, `create_triad`, `get_triad`, `patch_working`, `record_evidence`, `try_close`, `rewind_to_origin`, `advance_epoch`, `export_anchor`, `list_archives`.
  - Dialogue operations: `create_dialogue`, `upsert_dialogue`, `get_dialogue`, `list_dialogues`, `patch_dialogue`, `delete_dialogue`, `append_entry`, `update_entry`, `get_entry`, `list_entries`, `search_entries`, `checkout_leaf`, `fork_dialogue`, `rebuild_index`, `enqueue_submission`, `update_submission`, `get_submission`, `list_submissions`, `begin_task`, `mark_task_in_flight`, `bind_task_session`, `suspend_task`, `wake_task`, `settle_task`, `fail_task`, `cancel_task`, `get_task`, `list_tasks`, `recover_tasks`, `put_document`, `merge_document`, `get_document`, `list_documents`, `list_document_deltas`, `delete_document`.
  - Schema and blob operations include `register_schema`, `register_schemas`, `get_schema`, `list_schemas`, `unregister_schema`, `query_by_schema_field`, `has_blob` and `blobs_dir`.
  - Error codes: `schema_validation_failed`, `invalid_request`, `protocol_mismatch`, `not_found`, `origin_immutable`, `terminal_state`, `evidence_required`, `baseline_regression`, `unsatisfied_conditions`, `revision_conflict`, `invalid_state_transition`, `unsupported_operation`, `invalid_argument`, `storage_error`, `io_error`, `invalid_payload`.
- **Go SDK (`sdk/go`, module `github.com/Sublica/Telostate/sdk/go`)**: spawns `telostate serve --root <dir>` or `telostate serve --db <path>` and provides typed helpers for both triad and dialogue operations.

## Scope Boundary

Telostate owns runtime state custody, dialogue persistence, crash recovery checkpoints, epoch archival, working-cache eviction/rewind, and evidence-gated goal closure. It does not execute workflow strategies or evaluate dynamic rule sets.
