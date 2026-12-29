use serde_json::json;
use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use telostate::TelostateError;
use telostate::custodian::{ConditionInput, CreateTriadRequest, Custodian};
use telostate::dialogue::{
    AppendEntryRequest, BeginTaskRequest, BindTaskExternalSessionRequest, CancelTaskRequest,
    CreateDialogueRequest, DOCUMENT_DELTA_RETENTION, DialogueStatus, EnqueueSubmissionRequest,
    FailTaskRequest, ForkDialogueRequest, INLINE_PAYLOAD_LIMIT, ListDialoguesRequest,
    ListDocumentsRequest, ListEntriesRequest, ListTasksRequest, MarkTaskInFlightRequest,
    PatchDialogueRequest, PutDocumentRequest, ReplayPolicy, SYSTEM_PAYLOAD_ROLE,
    SearchEntriesRequest, SettleTaskRequest, SubmissionStatus, SuspendTaskRequest, TaskPhase,
    UpdateEntryRequest, UpdateSubmissionStatusRequest, WakeTaskRequest,
};
use telostate::store::Store;

static DIR_COUNTER: AtomicU64 = AtomicU64::new(1);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("telostate-test-{tag}-{}-{id}", std::process::id()));
        if let Err(e) = fs::remove_dir_all(&path) {
            assert_eq!(e.kind(), std::io::ErrorKind::NotFound);
        }
        fs::create_dir_all(&path).unwrap();
        Self { path }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        if fs::remove_dir_all(&self.path).is_err() {
            let _stderr_closed =
                writeln!(std::io::stderr(), "test directory cleanup failed").is_err();
        }
    }
}

#[test]
fn long_conversation_and_oversized_payloads_deduplicate_in_cas_blobs_without_loss() {
    let dir = TempDir::new("cas-long");
    let mut store = Store::open_root(&dir.path).unwrap();

    let dlg = store
        .create_dialogue(CreateDialogueRequest {
            dialogue_id: "dlg-long".into(),
            title: "Long tool-heavy session".into(),
            meta: Some(json!({"topic": "compiler-diagnostics"})),
            created_at_ms: Some(1_000),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(dlg.revision, 1);

    let repeated_output = "X".repeat(70 * 1024);
    assert!(repeated_output.len() > INLINE_PAYLOAD_LIMIT);

    let mut digests = Vec::new();
    for i in 1..=105u64 {
        let (payload, kind, text) = if i % 25 == 0 {
            (
                json!({ "tool": "dump", "stdout": repeated_output, "ok": true }),
                "tool_result",
                format!("oversized tool output step {i}"),
            )
        } else {
            (
                json!({ "role": "user", "text": format!("message {i}") }),
                "message",
                format!("regular message step {i}"),
            )
        };

        let entry = store
            .append_entry(AppendEntryRequest {
                dialogue_id: "dlg-long".into(),
                entry_id: Some(format!("e-{i}")),
                kind: kind.into(),
                created_at_ms: Some(1_000 + i as i64),
                search_text: text,
                payload: payload.clone(),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(entry.seq, i);
        assert_eq!(entry.payload, payload);

        if i % 25 == 0 {
            let sys_blob = entry
                .blobs
                .iter()
                .find(|b| b.role.as_deref() == Some(SYSTEM_PAYLOAD_ROLE))
                .expect("oversized payload must offload to system_payload CAS blob");
            digests.push(sys_blob.digest.clone());
        } else {
            assert!(entry.blobs.is_empty());
        }
    }

    // All 4 identical >64 KiB payloads deduplicated to a single BLAKE3 blob on disk.
    assert_eq!(digests.len(), 4);
    for d in &digests[1..] {
        assert_eq!(d, &digests[0]);
    }
    let blob_path = dir
        .path
        .join("blobs")
        .join(&digests[0][..2])
        .join(&digests[0]);
    assert!(blob_path.exists());

    // Verify rehydration on read and explicit blob APIs.
    let all = store
        .list_entries(ListEntriesRequest {
            dialogue_id: "dlg-long".into(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(all.len(), 105);
    let e25 = all.iter().find(|e| e.entry_id == "e-25").unwrap();
    assert_eq!(e25.payload["stdout"].as_str().unwrap().len(), 70 * 1024);

    // Cursor pagination (before_seq + limit).
    let page = store
        .list_entries(ListEntriesRequest {
            dialogue_id: "dlg-long".into(),
            before_seq: Some(50),
            limit: Some(5),
            ..Default::default()
        })
        .unwrap();
    let seqs: Vec<u64> = page.iter().map(|e| e.seq).collect();
    assert_eq!(seqs, vec![45, 46, 47, 48, 49]);

    // FTS5 search hits oversized and inline entries cleanly.
    let hits = store
        .search_entries(SearchEntriesRequest {
            query: "oversized".into(),
            dialogue_id: Some("dlg-long".into()),
            limit: Some(10),
        })
        .unwrap();
    assert_eq!(hits.len(), 4);
    assert_eq!(hits[0].payload["stdout"].as_str().unwrap().len(), 70 * 1024);

    // Direct put_blob / get_blob deduplication.
    let b1 = store
        .put_blob(b"binary-artifact", "application/octet-stream")
        .unwrap();
    let b2 = store
        .put_blob(b"binary-artifact", "application/octet-stream")
        .unwrap();
    assert_eq!(b1.digest, b2.digest);
    assert_eq!(store.get_blob(&b1.digest).unwrap(), b"binary-artifact");
}

#[test]
fn deleting_sqlite_rebuilds_dialogues_entries_cas_payloads_and_truncates_torn_jsonl() {
    let dir = TempDir::new("jsonl-rebuild");
    let big_body = "Z".repeat(48 * 1024);

    {
        let mut store = Store::open_root(&dir.path).unwrap();
        store
            .create_dialogue(CreateDialogueRequest {
                dialogue_id: "dlg-recover".into(),
                title: "Before crash".into(),
                telos_id: Some("triad-99".into()),
                meta: Some(json!({"env": "ci"})),
                created_at_ms: Some(10_000),
                ..Default::default()
            })
            .unwrap();

        let e1 = store
            .append_entry(AppendEntryRequest {
                dialogue_id: "dlg-recover".into(),
                entry_id: Some("r-1".into()),
                kind: "user".into(),
                workspace_commit: Some("git:aaa111".into()),
                search_text: "initial question".into(),
                payload: json!({"text": "initial question"}),
                created_at_ms: Some(10_001),
                ..Default::default()
            })
            .unwrap();
        assert!(e1.parent_id.is_none());

        let e2 = store
            .append_entry(AppendEntryRequest {
                dialogue_id: "dlg-recover".into(),
                entry_id: Some("r-2".into()),
                kind: "assistant".into(),
                finalized: false,
                search_text: "partial draft".into(),
                payload: json!({"text": "partial"}),
                created_at_ms: Some(10_002),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(e2.parent_id.as_deref(), Some("r-1"));

        // Finalize with an oversized payload > 16 KiB.
        store
            .finalize_entry(UpdateEntryRequest {
                dialogue_id: "dlg-recover".into(),
                entry_id: "r-2".into(),
                search_text: Some("finalized giant answer".into()),
                payload: Some(json!({"text": big_body})),
                workspace_commit: Some(Some("git:bbb222".into())),
                updated_at_ms: Some(10_003),
                ..Default::default()
            })
            .unwrap();

        store
            .patch_dialogue(PatchDialogueRequest {
                dialogue_id: "dlg-recover".into(),
                title: Some("After patch".into()),
                meta_merge: Some(json!({"pinned": true})),
                updated_at_ms: Some(10_004),
                ..Default::default()
            })
            .unwrap();
    }

    // Simulate power cut: append a torn partial JSON line to entries/dlg-recover.jsonl
    // and wipe telostate.sqlite3 (+ WAL/SHM) completely.
    let jsonl_path = dir.path.join("entries").join("dlg-recover.jsonl");
    {
        let mut f = OpenOptions::new().append(true).open(&jsonl_path).unwrap();
        f.write_all(b"{\"op\":\"append\",\"entry\":{\"entry_id\":\"torn-half")
            .unwrap();
        f.sync_data().unwrap();
    }
    for suffix in ["", "-wal", "-shm"] {
        let p = dir.path.join(format!("telostate.sqlite3{suffix}"));
        if p.exists() {
            fs::remove_file(p).unwrap();
        }
    }

    // Re-open automatically reconciles and truncates the torn line.
    let mut reopened = Store::open_root(&dir.path).unwrap();
    let dlg = reopened.get_dialogue("dlg-recover").unwrap();
    assert_eq!(dlg.title, "After patch");
    assert_eq!(dlg.telos_id.as_deref(), Some("triad-99"));
    assert_eq!(dlg.active_leaf_id.as_deref(), Some("r-2"));
    assert_eq!(dlg.meta, json!({"env": "ci", "pinned": true}));

    let entries = reopened
        .list_entries(ListEntriesRequest {
            dialogue_id: "dlg-recover".into(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].entry_id, "r-1");
    assert_eq!(entries[0].workspace_commit.as_deref(), Some("git:aaa111"));
    assert_eq!(entries[1].entry_id, "r-2");
    assert_eq!(entries[1].parent_id.as_deref(), Some("r-1"));
    assert!(entries[1].finalized);
    assert_eq!(entries[1].workspace_commit.as_deref(), Some("git:bbb222"));
    assert_eq!(entries[1].payload["text"].as_str().unwrap(), big_body);

    // Explicit rebuild_index_from_jsonl also works cleanly and keeps FTS intact.
    let report = reopened.rebuild_index_from_jsonl().unwrap();
    assert_eq!(report.files_scanned, 1);
    assert_eq!(report.dialogues_rebuilt, 1);
    assert_eq!(report.entries_rebuilt, 2);
    assert_eq!(report.patches_applied, 1);
    assert_eq!(report.truncated_torn_lines, 0);

    let hits = reopened
        .search_entries(SearchEntriesRequest {
            query: "giant".into(),
            dialogue_id: Some("dlg-recover".into()),
            limit: Some(5),
        })
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].entry_id, "r-2");
}

#[test]
fn submission_idempotency_prevents_duplicates_across_retries() {
    let mut store = Store::open_in_memory().unwrap();
    store
        .create_dialogue(CreateDialogueRequest {
            dialogue_id: "dlg-sub".into(),
            title: "Inbox test".into(),
            ..Default::default()
        })
        .unwrap();

    let first = store
        .enqueue_submission(EnqueueSubmissionRequest {
            submission_id: Some("sub-1".into()),
            dialogue_id: "dlg-sub".into(),
            idempotency_key: "client-req-42".into(),
            actor_id: Some("user-1".into()),
            kind: "user_turn".into(),
            payload: json!({"text": "run tests"}),
            created_at_ms: Some(2_000),
        })
        .unwrap();
    assert_eq!(first.status, SubmissionStatus::Queued);

    // Retry with same idempotency_key returns original record without duplicating.
    let retry = store
        .enqueue_submission(EnqueueSubmissionRequest {
            submission_id: Some("sub-duplicate-ignored".into()),
            dialogue_id: "dlg-sub".into(),
            idempotency_key: "client-req-42".into(),
            actor_id: Some("user-1".into()),
            kind: "user_turn".into(),
            payload: json!({"text": "run tests"}),
            created_at_ms: Some(2_050),
        })
        .unwrap();
    assert_eq!(retry.submission_id, first.submission_id);

    let placed = store
        .update_submission_status(UpdateSubmissionStatusRequest {
            submission_id: "sub-1".into(),
            status: SubmissionStatus::Placed,
            placed_entry_id: Some(Some("e-1".into())),
            updated_at_ms: Some(2_100),
        })
        .unwrap();
    assert_eq!(placed.status, SubmissionStatus::Placed);
    assert_eq!(placed.placed_entry_id.as_deref(), Some("e-1"));

    let listed = store
        .list_submissions(telostate::dialogue::ListSubmissionsRequest {
            dialogue_id: Some("dlg-sub".into()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(listed.len(), 1);
}

#[test]
fn effect_sandwich_boot_recovery_handles_replay_safe_exhausted_in_doubt_and_suspended() {
    let mut store = Store::open_in_memory().unwrap();
    store
        .create_dialogue(CreateDialogueRequest {
            dialogue_id: "dlg-tasks".into(),
            title: "Task recovery".into(),
            ..Default::default()
        })
        .unwrap();

    // 1) ReplaySafe task with max_attempts = 2 -> starts InFlight (attempt=1)
    let t_retry = store
        .begin_task(BeginTaskRequest {
            task_id: Some("t-retry".into()),
            dialogue_id: "dlg-tasks".into(),
            kind: "llm_turn".into(),
            initial_phase: Some(TaskPhase::InFlight),
            replay_policy: ReplayPolicy::ReplaySafe,
            max_attempts: Some(2),
            intent: json!({"prompt": "analyze"}),
            created_at_ms: Some(3_000),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(t_retry.attempt, 1);

    let bound = store
        .bind_task_external_session(BindTaskExternalSessionRequest {
            task_id: "t-retry".into(),
            external_session_id: "ext-sess-77".into(),
            workspace_commit: Some("git:123456".into()),
            updated_at_ms: Some(3_010),
        })
        .unwrap();
    assert_eq!(bound.external_session_id.as_deref(), Some("ext-sess-77"));

    // 2) ReplaySafe task with max_attempts = 1 -> already at max attempts
    store
        .begin_task(BeginTaskRequest {
            task_id: Some("t-exhaust".into()),
            dialogue_id: "dlg-tasks".into(),
            kind: "llm_turn".into(),
            initial_phase: Some(TaskPhase::InFlight),
            replay_policy: ReplayPolicy::ReplaySafe,
            max_attempts: Some(1),
            intent: json!({"prompt": "one shot"}),
            created_at_ms: Some(3_001),
            ..Default::default()
        })
        .unwrap();

    // 3) NonReplayable side-effect task -> must transition to InDoubt
    store
        .begin_task(BeginTaskRequest {
            task_id: Some("t-side-effect".into()),
            dialogue_id: "dlg-tasks".into(),
            kind: "external_webhook".into(),
            initial_phase: Some(TaskPhase::InFlight),
            replay_policy: ReplayPolicy::NonReplayable,
            max_attempts: Some(3),
            intent: json!({"endpoint": "https://example.invalid/hook"}),
            created_at_ms: Some(3_002),
            ..Default::default()
        })
        .unwrap();

    // 4) Suspended task -> stays parked at 0-cost across reboot until wake_task
    store
        .begin_task(BeginTaskRequest {
            task_id: Some("t-parked".into()),
            dialogue_id: "dlg-tasks".into(),
            kind: "approval_gate".into(),
            initial_phase: Some(TaskPhase::Pending),
            replay_policy: ReplayPolicy::ReplaySafe,
            max_attempts: Some(3),
            intent: json!({"gate": "user_confirmation"}),
            created_at_ms: Some(3_003),
            ..Default::default()
        })
        .unwrap();
    let suspended = store
        .suspend_task(SuspendTaskRequest {
            task_id: "t-parked".into(),
            reason: Some(json!({"waiting_for": "approval"})),
            updated_at_ms: Some(3_020),
        })
        .unwrap();
    assert_eq!(suspended.phase, TaskPhase::Suspended);

    // Boot recovery #1
    let r1 = store.recover_tasks_on_boot(4_000).unwrap();
    assert_eq!(r1.resumable.len(), 1);
    assert_eq!(r1.resumable[0].task_id, "t-retry");
    assert_eq!(r1.resumable[0].phase, TaskPhase::Pending);
    assert_eq!(r1.resumable[0].attempt, 2);

    assert_eq!(r1.exhausted.len(), 1);
    assert_eq!(r1.exhausted[0].task_id, "t-exhaust");
    assert_eq!(r1.exhausted[0].phase, TaskPhase::Failed);
    assert_eq!(
        r1.exhausted[0].error_code.as_deref(),
        Some("max_attempts_exceeded")
    );

    assert_eq!(r1.in_doubt.len(), 1);
    assert_eq!(r1.in_doubt[0].task_id, "t-side-effect");
    assert_eq!(r1.in_doubt[0].phase, TaskPhase::InDoubt);
    assert_eq!(r1.suspended_count, 1);

    // Suspended task stayed Suspended until explicit wake_task
    assert_eq!(
        store.get_task("t-parked").unwrap().phase,
        TaskPhase::Suspended
    );
    let woken = store
        .wake_task(WakeTaskRequest {
            task_id: "t-parked".into(),
            updated_at_ms: Some(4_100),
        })
        .unwrap();
    assert_eq!(woken.phase, TaskPhase::Pending);
    let settled = store
        .settle_task(SettleTaskRequest {
            task_id: "t-parked".into(),
            outcome: Some(json!({"approved": true})),
            workspace_commit: Some("git:final".into()),
            updated_at_ms: Some(4_200),
        })
        .unwrap();
    assert_eq!(settled.phase, TaskPhase::Settled);

    // Resume t-retry (attempt stays 2), then simulate crash #2 -> exhausted!
    let in_flight_again = store
        .mark_task_in_flight(MarkTaskInFlightRequest {
            task_id: "t-retry".into(),
            watchdog_deadline_ms: Some(5_000),
            updated_at_ms: Some(4_300),
        })
        .unwrap();
    assert_eq!(in_flight_again.attempt, 2);
    let r2 = store.recover_tasks_on_boot(4_400).unwrap();
    assert!(r2.resumable.is_empty());
    assert_eq!(r2.exhausted.len(), 1);
    assert_eq!(r2.exhausted[0].task_id, "t-retry");

    // Verify fail_task and cancel_task transitions + list_tasks phase filter.
    store
        .begin_task(BeginTaskRequest {
            task_id: Some("t-cancel".into()),
            dialogue_id: "dlg-tasks".into(),
            kind: "sub_agent".into(),
            ..Default::default()
        })
        .unwrap();
    let cancelled = store
        .cancel_task(CancelTaskRequest {
            task_id: "t-cancel".into(),
            reason: Some("user_abort".into()),
            updated_at_ms: Some(4_500),
        })
        .unwrap();
    assert_eq!(cancelled.phase, TaskPhase::Cancelled);

    let failed = store
        .fail_task(FailTaskRequest {
            task_id: "t-side-effect".into(),
            error_code: "reconciled_failed".into(),
            outcome: None,
            updated_at_ms: Some(4_600),
        })
        .unwrap();
    assert_eq!(failed.phase, TaskPhase::Failed);

    let failed_list = store
        .list_tasks(ListTasksRequest {
            dialogue_id: Some("dlg-tasks".into()),
            phases: vec![TaskPhase::Failed],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(failed_list.len(), 3);
}

#[test]
fn branching_checkout_leaf_fork_dialogue_workspace_commit_and_telos_binding() {
    let dir = TempDir::new("branch-fork");
    let mut cust = Custodian::new(Store::open_root(&dir.path).unwrap());

    // Bind a first-class <S0, St, S*> triad alongside the dialogue.
    let triad = cust
        .create_triad(CreateTriadRequest {
            telos_id: "telos-branch-1".into(),
            origin_summary: "baseline commit c0".into(),
            baseline_ref: Some("git:c0".into()),
            invariants: vec!["tests_pass".into()],
            objective: "Explore two implementation branches".into(),
            conditions: vec![ConditionInput {
                condition_id: "pass".into(),
                description: "all tests green".into(),
            }],
            initial_focus: None,
            max_working_slots: None,
        })
        .unwrap();

    cust.create_dialogue(CreateDialogueRequest {
        dialogue_id: "dlg-main".into(),
        title: "Main exploration".into(),
        telos_id: Some(triad.telos_id.clone()),
        meta: Some(json!({"channel": "dev"})),
        created_at_ms: Some(1_000),
        ..Default::default()
    })
    .unwrap();

    let big_payload = json!({ "diff": "D".repeat(32 * 1024) });
    cust.append_entry(AppendEntryRequest {
        dialogue_id: "dlg-main".into(),
        entry_id: Some("n1".into()),
        kind: "user".into(),
        workspace_commit: Some("git:c0".into()),
        search_text: "root prompt".into(),
        payload: json!({"text": "root prompt"}),
        ..Default::default()
    })
    .unwrap();
    let n2 = cust
        .append_entry(AppendEntryRequest {
            dialogue_id: "dlg-main".into(),
            entry_id: Some("n2".into()),
            kind: "assistant".into(),
            workspace_commit: Some("git:c1".into()),
            search_text: "shared analysis".into(),
            payload: big_payload.clone(),
            ..Default::default()
        })
        .unwrap();
    let n2_blob_digest = n2
        .blobs
        .iter()
        .find(|b| b.role.as_deref() == Some(SYSTEM_PAYLOAD_ROLE))
        .unwrap()
        .digest
        .clone();

    // Branch A continues from n2 -> n3a
    cust.append_entry(AppendEntryRequest {
        dialogue_id: "dlg-main".into(),
        entry_id: Some("n3a".into()),
        kind: "assistant".into(),
        workspace_commit: Some("git:c2a".into()),
        search_text: "branch A attempt".into(),
        payload: json!({"branch": "A"}),
        ..Default::default()
    })
    .unwrap();

    // In-place branch switch back to n2 and append Branch B -> n3b
    let checked_out = cust.checkout_leaf("dlg-main", Some("n2".into())).unwrap();
    assert_eq!(checked_out.active_leaf_id.as_deref(), Some("n2"));

    let n3b = cust
        .append_entry(AppendEntryRequest {
            dialogue_id: "dlg-main".into(),
            entry_id: Some("n3b".into()),
            kind: "assistant".into(),
            workspace_commit: Some("git:c2b".into()),
            search_text: "branch B attempt".into(),
            payload: json!({"branch": "B"}),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(n3b.parent_id.as_deref(), Some("n2"));

    let active_branch = cust
        .list_entries(ListEntriesRequest {
            dialogue_id: "dlg-main".into(),
            active_branch_only: true,
            ..Default::default()
        })
        .unwrap();
    let active_ids: Vec<&str> = active_branch.iter().map(|e| e.entry_id.as_str()).collect();
    assert_eq!(active_ids, vec!["n1", "n2", "n3b"]);

    let branch_a = cust
        .list_entries(ListEntriesRequest {
            dialogue_id: "dlg-main".into(),
            leaf_id: Some("n3a".into()),
            ..Default::default()
        })
        .unwrap();
    let branch_a_ids: Vec<&str> = branch_a.iter().map(|e| e.entry_id.as_str()).collect();
    assert_eq!(branch_a_ids, vec!["n1", "n2", "n3a"]);

    // Fork at n3a into a new dialogue sharing CAS blobs zero-copy.
    let forked = cust
        .fork_dialogue(ForkDialogueRequest {
            source_dialogue_id: "dlg-main".into(),
            new_dialogue_id: "dlg-fork-a".into(),
            at_entry_id: Some("n3a".into()),
            title: Some("Forked branch A".into()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(forked.copied_entries, 3);
    assert_eq!(forked.dialogue.telos_id.as_deref(), Some("telos-branch-1"));

    let forked_entries = cust
        .list_entries(ListEntriesRequest {
            dialogue_id: "dlg-fork-a".into(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(forked_entries.len(), 3);
    assert_eq!(forked_entries[1].payload, big_payload);
    assert_eq!(
        forked_entries[1].workspace_commit.as_deref(),
        Some("git:c1")
    );
    assert_eq!(
        forked_entries[1]
            .blobs
            .iter()
            .find(|b| b.role.as_deref() == Some(SYSTEM_PAYLOAD_ROLE))
            .unwrap()
            .digest,
        n2_blob_digest
    );

    // Filter dialogues by telos_id and meta_filter.
    let mut filter = BTreeMap::new();
    filter.insert("channel".into(), json!("dev"));
    let matched = cust
        .list_dialogues(ListDialoguesRequest {
            telos_id: Some("telos-branch-1".into()),
            meta_filter: Some(filter),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(matched.len(), 2);

    // Optimistic CAS conflict on patch_dialogue.
    let err = cust
        .patch_dialogue(PatchDialogueRequest {
            dialogue_id: "dlg-fork-a".into(),
            status: Some(DialogueStatus::Archived),
            expected_revision: Some(999),
            ..Default::default()
        })
        .unwrap_err();
    assert!(matches!(err, TelostateError::RevisionConflict { .. }));
}

#[test]
fn document_optimistic_cas_and_delta_auto_compaction_beyond_64_revisions() {
    let mut store = Store::open_in_memory().unwrap();

    // Global document (dialogue_id = "") with expected_revision = 0 on initial create.
    let doc1 = store
        .put_document(PutDocumentRequest {
            dialogue_id: String::new(),
            doc_id: "global-roster".into(),
            doc_kind: "roster".into(),
            snapshot: json!({"members": ["a"]}),
            delta: Some(json!({"add": "a"})),
            expected_revision: Some(0),
            updated_at_ms: Some(1_000),
        })
        .unwrap();
    assert_eq!(doc1.revision, 1);

    // Stale expected_revision is rejected with RevisionConflict.
    let conflict = store
        .put_document(PutDocumentRequest {
            dialogue_id: String::new(),
            doc_id: "global-roster".into(),
            doc_kind: "roster".into(),
            snapshot: json!({"members": ["a", "b"]}),
            delta: Some(json!({"add": "b"})),
            expected_revision: Some(0),
            updated_at_ms: Some(1_001),
        })
        .unwrap_err();
    assert!(matches!(
        conflict,
        TelostateError::RevisionConflict {
            expected: 0,
            actual: 1,
            ..
        }
    ));

    // Write 80 revisions total; delta log must auto-compact to latest 64 revisions (17..=80).
    for rev in 1..80u64 {
        let updated = store
            .put_document(PutDocumentRequest {
                dialogue_id: String::new(),
                doc_id: "global-roster".into(),
                doc_kind: "roster".into(),
                snapshot: json!({"version": rev + 1}),
                delta: Some(json!({"step": rev + 1})),
                expected_revision: Some(rev),
                updated_at_ms: Some(1_000 + rev as i64),
            })
            .unwrap();
        assert_eq!(updated.revision, rev + 1);
    }

    let latest = store.get_document("", "global-roster").unwrap();
    assert_eq!(latest.revision, 80);

    let all_deltas = store.list_document_deltas("", "global-roster", 0).unwrap();
    assert_eq!(all_deltas.len(), DOCUMENT_DELTA_RETENTION);
    assert_eq!(all_deltas.first().unwrap().revision, 17);
    assert_eq!(all_deltas.last().unwrap().revision, 80);

    let recent_deltas = store.list_document_deltas("", "global-roster", 75).unwrap();
    assert_eq!(recent_deltas.len(), 5);
    assert_eq!(recent_deltas[0].revision, 76);

    let listed = store
        .list_documents(ListDocumentsRequest {
            dialogue_id: Some(String::new()),
            doc_kind: Some("roster".into()),
            limit: None,
        })
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert!(store.delete_document("", "global-roster").unwrap());
    assert!(matches!(
        store.get_document("", "global-roster"),
        Err(TelostateError::NotFound(_))
    ));
}

#[cfg(target_pointer_width = "64")]
#[test]
fn sqlite_pagination_never_wraps_to_unlimited() {
    use telostate::dialogue::ListSubmissionsRequest;
    let store = Store::open_in_memory().unwrap();
    let limit = Some(usize::MAX);
    fn rejected<T>(result: telostate::Result<T>) {
        assert!(matches!(result, Err(TelostateError::InvalidArgument(_))));
    }
    rejected(store.list_dialogues(ListDialoguesRequest {
        limit,
        ..Default::default()
    }));
    rejected(store.list_dialogues(ListDialoguesRequest {
        offset: limit,
        ..Default::default()
    }));
    rejected(store.list_dialogues(ListDialoguesRequest {
        offset: limit,
        limit: Some(1),
        ..Default::default()
    }));
    rejected(store.search_entries(SearchEntriesRequest {
        query: "example".into(),
        dialogue_id: None,
        limit,
    }));
    rejected(store.list_submissions(ListSubmissionsRequest {
        limit,
        ..Default::default()
    }));
    rejected(store.list_tasks(ListTasksRequest {
        limit,
        ..Default::default()
    }));
    rejected(store.list_documents(ListDocumentsRequest {
        limit,
        ..Default::default()
    }));
    for limit in [None, Some(0), Some(1), Some(i64::MAX as usize)] {
        assert!(
            store
                .list_dialogues(ListDialoguesRequest {
                    limit,
                    offset: Some(0),
                    ..Default::default()
                })
                .unwrap()
                .is_empty()
        );
    }
}
