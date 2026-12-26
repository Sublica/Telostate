use std::collections::BTreeMap;
use telostate::TelostateError;
use telostate::custodian::{
    AdvanceEpochRequest, ConditionInput, CreateTriadRequest, Custodian, PatchWorkingRequest,
    RecordEvidenceRequest, RewindRequest, TryCloseRequest,
};
use telostate::model::TriadStatus;
use telostate::store::Store;

fn test_custodian() -> Custodian {
    Custodian::new(Store::open_in_memory().unwrap())
}

#[test]
fn origin_is_immutable_within_epoch_and_advance_epoch_archives_cleanly() {
    let mut cust = test_custodian();
    let rec = cust
        .create_triad(CreateTriadRequest {
            telos_id: "t-epoch".into(),
            origin_summary: "HEAD=abc123; 42 unit tests green".into(),
            baseline_ref: Some("git:abc123".into()),
            invariants: vec!["42_unit_tests_green".into()],
            objective: "Ship unified runtime assembly".into(),
            conditions: vec![ConditionInput {
                condition_id: "c1".into(),
                description: "verify.sh passes".into(),
            }],
            initial_focus: None,
            max_working_slots: Some(4),
        })
        .unwrap();
    assert_eq!(rec.origin.epoch, 1);

    let dup = cust
        .create_triad(CreateTriadRequest {
            telos_id: "t-epoch".into(),
            origin_summary: "overwrite attempt".into(),
            baseline_ref: None,
            invariants: vec![],
            objective: "other".into(),
            conditions: vec![ConditionInput {
                condition_id: "c1".into(),
                description: "x".into(),
            }],
            initial_focus: None,
            max_working_slots: None,
        })
        .unwrap_err();
    assert!(matches!(dup, TelostateError::OriginImmutable(_)));

    let mut slots = BTreeMap::new();
    slots.insert("keep_key".into(), "carried_value".into());
    slots.insert("temp_key".into(), "discarded_value".into());
    cust.patch_working(PatchWorkingRequest {
        telos_id: "t-epoch".into(),
        put_slots: slots,
        ..Default::default()
    })
    .unwrap();

    let ep2 = cust
        .advance_epoch(AdvanceEpochRequest {
            telos_id: "t-epoch".into(),
            new_origin_summary: "HEAD=def456; milestone 1 sealed".into(),
            new_baseline_ref: Some("git:def456".into()),
            new_invariants: Some(vec!["60_unit_tests_green".into()]),
            updated_objective: None,
            replace_conditions: None,
            carry_slot_keys: vec!["keep_key".into()],
        })
        .unwrap();

    assert_eq!(ep2.origin.epoch, 2);
    assert_eq!(ep2.origin.baseline_ref.as_deref(), Some("git:def456"));
    assert!(ep2.working.slots.contains_key("keep_key"));
    assert!(!ep2.working.slots.contains_key("temp_key"));

    let archives = cust.store.list_archives("t-epoch").unwrap();
    assert_eq!(archives.len(), 1);
    assert_eq!(archives[0].epoch, 1);
    assert_eq!(
        archives[0].origin.baseline_ref.as_deref(),
        Some("git:abc123")
    );
}

#[test]
fn working_cache_evicts_lru_slots_and_rewinds_cleanly_to_origin() {
    let mut cust = test_custodian();
    cust.create_triad(CreateTriadRequest {
        telos_id: "t-cache".into(),
        origin_summary: "clean baseline".into(),
        baseline_ref: Some("sha:001".into()),
        invariants: vec!["builds".into()],
        objective: "refactor parser".into(),
        conditions: vec![ConditionInput {
            condition_id: "tests".into(),
            description: "parser tests green".into(),
        }],
        initial_focus: Some("step 1".into()),
        max_working_slots: Some(2),
    })
    .unwrap();

    for (k, v) in [("k1", "v1"), ("k2", "v2"), ("k3", "v3")] {
        let mut map = BTreeMap::new();
        map.insert(k.into(), v.into());
        cust.patch_working(PatchWorkingRequest {
            telos_id: "t-cache".into(),
            put_slots: map,
            ..Default::default()
        })
        .unwrap();
    }

    let blocked = cust
        .patch_working(PatchWorkingRequest {
            telos_id: "t-cache".into(),
            set_blocker: Some(Some("awaiting user decision".into())),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(blocked.status, TriadStatus::Waiting);
    assert_eq!(blocked.working.slots.len(), 2);
    assert!(!blocked.working.slots.contains_key("k1"));

    let rewound = cust
        .rewind_to_origin(RewindRequest {
            telos_id: "t-cache".into(),
            reason: "dead-end strategy polluted state".into(),
            clear_condition_evidence: false,
        })
        .unwrap();
    assert_eq!(rewound.status, TriadStatus::Active);
    assert!(rewound.working.slots.is_empty());
    assert!(rewound.working.blocker.is_none());
    assert_eq!(rewound.working.rewind_count, 1);
    assert_eq!(rewound.origin.baseline_ref.as_deref(), Some("sha:001"));
    assert_eq!(rewound.telos.objective, "refactor parser");
}

#[test]
fn closure_requires_evidence_and_no_origin_regression() {
    let mut cust = test_custodian();
    cust.create_triad(CreateTriadRequest {
        telos_id: "t-close".into(),
        origin_summary: "baseline".into(),
        baseline_ref: Some("sha:base".into()),
        invariants: vec!["core_suite_green".into()],
        objective: "add feature".into(),
        conditions: vec![
            ConditionInput {
                condition_id: "unit".into(),
                description: "unit tests pass".into(),
            },
            ConditionInput {
                condition_id: "lint".into(),
                description: "clippy clean".into(),
            },
        ],
        initial_focus: None,
        max_working_slots: None,
    })
    .unwrap();

    let premature = cust
        .try_close(TryCloseRequest {
            telos_id: "t-close".into(),
            baseline_regressed: false,
        })
        .unwrap_err();
    assert!(matches!(
        premature,
        TelostateError::UnsatisfiedConditions(_)
    ));

    let empty_ev = cust
        .record_evidence(RecordEvidenceRequest {
            telos_id: "t-close".into(),
            condition_id: "unit".into(),
            evidence_ref: "   ".into(),
            evidence_digest: None,
        })
        .unwrap_err();
    assert!(matches!(empty_ev, TelostateError::EvidenceRequired(_)));

    cust.record_evidence(RecordEvidenceRequest {
        telos_id: "t-close".into(),
        condition_id: "unit".into(),
        evidence_ref: "verify/unit-head.json".into(),
        evidence_digest: Some("sha256:1111".into()),
    })
    .unwrap();
    cust.record_evidence(RecordEvidenceRequest {
        telos_id: "t-close".into(),
        condition_id: "lint".into(),
        evidence_ref: "verify/lint-head.json".into(),
        evidence_digest: Some("sha256:2222".into()),
    })
    .unwrap();

    let regressed = cust
        .try_close(TryCloseRequest {
            telos_id: "t-close".into(),
            baseline_regressed: true,
        })
        .unwrap_err();
    assert!(matches!(regressed, TelostateError::BaselineRegression(_)));

    let closed = cust
        .try_close(TryCloseRequest {
            telos_id: "t-close".into(),
            baseline_regressed: false,
        })
        .unwrap();
    assert_eq!(closed.status, TriadStatus::Closed);
}

#[test]
fn patch_working_clears_blocker_via_null_and_explicit_flag() {
    let mut cust = test_custodian();
    cust.create_triad(CreateTriadRequest {
        telos_id: "t-block".into(),
        origin_summary: "baseline".into(),
        baseline_ref: None,
        invariants: vec![],
        objective: "unblock cleanly".into(),
        conditions: vec![ConditionInput {
            condition_id: "c1".into(),
            description: "blocker cleared".into(),
        }],
        initial_focus: None,
        max_working_slots: None,
    })
    .unwrap();

    // Set blocker
    let waiting = cust
        .patch_working(
            serde_json::from_str(r#"{"telos_id":"t-block","set_blocker":"waiting review"}"#)
                .unwrap(),
        )
        .unwrap();
    assert_eq!(waiting.status, TriadStatus::Waiting);
    assert_eq!(waiting.working.blocker.as_deref(), Some("waiting review"));

    // Clear blocker via ordinary JSON null (T-01)
    let cleared_null = cust
        .patch_working(
            serde_json::from_str(r#"{"telos_id":"t-block","set_blocker":null}"#).unwrap(),
        )
        .unwrap();
    assert_eq!(cleared_null.status, TriadStatus::Active);
    assert!(cleared_null.working.blocker.is_none());

    // Re-set and verify omitted set_blocker stays a no-op
    cust.patch_working(
        serde_json::from_str(r#"{"telos_id":"t-block","set_blocker":"waiting again"}"#).unwrap(),
    )
    .unwrap();
    let untouched = cust
        .patch_working(serde_json::from_str(r#"{"telos_id":"t-block","focus":"keep"}"#).unwrap())
        .unwrap();
    assert_eq!(untouched.status, TriadStatus::Waiting);
    assert_eq!(untouched.working.blocker.as_deref(), Some("waiting again"));

    // Clear blocker via explicit clear_blocker: true
    let cleared_flag = cust
        .patch_working(
            serde_json::from_str(r#"{"telos_id":"t-block","clear_blocker":true}"#).unwrap(),
        )
        .unwrap();
    assert_eq!(cleared_flag.status, TriadStatus::Active);
    assert!(cleared_flag.working.blocker.is_none());

    // Conflicting clear + non-null set rejected upfront during deserialization
    let conflict: Result<PatchWorkingRequest, _> =
        serde_json::from_str(r#"{"telos_id":"t-block","clear_blocker":true,"set_blocker":"oops"}"#);
    assert!(conflict.is_err());

    // Serialization of None omits set_blocker so replay never clears
    let empty_patch = PatchWorkingRequest {
        telos_id: "t-block".into(),
        ..Default::default()
    };
    let wire = serde_json::to_string(&empty_patch).unwrap();
    assert!(!wire.contains("set_blocker"));
}

#[test]
fn string_conditions_auto_id_and_reject_duplicates() {
    let mut cust = test_custodian();
    let req: CreateTriadRequest = serde_json::from_str(
        r#"{
            "origin": "Tests failing",
            "objective": "Fix the build",
            "conditions": ["Build succeeds", {"condition_id": "c1", "description": "Lint clean"}, "Tests pass"]
        }"#,
    )
    .unwrap();
    let rec = cust.create_triad(req).unwrap();
    assert!(!rec.telos_id.is_empty());
    let ids: Vec<&str> = rec
        .telos
        .conditions
        .iter()
        .map(|c| c.condition_id.as_str())
        .collect();
    // Auto-generated IDs skip explicit "c1" so there is no collision
    assert_eq!(ids, vec!["c2", "c1", "c3"]);

    // Duplicate explicit condition_id rejected upfront (T-03)
    let dup_req: CreateTriadRequest = serde_json::from_str(
        r#"{
            "telos_id": "t-dup-cond",
            "origin_summary": "x",
            "objective": "y",
            "conditions": [
                {"condition_id": "check", "description": "Build succeeds"},
                {"condition_id": "check", "description": "Tests pass"}
            ]
        }"#,
    )
    .unwrap();
    assert!(matches!(
        cust.create_triad(dup_req),
        Err(TelostateError::InvalidArgument(_))
    ));

    // Duplicate condition_id rejected on advance_epoch replace_conditions too
    let adv_req: AdvanceEpochRequest = serde_json::from_str(&format!(
        r#"{{
            "telos_id": "{}",
            "new_origin_summary": "next",
            "replace_conditions": [
                {{"condition_id": "dup", "description": "a"}},
                {{"condition_id": "dup", "description": "b"}}
            ]
        }}"#,
        rec.telos_id
    ))
    .unwrap();
    assert!(matches!(
        cust.advance_epoch(adv_req),
        Err(TelostateError::InvalidArgument(_))
    ));
}

#[test]
fn compact_protocol_normalizes_safety_aliases_and_rejects_unknown_keys() {
    use telostate::protocol::handle_compact_line;
    let mut cust = test_custodian();
    let mut seq = 0u64;

    // Shorthand create without protocol/id envelope
    let created = handle_compact_line(
        &mut cust,
        r#"{"op":"create_triad","telosId":"g-alias","origin":"init","objective":"ship","conditions":["ok"]}"#,
        &mut seq,
    );
    assert!(created.ok, "unexpected error: {:?}", created.error);

    // Record evidence via camelCase aliases
    let ev = handle_compact_line(
        &mut cust,
        r#"{"op":"record_evidence","telosId":"g-alias","conditionId":"c1","evidenceRef":"log.txt"}"#,
        &mut seq,
    );
    assert!(ev.ok, "unexpected error: {:?}", ev.error);

    // camelCase baselineRegressed must NOT silently drop to false (T-02)
    let closed = handle_compact_line(
        &mut cust,
        r#"{"op":"try_close","telosId":"g-alias","baselineRegressed":true}"#,
        &mut seq,
    );
    assert!(!closed.ok);
    assert_eq!(closed.error.as_ref().unwrap().code, "baseline_regression");

    // Unknown misspelled key rejected in compact mode
    let bad = handle_compact_line(
        &mut cust,
        r#"{"op":"try_close","telosId":"g-alias","baselineRegresed":true}"#,
        &mut seq,
    );
    assert!(!bad.ok);
    assert_eq!(bad.error.as_ref().unwrap().code, "invalid_argument");

    // Colliding aliases rejected
    let collide = handle_compact_line(
        &mut cust,
        r#"{"op":"try_close","telos_id":"g-alias","telosId":"g-alias"}"#,
        &mut seq,
    );
    assert!(!collide.ok);
    assert_eq!(collide.error.as_ref().unwrap().code, "invalid_argument");

    // Dialogue camelCase replayPolicy=non_replayable preserved & expectedRevision enforced
    let dlg = handle_compact_line(
        &mut cust,
        r#"{"op":"create_dialogue","title":"Investigate"}"#,
        &mut seq,
    );
    assert!(dlg.ok, "unexpected error: {:?}", dlg.error);
    let dlg_id = dlg.result.unwrap()["dialogue_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let task = handle_compact_line(
        &mut cust,
        &format!(
            r#"{{"op":"begin_task","dialogueId":"{dlg_id}","kind":"publish","replayPolicy":"non_replayable"}}"#
        ),
        &mut seq,
    );
    assert!(task.ok, "unexpected error: {:?}", task.error);
    assert_eq!(
        task.result.unwrap()["replay_policy"].as_str(),
        Some("non_replayable")
    );

    let rev_fail = handle_compact_line(
        &mut cust,
        &format!(
            r#"{{"op":"patch_dialogue","dialogueId":"{dlg_id}","title":"Nope","expectedRevision":99}}"#
        ),
        &mut seq,
    );
    assert!(!rev_fail.ok);
    assert_eq!(rev_fail.error.as_ref().unwrap().code, "revision_conflict");

    // message preset populates both payload.text and search_text
    let msg = handle_compact_line(
        &mut cust,
        &format!(r#"{{"op":"message","dialogueId":"{dlg_id}","text":"Build succeeded"}}"#),
        &mut seq,
    );
    assert!(msg.ok, "unexpected error: {:?}", msg.error);
    let m = msg.result.unwrap();
    assert_eq!(m["search_text"].as_str(), Some("Build succeeded"));
    assert_eq!(m["payload"]["text"].as_str(), Some("Build succeeded"));

    // merge_document preserves existing keys and checks expected_revision
    let doc1 = handle_compact_line(
        &mut cust,
        r#"{"op":"put_document","doc_id":"plan","doc_kind":"state","snapshot":{"a":1,"b":2}}"#,
        &mut seq,
    );
    assert!(doc1.ok, "unexpected error: {:?}", doc1.error);
    let doc2 = handle_compact_line(
        &mut cust,
        r#"{"op":"merge_document","docId":"plan","patch":{"b":3,"c":4},"expectedRevision":1}"#,
        &mut seq,
    );
    assert!(doc2.ok, "unexpected error: {:?}", doc2.error);
    assert_eq!(
        doc2.result.unwrap()["snapshot"],
        serde_json::json!({"a": 1, "b": 3, "c": 4})
    );

    // upsert_dialogue without title preserves existing title
    let up = handle_compact_line(
        &mut cust,
        &format!(r#"{{"op":"upsert_dialogue","dialogue_id":"{dlg_id}","meta":{{"p":"high"}}}}"#),
        &mut seq,
    );
    assert!(up.ok, "unexpected error: {:?}", up.error);
    assert_eq!(up.result.unwrap()["title"].as_str(), Some("Investigate"));
}

#[test]
fn duplicate_explicit_entry_id_is_rejected_without_overwrite() {
    use telostate::dialogue::{AppendEntryRequest, CreateDialogueRequest};
    let mut cust = test_custodian();
    cust.create_dialogue(CreateDialogueRequest {
        dialogue_id: "d1".into(),
        ..Default::default()
    })
    .unwrap();
    cust.create_dialogue(CreateDialogueRequest {
        dialogue_id: "d2".into(),
        ..Default::default()
    })
    .unwrap();
    cust.append_entry(AppendEntryRequest {
        dialogue_id: "d1".into(),
        entry_id: Some("dup-ent".into()),
        kind: "message".into(),
        payload: serde_json::json!({"text": "first"}),
        ..Default::default()
    })
    .unwrap();
    let err = cust
        .append_entry(AppendEntryRequest {
            dialogue_id: "d2".into(),
            entry_id: Some("dup-ent".into()),
            kind: "message".into(),
            payload: serde_json::json!({"text": "second"}),
            ..Default::default()
        })
        .unwrap_err();
    assert!(matches!(err, TelostateError::RevisionConflict { .. }));
    assert_eq!(
        cust.get_entry("dup-ent").unwrap().payload["text"].as_str(),
        Some("first")
    );
}
