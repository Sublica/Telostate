use crate::custodian::{
    AdvanceEpochRequest, CreateTriadRequest, Custodian, PatchWorkingRequest, RecordEvidenceRequest,
    RewindRequest, TryCloseRequest,
};
use crate::dialogue::{
    AppendEntryRequest, BeginTaskRequest, BindTaskExternalSessionRequest, CancelTaskRequest,
    CheckoutLeafRequest, CreateDialogueRequest, EnqueueSubmissionRequest, FailTaskRequest,
    ForkDialogueRequest, ListDialoguesRequest, ListDocumentsRequest, ListEntriesRequest,
    ListSubmissionsRequest, ListTasksRequest, MarkTaskInFlightRequest, PatchDialogueRequest,
    PutDocumentRequest, SearchEntriesRequest, SettleTaskRequest, SuspendTaskRequest,
    UpdateEntryRequest, UpdateSubmissionStatusRequest, WakeTaskRequest, now_unix_ms,
};
use crate::{SchemaSpec, TelostateError};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub const PROTOCOL: &str = "telostate.runtime.v1";

#[derive(Debug, Deserialize)]
pub struct RequestEnvelope {
    pub protocol: String,
    pub id: u64,
    pub op: String,
    #[serde(default)]
    pub payload: Value,
}

#[derive(Debug, Serialize)]
pub struct ResponseEnvelope {
    pub protocol: &'static str,
    pub id: u64,
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ErrorBody>,
}

#[derive(Debug, Serialize)]
pub struct ErrorBody {
    pub code: String,
    pub reason: String,
}

#[derive(Deserialize)]
struct TelosIdArgs {
    #[serde(alias = "telosId", alias = "id")]
    telos_id: String,
}

#[derive(Deserialize)]
struct DialogueIdArgs {
    #[serde(alias = "dialogueId", alias = "id")]
    dialogue_id: String,
}

#[derive(Deserialize)]
struct EntryIdArgs {
    #[serde(alias = "entryId", alias = "id")]
    entry_id: String,
}

#[derive(Deserialize)]
struct SubmissionIdArgs {
    #[serde(alias = "submissionId", alias = "id")]
    submission_id: String,
}

#[derive(Deserialize)]
struct TaskIdArgs {
    #[serde(alias = "taskId", alias = "id")]
    task_id: String,
}

#[derive(Default, Deserialize)]
struct RecoverTasksArgs {
    #[serde(default, alias = "nowMs")]
    now_ms: Option<i64>,
}

#[derive(Deserialize)]
struct DocumentKeyArgs {
    #[serde(default, alias = "dialogueId")]
    dialogue_id: String,
    #[serde(alias = "docId")]
    doc_id: String,
}

#[derive(Deserialize)]
struct ListDocumentDeltasArgs {
    #[serde(default, alias = "dialogueId")]
    dialogue_id: String,
    #[serde(alias = "docId")]
    doc_id: String,
    #[serde(default, alias = "sinceRevision")]
    since_revision: u64,
}

#[derive(Deserialize)]
struct MergeDocumentArgs {
    #[serde(default, alias = "dialogueId")]
    dialogue_id: String,
    #[serde(alias = "docId")]
    doc_id: String,
    patch: Value,
    #[serde(default, alias = "expectedRevision")]
    expected_revision: Option<u64>,
    #[serde(default, alias = "docKind")]
    doc_kind: Option<String>,
    #[serde(default, alias = "updatedAtMs")]
    updated_at_ms: Option<i64>,
}

#[derive(Deserialize)]
struct MessageArgs {
    #[serde(alias = "dialogueId")]
    dialogue_id: String,
    text: String,
    #[serde(default, alias = "entryId")]
    entry_id: Option<String>,
    #[serde(default, alias = "actorId")]
    actor_id: Option<String>,
    #[serde(default)]
    index: Option<bool>,
}

#[derive(Deserialize)]
struct SchemaIdArgs {
    schema_id: String,
}

#[derive(Deserialize)]
struct SchemasArgs {
    specs: Vec<SchemaSpec>,
}

#[derive(Deserialize)]
struct BlobArgs {
    digest: String,
}

struct OpSpec {
    op: &'static str,
    fields: &'static [(&'static str, &'static [&'static str])],
    required: &'static [&'static str],
    example: &'static str,
}

const OP_SPECS: &[OpSpec] = &[
    OpSpec {
        op: "describe",
        fields: &[("op", &[])],
        required: &[],
        example: r#"{"op":"describe"}"#,
    },
    OpSpec {
        op: "create_triad",
        fields: &[
            ("telos_id", &["telosId", "id"]),
            ("origin_summary", &["originSummary", "origin"]),
            ("baseline_ref", &["baselineRef"]),
            ("invariants", &[]),
            ("objective", &[]),
            ("conditions", &[]),
            ("initial_focus", &["initialFocus", "focus"]),
            ("max_working_slots", &["maxWorkingSlots", "maxSlots"]),
        ],
        required: &["origin_summary", "objective", "conditions"],
        example: r#"{"op":"create_triad","origin":"Initial state","objective":"Fix build","conditions":["Build succeeds"]}"#,
    },
    OpSpec {
        op: "get_triad",
        fields: &[("telos_id", &["telosId", "id"])],
        required: &["telos_id"],
        example: r#"{"op":"get_triad","telos_id":"g1"}"#,
    },
    OpSpec {
        op: "patch_working",
        fields: &[
            ("telos_id", &["telosId", "id"]),
            ("focus", &[]),
            ("set_blocker", &["setBlocker", "blocker"]),
            ("clear_blocker", &["clearBlocker"]),
            ("put_slots", &["putSlots"]),
            ("drop_slots", &["dropSlots"]),
        ],
        required: &["telos_id"],
        example: r#"{"op":"patch_working","telos_id":"g1","clear_blocker":true}"#,
    },
    OpSpec {
        op: "record_evidence",
        fields: &[
            ("telos_id", &["telosId", "id"]),
            ("condition_id", &["conditionId", "condition"]),
            ("evidence_ref", &["evidenceRef", "ref"]),
            ("evidence_digest", &["evidenceDigest", "digest"]),
        ],
        required: &["telos_id", "condition_id", "evidence_ref"],
        example: r#"{"op":"record_evidence","telos_id":"g1","condition_id":"c1","evidence_ref":"build.log"}"#,
    },
    OpSpec {
        op: "try_close",
        fields: &[
            ("telos_id", &["telosId", "id"]),
            ("baseline_regressed", &["baselineRegressed"]),
        ],
        required: &["telos_id"],
        example: r#"{"op":"try_close","telos_id":"g1","baseline_regressed":false}"#,
    },
    OpSpec {
        op: "rewind_to_origin",
        fields: &[
            ("telos_id", &["telosId", "id"]),
            ("reason", &[]),
            ("clear_condition_evidence", &["clearConditionEvidence"]),
        ],
        required: &["telos_id", "reason"],
        example: r#"{"op":"rewind_to_origin","telos_id":"g1","reason":"reset working cache"}"#,
    },
    OpSpec {
        op: "advance_epoch",
        fields: &[
            ("telos_id", &["telosId", "id"]),
            ("new_origin_summary", &["newOriginSummary", "origin"]),
            ("new_baseline_ref", &["newBaselineRef", "baselineRef"]),
            ("new_invariants", &["newInvariants"]),
            ("updated_objective", &["updatedObjective", "objective"]),
            ("replace_conditions", &["replaceConditions", "conditions"]),
            ("carry_slot_keys", &["carrySlotKeys"]),
        ],
        required: &["telos_id", "new_origin_summary"],
        example: r#"{"op":"advance_epoch","telos_id":"g1","new_origin_summary":"Milestone 1 complete"}"#,
    },
    OpSpec {
        op: "export_anchor",
        fields: &[("telos_id", &["telosId", "id"])],
        required: &["telos_id"],
        example: r#"{"op":"export_anchor","telos_id":"g1"}"#,
    },
    OpSpec {
        op: "list_archives",
        fields: &[("telos_id", &["telosId", "id"])],
        required: &["telos_id"],
        example: r#"{"op":"list_archives","telos_id":"g1"}"#,
    },
    OpSpec {
        op: "create_dialogue",
        fields: &[
            ("dialogue_id", &["dialogueId", "id"]),
            ("title", &[]),
            ("status", &[]),
            ("telos_id", &["telosId"]),
            ("meta", &[]),
            ("created_at_ms", &["createdAtMs"]),
        ],
        required: &[],
        example: r#"{"op":"create_dialogue","title":"Investigation"}"#,
    },
    OpSpec {
        op: "patch_dialogue",
        fields: &[
            ("dialogue_id", &["dialogueId", "id"]),
            ("title", &[]),
            ("status", &[]),
            ("active_leaf_id", &["activeLeafId"]),
            ("telos_id", &["telosId"]),
            ("meta_merge", &["metaMerge"]),
            ("meta_replace", &["metaReplace"]),
            ("expected_revision", &["expectedRevision"]),
            ("updated_at_ms", &["updatedAtMs"]),
        ],
        required: &["dialogue_id"],
        example: r#"{"op":"patch_dialogue","dialogue_id":"d1","title":"Updated","expected_revision":1}"#,
    },
    OpSpec {
        op: "begin_task",
        fields: &[
            ("task_id", &["taskId"]),
            ("dialogue_id", &["dialogueId"]),
            ("parent_task_id", &["parentTaskId"]),
            ("submission_id", &["submissionId"]),
            ("kind", &[]),
            ("actor_id", &["actorId"]),
            ("initial_phase", &["initialPhase"]),
            ("replay_policy", &["replayPolicy"]),
            ("max_attempts", &["maxAttempts"]),
            ("external_session_id", &["externalSessionId"]),
            ("workspace_commit", &["workspaceCommit"]),
            ("watchdog_deadline_ms", &["watchdogDeadlineMs"]),
            ("intent", &[]),
            ("created_at_ms", &["createdAtMs"]),
        ],
        required: &["dialogue_id", "kind"],
        example: r#"{"op":"begin_task","dialogue_id":"d1","kind":"publish","replay_policy":"non_replayable"}"#,
    },
    OpSpec {
        op: "put_document",
        fields: &[
            ("dialogue_id", &["dialogueId"]),
            ("doc_id", &["docId"]),
            ("doc_kind", &["docKind"]),
            ("snapshot", &[]),
            ("delta", &[]),
            ("expected_revision", &["expectedRevision"]),
            ("updated_at_ms", &["updatedAtMs"]),
        ],
        required: &["doc_id", "doc_kind", "snapshot"],
        example: r#"{"op":"put_document","doc_id":"plan","doc_kind":"state","snapshot":{"done":false}}"#,
    },
    OpSpec {
        op: "merge_document",
        fields: &[
            ("dialogue_id", &["dialogueId"]),
            ("doc_id", &["docId"]),
            ("patch", &[]),
            ("expected_revision", &["expectedRevision"]),
            ("doc_kind", &["docKind"]),
            ("updated_at_ms", &["updatedAtMs"]),
        ],
        required: &["doc_id", "patch"],
        example: r#"{"op":"merge_document","doc_id":"plan","patch":{"done":true},"expected_revision":1}"#,
    },
    OpSpec {
        op: "register_schema",
        fields: &[
            ("schema_id", &["schemaId"]),
            ("target", &[]),
            ("validation", &[]),
            ("indexes", &[]),
        ],
        required: &["schema_id", "target"],
        example: r#"{"op":"register_schema","schema_id":"notes","target":{"entry_kind":"note"},"indexes":[{"field_name":"tag","path":"tags","value_kind":"text"}]}"#,
    },
    OpSpec {
        op: "register_schemas",
        fields: &[("specs", &[])],
        required: &["specs"],
        example: r#"{"op":"register_schemas","specs":[{"schema_id":"notes","target":{"entry_kind":"note"}}]}"#,
    },
    OpSpec {
        op: "get_schema",
        fields: &[("schema_id", &["schemaId"])],
        required: &["schema_id"],
        example: r#"{"op":"get_schema","schema_id":"notes"}"#,
    },
    OpSpec {
        op: "list_schemas",
        fields: &[],
        required: &[],
        example: r#"{"op":"list_schemas"}"#,
    },
    OpSpec {
        op: "unregister_schema",
        fields: &[("schema_id", &["schemaId"])],
        required: &["schema_id"],
        example: r#"{"op":"unregister_schema","schema_id":"notes"}"#,
    },
    OpSpec {
        op: "query_by_schema_field",
        fields: &[
            ("schema_id", &["schemaId"]),
            ("field_name", &["fieldName"]),
            ("value", &[]),
            ("dialogue_id", &["dialogueId"]),
            ("limit", &[]),
            ("offset", &[]),
            ("include_payload", &["includePayload"]),
        ],
        required: &["schema_id", "field_name", "value"],
        example: r#"{"op":"query_by_schema_field","schema_id":"notes","field_name":"tag","value":"draft"}"#,
    },
    OpSpec {
        op: "has_blob",
        fields: &[("digest", &["hash"])],
        required: &["digest"],
        example: r#"{"op":"has_blob","digest":"0000000000000000000000000000000000000000000000000000000000000000"}"#,
    },
    OpSpec {
        op: "blobs_dir",
        fields: &[],
        required: &[],
        example: r#"{"op":"blobs_dir"}"#,
    },
    OpSpec {
        op: "message",
        fields: &[
            ("dialogue_id", &["dialogueId"]),
            ("text", &[]),
            ("entry_id", &["entryId"]),
            ("actor_id", &["actorId"]),
            ("index", &[]),
        ],
        required: &["dialogue_id", "text"],
        example: r#"{"op":"message","dialogue_id":"d1","text":"Build succeeded"}"#,
    },
];

fn normalize_payload(op: &str, payload: Value, strict_unknown: bool) -> crate::Result<Value> {
    let Some(spec) = OP_SPECS.iter().find(|s| s.op == op) else {
        return Ok(payload);
    };
    let Value::Object(map) = payload else {
        return Ok(payload);
    };
    let mut out = serde_json::Map::with_capacity(map.len());
    for (k, v) in map {
        let mut matched: Option<&'static str> = None;
        for &(canonical, aliases) in spec.fields {
            if k == canonical || aliases.contains(&k.as_str()) {
                matched = Some(canonical);
                break;
            }
        }
        match matched {
            Some(canonical) => {
                if out.contains_key(canonical) {
                    return Err(TelostateError::InvalidArgument(format!(
                        "conflicting alias for '{canonical}' (via '{k}') in op '{op}'"
                    )));
                }
                out.insert(canonical.to_owned(), v);
            }
            None if strict_unknown => {
                let valid: Vec<&str> = spec.fields.iter().map(|(c, _)| *c).collect();
                let suggestion = nearest_field(&k, spec.fields);
                let hint = match suggestion {
                    Some(s) => format!("; did you mean '{s}'?"),
                    None => String::new(),
                };
                return Err(TelostateError::InvalidArgument(format!(
                    "unknown field '{k}' for op '{op}'{hint} (valid: {})",
                    valid.join(", ")
                )));
            }
            None => {
                out.insert(k, v);
            }
        }
    }
    Ok(Value::Object(out))
}

fn nearest_field(
    needle: &str,
    fields: &[(&'static str, &'static [&'static str])],
) -> Option<&'static str> {
    let n = needle.to_ascii_lowercase().replace('_', "");
    fields.iter().map(|(c, _)| *c).find(|c| {
        let norm = c.to_ascii_lowercase().replace('_', "");
        norm == n || norm.contains(&n) || n.contains(&norm)
    })
}

pub fn handle_line(cust: &mut Custodian, line: &str) -> ResponseEnvelope {
    let parsed: std::result::Result<RequestEnvelope, _> = serde_json::from_str(line);
    let req = match parsed {
        Ok(r) => r,
        Err(e) => return err_env(0, "invalid_request", e.to_string()),
    };
    if req.protocol != PROTOCOL {
        return err_env(
            req.id,
            "protocol_mismatch",
            format!("expected {PROTOCOL}, got {}", req.protocol),
        );
    }
    match dispatch_op_mode(cust, &req.op, req.payload, false) {
        Ok(val) => ResponseEnvelope {
            protocol: PROTOCOL,
            id: req.id,
            ok: true,
            result: Some(val),
            error: None,
        },
        Err(err) => {
            let (code, reason) = map_err(&err);
            err_env(req.id, code, reason)
        }
    }
}

/// Handle a compact NDJSON request line where `protocol` and `id` may be omitted
/// and top-level operation fields may sit directly alongside `op`.
/// Rejects unknown top-level request keys and colliding aliases on known ops.
pub fn handle_compact_line(
    cust: &mut Custodian,
    line: &str,
    next_id: &mut u64,
) -> ResponseEnvelope {
    let value: Value = match serde_json::from_str(line) {
        Ok(v) => v,
        Err(e) => return err_env(0, "invalid_request", e.to_string()),
    };
    let Some(mut obj) = value.as_object().cloned() else {
        return err_env(0, "invalid_request", "request must be a JSON object".into());
    };
    if let Some(proto) = obj.remove("protocol")
        && proto.as_str() != Some(PROTOCOL)
    {
        let id = obj.get("id").and_then(Value::as_u64).unwrap_or(0);
        return err_env(
            id,
            "protocol_mismatch",
            format!("expected {PROTOCOL}, got {proto}"),
        );
    }
    let Some(op) = obj.remove("op").and_then(|v| v.as_str().map(str::to_owned)) else {
        return err_env(0, "invalid_request", "missing string field 'op'".into());
    };
    let id = if let Some(explicit) = obj.remove("id").and_then(|v| v.as_u64()) {
        explicit
    } else {
        *next_id += 1;
        *next_id
    };
    let payload = if obj.len() == 1 && obj.contains_key("payload") {
        obj.remove("payload").unwrap_or(Value::Null)
    } else {
        Value::Object(obj)
    };
    match dispatch_op_mode(cust, &op, payload, true) {
        Ok(val) => ResponseEnvelope {
            protocol: PROTOCOL,
            id,
            ok: true,
            result: Some(val),
            error: None,
        },
        Err(err) => {
            let (code, reason) = map_err(&err);
            err_env(id, code, reason)
        }
    }
}

pub fn dispatch_compact_op(cust: &mut Custodian, op: &str, payload: Value) -> crate::Result<Value> {
    dispatch_op_mode(cust, op, payload, true)
}

fn dispatch_op_mode(
    cust: &mut Custodian,
    op: &str,
    payload: Value,
    strict_unknown: bool,
) -> crate::Result<Value> {
    let payload = normalize_payload(op, payload, strict_unknown)?;
    match op {
        "describe" => {
            let target = payload.get("op").and_then(Value::as_str);
            if let Some(name) = target {
                let spec = OP_SPECS.iter().find(|s| s.op == name).ok_or_else(|| {
                    TelostateError::InvalidArgument(format!("unsupported_operation: {name}"))
                })?;
                let fields: Vec<Value> = spec
                    .fields
                    .iter()
                    .map(|(f, aliases)| json!({"name": f, "aliases": aliases, "required": spec.required.contains(f)}))
                    .collect();
                return Ok(json!({
                    "protocol": PROTOCOL,
                    "engine": "telostate",
                    "version": env!("CARGO_PKG_VERSION"),
                    "op": spec.op,
                    "fields": fields,
                    "example": spec.example,
                }));
            }
            let ops: Vec<&str> = OP_SPECS.iter().map(|s| s.op).collect();
            Ok(json!({
                "protocol": PROTOCOL,
                "engine": "telostate",
                "version": env!("CARGO_PKG_VERSION"),
                "compact_ops": ops,
            }))
        }
        // Triad operations
        "create_triad" => {
            let req: CreateTriadRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.create_triad(req)?)?)
        }
        "get_triad" => {
            let args: TelosIdArgs = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.store.get_triad(&args.telos_id)?)?)
        }
        "patch_working" => {
            let req: PatchWorkingRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.patch_working(req)?)?)
        }
        "record_evidence" => {
            let req: RecordEvidenceRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.record_evidence(req)?)?)
        }
        "try_close" => {
            let req: TryCloseRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.try_close(req)?)?)
        }
        "rewind_to_origin" => {
            let req: RewindRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.rewind_to_origin(req)?)?)
        }
        "advance_epoch" => {
            let req: AdvanceEpochRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.advance_epoch(req)?)?)
        }
        "export_anchor" => {
            let args: TelosIdArgs = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.export_anchor(&args.telos_id)?)?)
        }
        "list_archives" => {
            let args: TelosIdArgs = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(
                cust.store.list_archives(&args.telos_id)?,
            )?)
        }
        "register_schema" => {
            let spec: SchemaSpec = serde_json::from_value(payload)
                .map_err(|e| TelostateError::InvalidArgument(e.to_string()))?;
            cust.register_schema(&spec)?;
            Ok(json!({"registered": true}))
        }
        "register_schemas" => {
            let args: SchemasArgs = serde_json::from_value(payload)
                .map_err(|e| TelostateError::InvalidArgument(e.to_string()))?;
            cust.register_schemas(&args.specs)?;
            Ok(json!({"registered": args.specs.len()}))
        }
        "get_schema" => {
            let args: SchemaIdArgs = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.get_schema(&args.schema_id)?)?)
        }
        "list_schemas" => Ok(serde_json::to_value(cust.list_schemas()?)?),
        "unregister_schema" => {
            let args: SchemaIdArgs = serde_json::from_value(payload)?;
            Ok(json!({"deleted": cust.unregister_schema(&args.schema_id)?}))
        }
        "query_by_schema_field" => Ok(serde_json::to_value(
            cust.query_by_schema_field(serde_json::from_value(payload)?)?,
        )?),
        "has_blob" => {
            let args: BlobArgs = serde_json::from_value(payload)?;
            Ok(json!({"exists": cust.has_blob(&args.digest)?}))
        }
        "blobs_dir" => Ok(json!({"blobs_dir": serde_json::to_value(cust.blobs_dir())?})),
        // Dialogue runtime operations
        "create_dialogue" => {
            let req: CreateDialogueRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.create_dialogue(req)?)?)
        }
        "upsert_dialogue" => {
            if let Some(obj) = payload.as_object()
                && !obj.contains_key("title")
                && let Some(id) = obj
                    .get("dialogue_id")
                    .or_else(|| obj.get("dialogueId"))
                    .and_then(Value::as_str)
                && cust.get_dialogue(id).is_ok()
            {
                let patch = PatchDialogueRequest {
                    dialogue_id: id.to_owned(),
                    status: obj
                        .get("status")
                        .and_then(|v| serde_json::from_value(v.clone()).ok()),
                    telos_id: obj
                        .get("telos_id")
                        .or_else(|| obj.get("telosId"))
                        .map(|v| serde_json::from_value(v.clone()))
                        .transpose()?,
                    meta_merge: obj.get("meta").cloned(),
                    updated_at_ms: obj
                        .get("created_at_ms")
                        .or_else(|| obj.get("createdAtMs"))
                        .and_then(Value::as_i64),
                    ..Default::default()
                };
                return Ok(serde_json::to_value(cust.patch_dialogue(patch)?)?);
            }
            let req: CreateDialogueRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.upsert_dialogue(req)?)?)
        }
        "get_dialogue" => {
            let args: DialogueIdArgs = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.get_dialogue(&args.dialogue_id)?)?)
        }
        "list_dialogues" => {
            let req: ListDialoguesRequest = if payload.is_null() {
                ListDialoguesRequest::default()
            } else {
                serde_json::from_value(payload)?
            };
            Ok(serde_json::to_value(cust.list_dialogues(req)?)?)
        }
        "patch_dialogue" => {
            let req: PatchDialogueRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.patch_dialogue(req)?)?)
        }
        "delete_dialogue" => {
            let args: DialogueIdArgs = serde_json::from_value(payload)?;
            Ok(json!({ "deleted": cust.delete_dialogue(&args.dialogue_id)? }))
        }
        "append_entry" => {
            let req: AppendEntryRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.append_entry(req)?)?)
        }
        "message" => {
            let args: MessageArgs = serde_json::from_value(payload)?;
            let search_text = if args.index.unwrap_or(true) {
                args.text.clone()
            } else {
                String::new()
            };
            let req = AppendEntryRequest {
                dialogue_id: args.dialogue_id,
                entry_id: args.entry_id,
                kind: "message".into(),
                actor_id: args.actor_id,
                search_text,
                payload: json!({ "text": args.text }),
                ..Default::default()
            };
            Ok(serde_json::to_value(cust.append_entry(req)?)?)
        }
        "update_entry" => {
            let req: UpdateEntryRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.update_entry(req)?)?)
        }
        "get_entry" => {
            let args: EntryIdArgs = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.get_entry(&args.entry_id)?)?)
        }
        "list_entries" => {
            let req: ListEntriesRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.list_entries(req)?)?)
        }
        "search_entries" => {
            let req: SearchEntriesRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.search_entries(req)?)?)
        }
        "checkout_leaf" => {
            let req: CheckoutLeafRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.checkout_leaf_at(req)?)?)
        }
        "fork_dialogue" => {
            let req: ForkDialogueRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.fork_dialogue(req)?)?)
        }
        "rebuild_index" => Ok(serde_json::to_value(cust.rebuild_index_from_jsonl()?)?),
        "enqueue_submission" => {
            let req: EnqueueSubmissionRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.enqueue_submission(req)?)?)
        }
        "update_submission" => {
            let req: UpdateSubmissionStatusRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.update_submission_status(req)?)?)
        }
        "get_submission" => {
            let args: SubmissionIdArgs = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(
                cust.get_submission(&args.submission_id)?,
            )?)
        }
        "list_submissions" => {
            let req: ListSubmissionsRequest = if payload.is_null() {
                ListSubmissionsRequest::default()
            } else {
                serde_json::from_value(payload)?
            };
            Ok(serde_json::to_value(cust.list_submissions(req)?)?)
        }
        "begin_task" => {
            let req: BeginTaskRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.begin_task(req)?)?)
        }
        "mark_task_in_flight" => {
            let req: MarkTaskInFlightRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.mark_task_in_flight(req)?)?)
        }
        "bind_task_session" => {
            let req: BindTaskExternalSessionRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.bind_task_external_session(req)?)?)
        }
        "suspend_task" => {
            let req: SuspendTaskRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.suspend_task(req)?)?)
        }
        "wake_task" => {
            let req: WakeTaskRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.wake_task(req)?)?)
        }
        "settle_task" => {
            let req: SettleTaskRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.settle_task(req)?)?)
        }
        "fail_task" => {
            let req: FailTaskRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.fail_task(req)?)?)
        }
        "cancel_task" => {
            let req: CancelTaskRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.cancel_task(req)?)?)
        }
        "get_task" => {
            let args: TaskIdArgs = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.get_task(&args.task_id)?)?)
        }
        "list_tasks" => {
            let req: ListTasksRequest = if payload.is_null() {
                ListTasksRequest::default()
            } else {
                serde_json::from_value(payload)?
            };
            Ok(serde_json::to_value(cust.list_tasks(req)?)?)
        }
        "recover_tasks" => {
            let args: RecoverTasksArgs = if payload.is_null() {
                RecoverTasksArgs::default()
            } else {
                serde_json::from_value(payload)?
            };
            let now_ms = args.now_ms.unwrap_or_else(now_unix_ms);
            Ok(serde_json::to_value(cust.recover_tasks_on_boot(now_ms)?)?)
        }
        "put_document" => {
            let req: PutDocumentRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.put_document(req)?)?)
        }
        "merge_document" => {
            let args: MergeDocumentArgs = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.store.merge_document(
                &args.dialogue_id,
                &args.doc_id,
                args.patch,
                args.expected_revision,
                args.doc_kind,
                args.updated_at_ms,
            )?)?)
        }
        "get_document" => {
            let args: DocumentKeyArgs = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(
                cust.get_document(&args.dialogue_id, &args.doc_id)?,
            )?)
        }
        "list_documents" => {
            let req: ListDocumentsRequest = if payload.is_null() {
                ListDocumentsRequest::default()
            } else {
                serde_json::from_value(payload)?
            };
            Ok(serde_json::to_value(cust.list_documents(req)?)?)
        }
        "list_document_deltas" => {
            let args: ListDocumentDeltasArgs = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.list_document_deltas(
                &args.dialogue_id,
                &args.doc_id,
                args.since_revision,
            )?)?)
        }
        "delete_document" => {
            let args: DocumentKeyArgs = serde_json::from_value(payload)?;
            Ok(json!({
                "deleted": cust.delete_document(&args.dialogue_id, &args.doc_id)?
            }))
        }
        other => Err(TelostateError::InvalidArgument(format!(
            "unsupported_operation: {other}"
        ))),
    }
}

fn map_err(err: &TelostateError) -> (&'static str, String) {
    match err {
        TelostateError::NotFound(_) => ("not_found", err.to_string()),
        TelostateError::OriginImmutable(_) => ("origin_immutable", err.to_string()),
        TelostateError::TerminalState { .. } => ("terminal_state", err.to_string()),
        TelostateError::EvidenceRequired(_) => ("evidence_required", err.to_string()),
        TelostateError::BaselineRegression(_) => ("baseline_regression", err.to_string()),
        TelostateError::UnsatisfiedConditions(_) => ("unsatisfied_conditions", err.to_string()),
        TelostateError::RevisionConflict { .. } => ("revision_conflict", err.to_string()),
        TelostateError::InvalidStateTransition { .. } => {
            ("invalid_state_transition", err.to_string())
        }
        TelostateError::InvalidArgument(m) if m.starts_with("unsupported_operation:") => {
            ("unsupported_operation", m.clone())
        }
        TelostateError::InvalidArgument(_) => ("invalid_argument", err.to_string()),
        TelostateError::SchemaValidation { .. } => ("schema_validation_failed", err.to_string()),
        TelostateError::Storage(_) => ("storage_error", err.to_string()),
        TelostateError::Io(_) => ("io_error", err.to_string()),
        TelostateError::Serialization(_) => ("invalid_payload", err.to_string()),
    }
}

fn err_env(id: u64, code: &str, reason: String) -> ResponseEnvelope {
    ResponseEnvelope {
        protocol: PROTOCOL,
        id,
        ok: false,
        result: None,
        error: Some(ErrorBody {
            code: code.into(),
            reason,
        }),
    }
}
