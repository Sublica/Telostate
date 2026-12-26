use crate::TelostateError;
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
    telos_id: String,
}

#[derive(Deserialize)]
struct DialogueIdArgs {
    dialogue_id: String,
}

#[derive(Deserialize)]
struct EntryIdArgs {
    entry_id: String,
}

#[derive(Deserialize)]
struct SubmissionIdArgs {
    submission_id: String,
}

#[derive(Deserialize)]
struct TaskIdArgs {
    task_id: String,
}

#[derive(Default, Deserialize)]
struct RecoverTasksArgs {
    #[serde(default)]
    now_ms: Option<i64>,
}

#[derive(Deserialize)]
struct DocumentKeyArgs {
    #[serde(default)]
    dialogue_id: String,
    doc_id: String,
}

#[derive(Deserialize)]
struct ListDocumentDeltasArgs {
    #[serde(default)]
    dialogue_id: String,
    doc_id: String,
    #[serde(default)]
    since_revision: u64,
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
    match dispatch_op(cust, &req.op, req.payload) {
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

fn dispatch_op(cust: &mut Custodian, op: &str, payload: Value) -> crate::Result<Value> {
    match op {
        "describe" => Ok(json!({
            "protocol": PROTOCOL,
            "engine": "telostate",
            "version": env!("CARGO_PKG_VERSION"),
        })),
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
        // Dialogue runtime operations
        "create_dialogue" => {
            let req: CreateDialogueRequest = serde_json::from_value(payload)?;
            Ok(serde_json::to_value(cust.create_dialogue(req)?)?)
        }
        "upsert_dialogue" => {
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
