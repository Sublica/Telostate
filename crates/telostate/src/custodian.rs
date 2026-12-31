use crate::dialogue::{
    AppendEntryRequest, BeginTaskRequest, BindTaskExternalSessionRequest, BlobRef,
    BootRecoveryReport, CancelTaskRequest, CheckoutLeafRequest, CreateDialogueRequest, Dialogue,
    Document, DocumentDelta, EnqueueSubmissionRequest, Entry, FailTaskRequest, ForkDialogueRequest,
    ForkDialogueResult, ListDialoguesRequest, ListDocumentsRequest, ListEntriesRequest,
    ListSubmissionsRequest, ListTasksRequest, MarkTaskInFlightRequest, PatchDialogueRequest,
    PutDocumentRequest, RebuildReport, SearchEntriesRequest, SettleTaskRequest, Submission,
    SuspendTaskRequest, Task, UpdateEntryRequest, UpdateSubmissionStatusRequest, WakeTaskRequest,
    deserialize_double_option, generate_id, now_unix_ms,
};
use crate::model::{
    AnchorProjection, ArchivedEpoch, ClosureCondition, DEFAULT_MAX_WORKING_SLOTS, OriginState,
    TelosSpec, TriadRecord, TriadStatus, WorkingState,
};
use crate::store::{Store, insert_epoch_archive, read_triad, upsert_triad};
use crate::{BlobPool, QueryBySchemaFieldRequest, SchemaProjectionMatch, SchemaSpec};
use crate::{Result, TelostateError};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConditionInput {
    #[serde(default, alias = "conditionId", alias = "id")]
    pub condition_id: String,
    #[serde(alias = "desc")]
    pub description: String,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ConditionItem {
    Text(String),
    Full(ConditionInput),
}

fn deserialize_conditions<'de, D>(
    deserializer: D,
) -> std::result::Result<Vec<ConditionInput>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let items: Vec<ConditionItem> = Vec::deserialize(deserializer)?;
    Ok(items
        .into_iter()
        .map(|item| match item {
            ConditionItem::Text(description) => ConditionInput {
                condition_id: String::new(),
                description,
            },
            ConditionItem::Full(input) => input,
        })
        .collect())
}

fn deserialize_optional_conditions<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Vec<ConditionInput>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt: Option<Vec<ConditionItem>> = Option::deserialize(deserializer)?;
    Ok(opt.map(|items| {
        items
            .into_iter()
            .map(|item| match item {
                ConditionItem::Text(description) => ConditionInput {
                    condition_id: String::new(),
                    description,
                },
                ConditionItem::Full(input) => input,
            })
            .collect()
    }))
}

fn normalize_conditions(
    inputs: Vec<ConditionInput>,
    empty_err: &str,
) -> Result<Vec<ClosureCondition>> {
    if inputs.is_empty() {
        return Err(TelostateError::InvalidArgument(empty_err.into()));
    }
    let mut explicit_ids: HashSet<String> = HashSet::new();
    for c in &inputs {
        let id = c.condition_id.trim();
        if !id.is_empty() && !explicit_ids.insert(id.to_owned()) {
            return Err(TelostateError::InvalidArgument(format!(
                "duplicate condition_id: {id}"
            )));
        }
    }
    let mut seen: HashSet<String> = HashSet::new();
    let mut next_idx: usize = 1;
    let mut out = Vec::with_capacity(inputs.len());
    for c in inputs {
        if c.description.trim().is_empty() {
            return Err(TelostateError::InvalidArgument(
                "condition description must not be empty".into(),
            ));
        }
        let condition_id = if c.condition_id.trim().is_empty() {
            loop {
                let candidate = format!("c{next_idx}");
                next_idx += 1;
                if !explicit_ids.contains(&candidate) && !seen.contains(&candidate) {
                    break candidate;
                }
            }
        } else {
            c.condition_id.trim().to_owned()
        };
        if !seen.insert(condition_id.clone()) {
            return Err(TelostateError::InvalidArgument(format!(
                "duplicate condition_id: {condition_id}"
            )));
        }
        out.push(ClosureCondition {
            condition_id,
            description: c.description,
            satisfied: false,
            evidence_ref: None,
            evidence_digest: None,
        });
    }
    Ok(out)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateTriadRequest {
    #[serde(default, alias = "telosId", alias = "id")]
    pub telos_id: String,
    #[serde(alias = "originSummary", alias = "origin")]
    pub origin_summary: String,
    #[serde(default, alias = "baselineRef")]
    pub baseline_ref: Option<String>,
    #[serde(default)]
    pub invariants: Vec<String>,
    pub objective: String,
    #[serde(deserialize_with = "deserialize_conditions")]
    pub conditions: Vec<ConditionInput>,
    #[serde(default, alias = "initialFocus", alias = "focus")]
    pub initial_focus: Option<String>,
    #[serde(default, alias = "maxWorkingSlots", alias = "maxSlots")]
    pub max_working_slots: Option<usize>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct PatchWorkingRequest {
    pub telos_id: String,
    #[serde(default)]
    pub focus: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub set_blocker: Option<Option<String>>,
    #[serde(default)]
    pub put_slots: BTreeMap<String, String>,
    #[serde(default)]
    pub drop_slots: Vec<String>,
}

impl<'de> Deserialize<'de> for PatchWorkingRequest {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct Wire {
            #[serde(alias = "telosId", alias = "id")]
            telos_id: String,
            #[serde(default)]
            focus: Option<String>,
            #[serde(
                default,
                alias = "setBlocker",
                alias = "blocker",
                deserialize_with = "deserialize_double_option"
            )]
            set_blocker: Option<Option<String>>,
            #[serde(default, alias = "clearBlocker")]
            clear_blocker: bool,
            #[serde(default, alias = "putSlots")]
            put_slots: BTreeMap<String, String>,
            #[serde(default, alias = "dropSlots")]
            drop_slots: Vec<String>,
        }
        let wire = Wire::deserialize(deserializer)?;
        if wire.clear_blocker && matches!(wire.set_blocker, Some(Some(_))) {
            return Err(serde::de::Error::custom(
                "cannot specify both clear_blocker and a non-null set_blocker",
            ));
        }
        let set_blocker = if wire.clear_blocker {
            Some(None)
        } else {
            wire.set_blocker
        };
        Ok(Self {
            telos_id: wire.telos_id,
            focus: wire.focus,
            set_blocker,
            put_slots: wire.put_slots,
            drop_slots: wire.drop_slots,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordEvidenceRequest {
    #[serde(alias = "telosId", alias = "id")]
    pub telos_id: String,
    #[serde(alias = "conditionId", alias = "condition")]
    pub condition_id: String,
    #[serde(alias = "evidenceRef", alias = "ref")]
    pub evidence_ref: String,
    #[serde(default, alias = "evidenceDigest", alias = "digest")]
    pub evidence_digest: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TryCloseRequest {
    #[serde(alias = "telosId", alias = "id")]
    pub telos_id: String,
    #[serde(default, alias = "baselineRegressed")]
    pub baseline_regressed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RewindRequest {
    #[serde(alias = "telosId", alias = "id")]
    pub telos_id: String,
    pub reason: String,
    #[serde(default, alias = "clearConditionEvidence")]
    pub clear_condition_evidence: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdvanceEpochRequest {
    #[serde(alias = "telosId", alias = "id")]
    pub telos_id: String,
    #[serde(alias = "newOriginSummary", alias = "origin")]
    pub new_origin_summary: String,
    #[serde(default, alias = "newBaselineRef", alias = "baselineRef")]
    pub new_baseline_ref: Option<String>,
    #[serde(default, alias = "newInvariants")]
    pub new_invariants: Option<Vec<String>>,
    #[serde(default, alias = "updatedObjective", alias = "objective")]
    pub updated_objective: Option<String>,
    #[serde(
        default,
        alias = "replaceConditions",
        alias = "conditions",
        deserialize_with = "deserialize_optional_conditions"
    )]
    pub replace_conditions: Option<Vec<ConditionInput>>,
    #[serde(default, alias = "carrySlotKeys")]
    pub carry_slot_keys: Vec<String>,
}

pub struct Custodian {
    pub store: Store,
}

impl Custodian {
    pub fn new(store: Store) -> Self {
        Self { store }
    }

    pub fn create_triad(&mut self, req: CreateTriadRequest) -> Result<TriadRecord> {
        let conditions = normalize_conditions(
            req.conditions,
            "telos requires at least one closure condition",
        )?;
        let telos_id = if req.telos_id.trim().is_empty() {
            generate_id("telos", now_unix_ms())
        } else {
            req.telos_id
        };
        let origin = OriginState {
            epoch: 1,
            summary: req.origin_summary,
            baseline_ref: req.baseline_ref,
            invariants: req.invariants,
        };
        let focus = req.initial_focus.unwrap_or_else(|| req.objective.clone());
        let working = WorkingState::new(
            focus,
            req.max_working_slots.unwrap_or(DEFAULT_MAX_WORKING_SLOTS),
        );
        let telos = TelosSpec {
            objective: req.objective,
            revision: 1,
            conditions,
        };
        let rec = TriadRecord {
            telos_id: telos_id.clone(),
            status: TriadStatus::Active,
            origin,
            working,
            telos,
        };

        self.store.with_immediate_tx(|tx| {
            if read_triad(tx, &telos_id)?.is_some() {
                return Err(TelostateError::OriginImmutable(telos_id));
            }
            upsert_triad(tx, &rec)?;
            Ok(rec)
        })
    }

    pub fn patch_working(&mut self, req: PatchWorkingRequest) -> Result<TriadRecord> {
        self.store.with_immediate_tx(|tx| {
            let mut rec = load_mutable_triad(tx, &req.telos_id)?;
            if let Some(focus) = req.focus {
                rec.working.focus = focus;
            }
            if let Some(blocker_opt) = req.set_blocker {
                rec.working.blocker = blocker_opt;
                rec.status = if rec.working.blocker.is_some() {
                    TriadStatus::Waiting
                } else {
                    TriadStatus::Active
                };
            }
            for k in &req.drop_slots {
                rec.working.slots.remove(k);
            }
            for (k, v) in req.put_slots {
                rec.working.put_slot(k, v);
            }
            upsert_triad(tx, &rec)?;
            Ok(rec)
        })
    }

    pub fn record_evidence(&mut self, req: RecordEvidenceRequest) -> Result<TriadRecord> {
        if req.evidence_ref.trim().is_empty() {
            return Err(TelostateError::EvidenceRequired(req.condition_id));
        }
        self.store.with_immediate_tx(|tx| {
            let mut rec = load_mutable_triad(tx, &req.telos_id)?;
            let cond = rec
                .telos
                .conditions
                .iter_mut()
                .find(|c| c.condition_id == req.condition_id)
                .ok_or_else(|| {
                    TelostateError::NotFound(format!("condition {}", req.condition_id))
                })?;
            cond.satisfied = true;
            cond.evidence_ref = Some(req.evidence_ref);
            cond.evidence_digest = req.evidence_digest;
            upsert_triad(tx, &rec)?;
            Ok(rec)
        })
    }

    pub fn try_close(&mut self, req: TryCloseRequest) -> Result<TriadRecord> {
        self.store.with_immediate_tx(|tx| {
            let mut rec = load_mutable_triad(tx, &req.telos_id)?;
            if req.baseline_regressed {
                return Err(TelostateError::BaselineRegression(req.telos_id));
            }
            let missing: Vec<String> = rec
                .telos
                .conditions
                .iter()
                .filter(|c| {
                    !c.satisfied
                        || c.evidence_ref
                            .as_deref()
                            .is_none_or(|s| s.trim().is_empty())
                })
                .map(|c| c.condition_id.clone())
                .collect();
            if !missing.is_empty() {
                return Err(TelostateError::UnsatisfiedConditions(missing));
            }
            rec.working.blocker = None;
            rec.status = TriadStatus::Closed;
            upsert_triad(tx, &rec)?;
            Ok(rec)
        })
    }

    pub fn rewind_to_origin(&mut self, req: RewindRequest) -> Result<TriadRecord> {
        self.store.with_immediate_tx(|tx| {
            let mut rec = load_mutable_triad(tx, &req.telos_id)?;
            rec.working.slots.clear();
            rec.working.blocker = None;
            rec.working.rewind_count += 1;
            rec.working.focus = format!(
                "rewound to epoch {} origin: {}",
                rec.origin.epoch, req.reason
            );
            if req.clear_condition_evidence {
                for c in &mut rec.telos.conditions {
                    c.satisfied = false;
                    c.evidence_ref = None;
                    c.evidence_digest = None;
                }
            }
            rec.status = TriadStatus::Active;
            upsert_triad(tx, &rec)?;
            Ok(rec)
        })
    }

    pub fn advance_epoch(&mut self, req: AdvanceEpochRequest) -> Result<TriadRecord> {
        self.store.with_immediate_tx(|tx| {
            let mut rec = read_triad(tx, &req.telos_id)?
                .ok_or_else(|| TelostateError::NotFound(format!("triad {}", req.telos_id)))?;
            if rec.status == TriadStatus::Abandoned {
                return Err(TelostateError::TerminalState {
                    id: rec.telos_id,
                    status: rec.status.as_str().into(),
                });
            }

            let archive = ArchivedEpoch {
                telos_id: rec.telos_id.clone(),
                epoch: rec.origin.epoch,
                origin: rec.origin.clone(),
                final_working: rec.working.clone(),
                telos_snapshot: rec.telos.clone(),
            };
            insert_epoch_archive(tx, &archive)?;

            let next_epoch = rec.origin.epoch + 1;
            rec.origin = OriginState {
                epoch: next_epoch,
                summary: req.new_origin_summary,
                baseline_ref: req.new_baseline_ref.or(rec.origin.baseline_ref),
                invariants: req.new_invariants.unwrap_or(rec.origin.invariants),
            };

            let mut next_working =
                WorkingState::new(rec.telos.objective.clone(), rec.working.max_slots);
            for k in &req.carry_slot_keys {
                if let Some(slot) = rec.working.slots.get(k) {
                    next_working.put_slot(k.clone(), slot.value.clone());
                }
            }
            rec.working = next_working;

            if let Some(obj) = req.updated_objective {
                rec.telos.objective = obj;
                rec.telos.revision += 1;
                rec.working.focus = rec.telos.objective.clone();
            }
            if let Some(conds) = req.replace_conditions {
                rec.telos.conditions =
                    normalize_conditions(conds, "replace_conditions must not be empty")?;
                rec.telos.revision += 1;
            }
            rec.status = TriadStatus::Active;

            upsert_triad(tx, &rec)?;
            Ok(rec)
        })
    }

    pub fn export_anchor(&self, telos_id: &str) -> Result<AnchorProjection> {
        let rec = self.store.get_triad(telos_id)?;
        let unsatisfied_conditions = rec
            .telos
            .conditions
            .iter()
            .filter(|c| !c.satisfied)
            .map(|c| c.condition_id.clone())
            .collect();
        Ok(AnchorProjection {
            anchor_id: rec.telos_id,
            epoch: rec.origin.epoch,
            status: rec.status,
            origin_hint: rec.origin.summary,
            baseline_ref: rec.origin.baseline_ref,
            goal_hint: rec.telos.objective,
            working_summary: rec.working.compact_summary(),
            unsatisfied_conditions,
        })
    }

    // ------------------------------------------------------------------------
    // Dialogue Runtime Primitives (delegated to Store)
    // ------------------------------------------------------------------------

    pub fn register_schema(&mut self, spec: &SchemaSpec) -> Result<()> {
        self.store.register_schema(spec)
    }

    pub fn register_schemas(&mut self, specs: &[SchemaSpec]) -> Result<()> {
        self.store.register_schemas(specs)
    }

    pub fn get_schema(&self, schema_id: &str) -> Result<SchemaSpec> {
        self.store.get_schema(schema_id)
    }

    pub fn list_schemas(&self) -> Result<Vec<SchemaSpec>> {
        self.store.list_schemas()
    }

    pub fn unregister_schema(&mut self, schema_id: &str) -> Result<bool> {
        self.store.unregister_schema(schema_id)
    }

    pub fn query_by_schema_field(
        &self,
        req: QueryBySchemaFieldRequest,
    ) -> Result<Vec<SchemaProjectionMatch>> {
        self.store.query_by_schema_field(req)
    }

    pub fn blob_pool(&self) -> Option<&BlobPool> {
        self.store.blob_pool()
    }

    pub fn blobs_dir(&self) -> Option<&Path> {
        self.store.blobs_dir()
    }

    pub fn blob_path(&self, hash: &str) -> Result<Option<PathBuf>> {
        self.store.blob_path(hash)
    }

    pub fn has_blob(&self, hash: &str) -> Result<bool> {
        self.store.has_blob(hash)
    }

    pub fn put_blob_reader<R: std::io::Read>(
        &self,
        reader: R,
        media_type: &str,
    ) -> Result<BlobRef> {
        self.store.put_blob_reader(reader, media_type)
    }

    pub fn put_blob(&self, bytes: &[u8], media_type: &str) -> Result<BlobRef> {
        self.store.put_blob(bytes, media_type)
    }

    pub fn get_blob(&self, digest: &str) -> Result<Vec<u8>> {
        self.store.get_blob(digest)
    }

    pub fn create_dialogue(&mut self, req: CreateDialogueRequest) -> Result<Dialogue> {
        self.store.create_dialogue(req)
    }

    pub fn upsert_dialogue(&mut self, req: CreateDialogueRequest) -> Result<Dialogue> {
        self.store.upsert_dialogue(req)
    }

    pub fn get_dialogue(&self, dialogue_id: &str) -> Result<Dialogue> {
        self.store.get_dialogue(dialogue_id)
    }

    pub fn list_dialogues(&self, req: ListDialoguesRequest) -> Result<Vec<Dialogue>> {
        self.store.list_dialogues(req)
    }

    pub fn patch_dialogue(&mut self, req: PatchDialogueRequest) -> Result<Dialogue> {
        self.store.patch_dialogue(req)
    }

    pub fn delete_dialogue(&mut self, dialogue_id: &str) -> Result<bool> {
        self.store.delete_dialogue(dialogue_id)
    }

    pub fn append_entry(&mut self, req: AppendEntryRequest) -> Result<Entry> {
        self.store.append_entry(req)
    }

    pub fn update_entry(&mut self, req: UpdateEntryRequest) -> Result<Entry> {
        self.store.update_entry(req)
    }

    pub fn finalize_entry(&mut self, req: UpdateEntryRequest) -> Result<Entry> {
        self.store.finalize_entry(req)
    }

    pub fn get_entry(&self, entry_id: &str) -> Result<Entry> {
        self.store.get_entry(entry_id)
    }

    pub fn list_entries(&self, req: ListEntriesRequest) -> Result<Vec<Entry>> {
        self.store.list_entries(req)
    }

    pub fn checkout_leaf(
        &mut self,
        dialogue_id: &str,
        leaf_id: Option<String>,
    ) -> Result<Dialogue> {
        self.store.checkout_leaf(dialogue_id, leaf_id)
    }

    pub fn checkout_leaf_at(&mut self, req: CheckoutLeafRequest) -> Result<Dialogue> {
        self.store.checkout_leaf_at(req)
    }

    pub fn fork_dialogue(&mut self, req: ForkDialogueRequest) -> Result<ForkDialogueResult> {
        self.store.fork_dialogue(req)
    }

    pub fn search_entries(&self, req: SearchEntriesRequest) -> Result<Vec<Entry>> {
        self.store.search_entries(req)
    }

    pub fn rebuild_index_from_jsonl(&mut self) -> Result<RebuildReport> {
        self.store.rebuild_index_from_jsonl()
    }

    pub fn enqueue_submission(&mut self, req: EnqueueSubmissionRequest) -> Result<Submission> {
        self.store.enqueue_submission(req)
    }

    pub fn update_submission_status(
        &mut self,
        req: UpdateSubmissionStatusRequest,
    ) -> Result<Submission> {
        self.store.update_submission_status(req)
    }

    pub fn get_submission(&self, submission_id: &str) -> Result<Submission> {
        self.store.get_submission(submission_id)
    }

    pub fn list_submissions(&self, req: ListSubmissionsRequest) -> Result<Vec<Submission>> {
        self.store.list_submissions(req)
    }

    pub fn begin_task(&mut self, req: BeginTaskRequest) -> Result<Task> {
        self.store.begin_task(req)
    }

    pub fn mark_task_in_flight(&mut self, req: MarkTaskInFlightRequest) -> Result<Task> {
        self.store.mark_task_in_flight(req)
    }

    pub fn bind_task_external_session(
        &mut self,
        req: BindTaskExternalSessionRequest,
    ) -> Result<Task> {
        self.store.bind_task_external_session(req)
    }

    pub fn suspend_task(&mut self, req: SuspendTaskRequest) -> Result<Task> {
        self.store.suspend_task(req)
    }

    pub fn wake_task(&mut self, req: WakeTaskRequest) -> Result<Task> {
        self.store.wake_task(req)
    }

    pub fn settle_task(&mut self, req: SettleTaskRequest) -> Result<Task> {
        self.store.settle_task(req)
    }

    pub fn fail_task(&mut self, req: FailTaskRequest) -> Result<Task> {
        self.store.fail_task(req)
    }

    pub fn cancel_task(&mut self, req: CancelTaskRequest) -> Result<Task> {
        self.store.cancel_task(req)
    }

    pub fn get_task(&self, task_id: &str) -> Result<Task> {
        self.store.get_task(task_id)
    }

    pub fn list_tasks(&self, req: ListTasksRequest) -> Result<Vec<Task>> {
        self.store.list_tasks(req)
    }

    pub fn recover_tasks_on_boot(&mut self, now_ms: i64) -> Result<BootRecoveryReport> {
        self.store.recover_tasks_on_boot(now_ms)
    }

    pub fn put_document(&mut self, req: PutDocumentRequest) -> Result<Document> {
        self.store.put_document(req)
    }

    pub fn get_document(&self, dialogue_id: &str, doc_id: &str) -> Result<Document> {
        self.store.get_document(dialogue_id, doc_id)
    }

    pub fn list_documents(&self, req: ListDocumentsRequest) -> Result<Vec<Document>> {
        self.store.list_documents(req)
    }

    pub fn list_document_deltas(
        &self,
        dialogue_id: &str,
        doc_id: &str,
        since_revision: u64,
    ) -> Result<Vec<DocumentDelta>> {
        self.store
            .list_document_deltas(dialogue_id, doc_id, since_revision)
    }

    pub fn delete_document(&mut self, dialogue_id: &str, doc_id: &str) -> Result<bool> {
        self.store.delete_document(dialogue_id, doc_id)
    }
}

fn load_mutable_triad(tx: &rusqlite::Transaction<'_>, telos_id: &str) -> Result<TriadRecord> {
    let rec = read_triad(tx, telos_id)?
        .ok_or_else(|| TelostateError::NotFound(format!("triad {telos_id}")))?;
    if rec.status.is_terminal() {
        return Err(TelostateError::TerminalState {
            id: rec.telos_id,
            status: rec.status.as_str().into(),
        });
    }
    Ok(rec)
}
