package telostate

import (
	"context"
	"encoding/json"
	"errors"
)

type Dialogue struct {
	DialogueID   string          `json:"dialogue_id"`
	Title        string          `json:"title"`
	Status       string          `json:"status"`
	ActiveLeafID *string         `json:"active_leaf_id,omitempty"`
	TelosID      *string         `json:"telos_id,omitempty"`
	Revision     uint64          `json:"revision"`
	CreatedAtMS  int64           `json:"created_at_ms"`
	UpdatedAtMS  int64           `json:"updated_at_ms"`
	Meta         json.RawMessage `json:"meta"`
}

type CreateDialogueRequest struct {
	DialogueID  string         `json:"dialogue_id"`
	Title       string         `json:"title,omitempty"`
	Status      string         `json:"status,omitempty"`
	TelosID     *string        `json:"telos_id,omitempty"`
	Meta        map[string]any `json:"meta,omitempty"`
	CreatedAtMS *int64         `json:"created_at_ms,omitempty"`
}

type ListDialoguesRequest struct {
	IncludeArchived bool           `json:"include_archived,omitempty"`
	Status          string         `json:"status,omitempty"`
	TelosID         string         `json:"telos_id,omitempty"`
	MetaFilter      map[string]any `json:"meta_filter,omitempty"`
	Limit           int            `json:"limit,omitempty"`
	Offset          int            `json:"offset,omitempty"`
}

type PatchDialogueRequest struct {
	DialogueID       string         `json:"dialogue_id"`
	Title            *string        `json:"title,omitempty"`
	Status           *string        `json:"status,omitempty"`
	ActiveLeafID     **string       `json:"active_leaf_id,omitempty"`
	TelosID          **string       `json:"telos_id,omitempty"`
	MetaMerge        map[string]any `json:"meta_merge,omitempty"`
	MetaReplace      map[string]any `json:"meta_replace,omitempty"`
	ExpectedRevision *uint64        `json:"expected_revision,omitempty"`
	UpdatedAtMS      *int64         `json:"updated_at_ms,omitempty"`
}

type BlobRef struct {
	Digest    string `json:"digest"`
	SizeBytes uint64 `json:"size_bytes"`
	MediaType string `json:"media_type"`
	Role      string `json:"role,omitempty"`
}

type Entry struct {
	EntryID         string          `json:"entry_id"`
	DialogueID      string          `json:"dialogue_id"`
	Seq             uint64          `json:"seq"`
	ParentID        *string         `json:"parent_id,omitempty"`
	Kind            string          `json:"kind"`
	ActorID         *string         `json:"actor_id,omitempty"`
	CausationID     *string         `json:"causation_id,omitempty"`
	CorrelationID   *string         `json:"correlation_id,omitempty"`
	WorkspaceCommit *string         `json:"workspace_commit,omitempty"`
	Finalized       bool            `json:"finalized"`
	CreatedAtMS     int64           `json:"created_at_ms"`
	SearchText      string          `json:"search_text"`
	Payload         json.RawMessage `json:"payload"`
	Blobs           []BlobRef       `json:"blobs,omitempty"`
}

type AppendEntryRequest struct {
	DialogueID            string    `json:"dialogue_id"`
	EntryID               string    `json:"entry_id,omitempty"`
	ParentID              string    `json:"parent_id,omitempty"`
	UseActiveLeafAsParent *bool     `json:"use_active_leaf_as_parent,omitempty"`
	AdvanceActiveLeaf     *bool     `json:"advance_active_leaf,omitempty"`
	Kind                  string    `json:"kind"`
	ActorID               string    `json:"actor_id,omitempty"`
	CausationID           string    `json:"causation_id,omitempty"`
	CorrelationID         string    `json:"correlation_id,omitempty"`
	WorkspaceCommit       string    `json:"workspace_commit,omitempty"`
	Finalized             *bool     `json:"finalized,omitempty"`
	CreatedAtMS           *int64    `json:"created_at_ms,omitempty"`
	SearchText            string    `json:"search_text,omitempty"`
	Payload               any       `json:"payload,omitempty"`
	Blobs                 []BlobRef `json:"blobs,omitempty"`
}

type UpdateEntryRequest struct {
	DialogueID      string    `json:"dialogue_id"`
	EntryID         string    `json:"entry_id"`
	Finalized       *bool     `json:"finalized,omitempty"`
	SearchText      *string   `json:"search_text,omitempty"`
	Payload         any       `json:"payload,omitempty"`
	Blobs           []BlobRef `json:"blobs,omitempty"`
	WorkspaceCommit **string  `json:"workspace_commit,omitempty"`
	UpdatedAtMS     *int64    `json:"updated_at_ms,omitempty"`
}

type ListEntriesRequest struct {
	DialogueID       string  `json:"dialogue_id"`
	BeforeSeq        *uint64 `json:"before_seq,omitempty"`
	AfterSeq         *uint64 `json:"after_seq,omitempty"`
	Limit            int     `json:"limit,omitempty"`
	LeafID           string  `json:"leaf_id,omitempty"`
	ActiveBranchOnly bool    `json:"active_branch_only,omitempty"`
}

type SearchEntriesRequest struct {
	Query      string `json:"query"`
	DialogueID string `json:"dialogue_id,omitempty"`
	Limit      int    `json:"limit,omitempty"`
}

type CheckoutLeafRequest struct {
	DialogueID  string  `json:"dialogue_id"`
	LeafID      *string `json:"leaf_id,omitempty"`
	UpdatedAtMS *int64  `json:"updated_at_ms,omitempty"`
}

type ForkDialogueRequest struct {
	SourceDialogueID string         `json:"source_dialogue_id"`
	NewDialogueID    string         `json:"new_dialogue_id"`
	AtEntryID        string         `json:"at_entry_id,omitempty"`
	Title            string         `json:"title,omitempty"`
	TelosID          string         `json:"telos_id,omitempty"`
	Meta             map[string]any `json:"meta,omitempty"`
	CreatedAtMS      *int64         `json:"created_at_ms,omitempty"`
}

type ForkDialogueResult struct {
	Dialogue      Dialogue `json:"dialogue"`
	CopiedEntries int      `json:"copied_entries"`
}

type RebuildReport struct {
	FilesScanned       int `json:"files_scanned"`
	DialoguesRebuilt   int `json:"dialogues_rebuilt"`
	EntriesRebuilt     int `json:"entries_rebuilt"`
	PatchesApplied     int `json:"patches_applied"`
	TruncatedTornLines int `json:"truncated_torn_lines"`
}

type Submission struct {
	SubmissionID   string          `json:"submission_id"`
	DialogueID     string          `json:"dialogue_id"`
	IdempotencyKey string          `json:"idempotency_key"`
	ActorID        *string         `json:"actor_id,omitempty"`
	Kind           string          `json:"kind"`
	Status         string          `json:"status"`
	PlacedEntryID  *string         `json:"placed_entry_id,omitempty"`
	Payload        json.RawMessage `json:"payload"`
	CreatedAtMS    int64           `json:"created_at_ms"`
	UpdatedAtMS    int64           `json:"updated_at_ms"`
}

type EnqueueSubmissionRequest struct {
	SubmissionID   string `json:"submission_id,omitempty"`
	DialogueID     string `json:"dialogue_id"`
	IdempotencyKey string `json:"idempotency_key"`
	ActorID        string `json:"actor_id,omitempty"`
	Kind           string `json:"kind"`
	Payload        any    `json:"payload,omitempty"`
	CreatedAtMS    *int64 `json:"created_at_ms,omitempty"`
}

type UpdateSubmissionRequest struct {
	SubmissionID  string   `json:"submission_id"`
	Status        string   `json:"status"`
	PlacedEntryID **string `json:"placed_entry_id,omitempty"`
	UpdatedAtMS   *int64   `json:"updated_at_ms,omitempty"`
}

type Task struct {
	TaskID             string          `json:"task_id"`
	DialogueID         string          `json:"dialogue_id"`
	ParentTaskID       *string         `json:"parent_task_id,omitempty"`
	SubmissionID       *string         `json:"submission_id,omitempty"`
	Kind               string          `json:"kind"`
	ActorID            *string         `json:"actor_id,omitempty"`
	Phase              string          `json:"phase"`
	ReplayPolicy       string          `json:"replay_policy"`
	Attempt            uint32          `json:"attempt"`
	MaxAttempts        uint32          `json:"max_attempts"`
	ExternalSessionID  *string         `json:"external_session_id,omitempty"`
	WorkspaceCommit    *string         `json:"workspace_commit,omitempty"`
	WatchdogDeadlineMS *int64          `json:"watchdog_deadline_ms,omitempty"`
	Intent             json.RawMessage `json:"intent"`
	Outcome            json.RawMessage `json:"outcome,omitempty"`
	ErrorCode          *string         `json:"error_code,omitempty"`
	CreatedAtMS        int64           `json:"created_at_ms"`
	UpdatedAtMS        int64           `json:"updated_at_ms"`
}

type BeginTaskRequest struct {
	TaskID             string `json:"task_id,omitempty"`
	DialogueID         string `json:"dialogue_id"`
	ParentTaskID       string `json:"parent_task_id,omitempty"`
	SubmissionID       string `json:"submission_id,omitempty"`
	Kind               string `json:"kind"`
	ActorID            string `json:"actor_id,omitempty"`
	InitialPhase       string `json:"initial_phase,omitempty"`
	ReplayPolicy       string `json:"replay_policy,omitempty"`
	MaxAttempts        uint32 `json:"max_attempts,omitempty"`
	ExternalSessionID  string `json:"external_session_id,omitempty"`
	WorkspaceCommit    string `json:"workspace_commit,omitempty"`
	WatchdogDeadlineMS *int64 `json:"watchdog_deadline_ms,omitempty"`
	Intent             any    `json:"intent,omitempty"`
	CreatedAtMS        *int64 `json:"created_at_ms,omitempty"`
}

type BindTaskSessionRequest struct {
	TaskID            string `json:"task_id"`
	ExternalSessionID string `json:"external_session_id"`
	WorkspaceCommit   string `json:"workspace_commit,omitempty"`
	UpdatedAtMS       *int64 `json:"updated_at_ms,omitempty"`
}

type SuspendTaskRequest struct {
	TaskID      string `json:"task_id"`
	Reason      any    `json:"reason,omitempty"`
	UpdatedAtMS *int64 `json:"updated_at_ms,omitempty"`
}

type WakeTaskRequest struct {
	TaskID      string `json:"task_id"`
	UpdatedAtMS *int64 `json:"updated_at_ms,omitempty"`
}

type SettleTaskRequest struct {
	TaskID          string `json:"task_id"`
	Outcome         any    `json:"outcome,omitempty"`
	WorkspaceCommit string `json:"workspace_commit,omitempty"`
	UpdatedAtMS     *int64 `json:"updated_at_ms,omitempty"`
}

type FailTaskRequest struct {
	TaskID      string `json:"task_id"`
	ErrorCode   string `json:"error_code"`
	Outcome     any    `json:"outcome,omitempty"`
	UpdatedAtMS *int64 `json:"updated_at_ms,omitempty"`
}

type CancelTaskRequest struct {
	TaskID      string `json:"task_id"`
	Reason      string `json:"reason,omitempty"`
	UpdatedAtMS *int64 `json:"updated_at_ms,omitempty"`
}

type ListTasksRequest struct {
	DialogueID   string   `json:"dialogue_id,omitempty"`
	ParentTaskID string   `json:"parent_task_id,omitempty"`
	Phases       []string `json:"phases,omitempty"`
	Kind         string   `json:"kind,omitempty"`
	Limit        int      `json:"limit,omitempty"`
}

type BootRecoveryReport struct {
	Resumable      []Task `json:"resumable"`
	Exhausted      []Task `json:"exhausted"`
	InDoubt        []Task `json:"in_doubt"`
	SuspendedCount int    `json:"suspended_count"`
}

type Document struct {
	DialogueID  string          `json:"dialogue_id"`
	DocID       string          `json:"doc_id"`
	DocKind     string          `json:"doc_kind"`
	Revision    uint64          `json:"revision"`
	Snapshot    json.RawMessage `json:"snapshot"`
	UpdatedAtMS int64           `json:"updated_at_ms"`
}

type DocumentDelta struct {
	DialogueID  string          `json:"dialogue_id"`
	DocID       string          `json:"doc_id"`
	Revision    uint64          `json:"revision"`
	Delta       json.RawMessage `json:"delta"`
	CreatedAtMS int64           `json:"created_at_ms"`
}

type PutDocumentRequest struct {
	DialogueID       string  `json:"dialogue_id,omitempty"`
	DocID            string  `json:"doc_id"`
	DocKind          string  `json:"doc_kind"`
	Snapshot         any     `json:"snapshot"`
	Delta            any     `json:"delta,omitempty"`
	ExpectedRevision *uint64 `json:"expected_revision,omitempty"`
	UpdatedAtMS      *int64  `json:"updated_at_ms,omitempty"`
}

type ListDocumentsRequest struct {
	DialogueID string `json:"dialogue_id,omitempty"`
	DocKind    string `json:"doc_kind,omitempty"`
	Limit      int    `json:"limit,omitempty"`
}

func (c *Client) CreateDialogue(ctx context.Context, req CreateDialogueRequest) (Dialogue, error) {
	var out Dialogue
	err := c.call(ctx, "create_dialogue", req, &out)
	return out, err
}

func (c *Client) GetDialogue(ctx context.Context, dialogueID string) (Dialogue, error) {
	var out Dialogue
	err := c.call(ctx, "get_dialogue", map[string]string{"dialogue_id": dialogueID}, &out)
	return out, err
}

func (c *Client) ListDialogues(ctx context.Context, req ListDialoguesRequest) ([]Dialogue, error) {
	var out []Dialogue
	err := c.call(ctx, "list_dialogues", req, &out)
	return out, err
}

func (c *Client) PatchDialogue(ctx context.Context, req PatchDialogueRequest) (Dialogue, error) {
	var out Dialogue
	err := c.call(ctx, "patch_dialogue", req, &out)
	return out, err
}

func (c *Client) AppendEntry(ctx context.Context, req AppendEntryRequest) (Entry, error) {
	var out Entry
	err := c.call(ctx, "append_entry", req, &out)
	return out, err
}

func (c *Client) UpdateEntry(ctx context.Context, req UpdateEntryRequest) (Entry, error) {
	var out Entry
	err := c.call(ctx, "update_entry", req, &out)
	return out, err
}

func (c *Client) ListEntries(ctx context.Context, req ListEntriesRequest) ([]Entry, error) {
	var out []Entry
	err := c.call(ctx, "list_entries", req, &out)
	return out, err
}

func (c *Client) SearchEntries(ctx context.Context, req SearchEntriesRequest) ([]Entry, error) {
	var out []Entry
	err := c.call(ctx, "search_entries", req, &out)
	return out, err
}

func (c *Client) CheckoutLeaf(ctx context.Context, req CheckoutLeafRequest) (Dialogue, error) {
	var out Dialogue
	err := c.call(ctx, "checkout_leaf", req, &out)
	return out, err
}

func (c *Client) ForkDialogue(ctx context.Context, req ForkDialogueRequest) (ForkDialogueResult, error) {
	var out ForkDialogueResult
	err := c.call(ctx, "fork_dialogue", req, &out)
	return out, err
}

func (c *Client) RebuildIndex(ctx context.Context) (RebuildReport, error) {
	var out RebuildReport
	err := c.call(ctx, "rebuild_index", map[string]any{}, &out)
	return out, err
}

func (c *Client) EnqueueSubmission(ctx context.Context, req EnqueueSubmissionRequest) (Submission, error) {
	var out Submission
	err := c.call(ctx, "enqueue_submission", req, &out)
	return out, err
}

func (c *Client) UpdateSubmission(ctx context.Context, req UpdateSubmissionRequest) (Submission, error) {
	var out Submission
	err := c.call(ctx, "update_submission", req, &out)
	return out, err
}

func (c *Client) BeginTask(ctx context.Context, req BeginTaskRequest) (Task, error) {
	var out Task
	err := c.call(ctx, "begin_task", req, &out)
	return out, err
}

func (c *Client) BindTaskSession(ctx context.Context, req BindTaskSessionRequest) (Task, error) {
	var out Task
	err := c.call(ctx, "bind_task_session", req, &out)
	return out, err
}

func (c *Client) SuspendTask(ctx context.Context, req SuspendTaskRequest) (Task, error) {
	var out Task
	err := c.call(ctx, "suspend_task", req, &out)
	return out, err
}

func (c *Client) WakeTask(ctx context.Context, req WakeTaskRequest) (Task, error) {
	var out Task
	err := c.call(ctx, "wake_task", req, &out)
	return out, err
}

func (c *Client) SettleTask(ctx context.Context, req SettleTaskRequest) (Task, error) {
	var out Task
	err := c.call(ctx, "settle_task", req, &out)
	return out, err
}

func (c *Client) FailTask(ctx context.Context, req FailTaskRequest) (Task, error) {
	var out Task
	err := c.call(ctx, "fail_task", req, &out)
	return out, err
}

func (c *Client) CancelTask(ctx context.Context, req CancelTaskRequest) (Task, error) {
	var out Task
	err := c.call(ctx, "cancel_task", req, &out)
	return out, err
}

func (c *Client) ListTasks(ctx context.Context, req ListTasksRequest) ([]Task, error) {
	var out []Task
	err := c.call(ctx, "list_tasks", req, &out)
	return out, err
}

func (c *Client) RecoverTasks(ctx context.Context, nowMS *int64) (BootRecoveryReport, error) {
	payload := map[string]any{}
	if nowMS != nil {
		payload["now_ms"] = *nowMS
	}
	var out BootRecoveryReport
	err := c.call(ctx, "recover_tasks", payload, &out)
	return out, err
}

func (c *Client) PutDocument(ctx context.Context, req PutDocumentRequest) (Document, error) {
	var out Document
	err := c.call(ctx, "put_document", req, &out)
	return out, err
}

func (c *Client) GetDocument(ctx context.Context, dialogueID, docID string) (Document, error) {
	var out Document
	err := c.call(ctx, "get_document", map[string]string{
		"dialogue_id": dialogueID,
		"doc_id":      docID,
	}, &out)
	return out, err
}

func (c *Client) ListDocuments(ctx context.Context, req ListDocumentsRequest) ([]Document, error) {
	var out []Document
	err := c.call(ctx, "list_documents", req, &out)
	return out, err
}

func (c *Client) ListDocumentDeltas(ctx context.Context, dialogueID, docID string, sinceRevision uint64) ([]DocumentDelta, error) {
	var out []DocumentDelta
	err := c.call(ctx, "list_document_deltas", map[string]any{
		"dialogue_id":    dialogueID,
		"doc_id":         docID,
		"since_revision": sinceRevision,
	}, &out)
	return out, err
}

type MarkTaskInFlightRequest struct {
	TaskID             string `json:"task_id"`
	WatchdogDeadlineMS *int64 `json:"watchdog_deadline_ms,omitempty"`
	UpdatedAtMS        *int64 `json:"updated_at_ms,omitempty"`
}

type ListSubmissionsRequest struct {
	DialogueID string `json:"dialogue_id,omitempty"`
	Status     string `json:"status,omitempty"`
	Limit      int    `json:"limit,omitempty"`
}

type MergeDocumentRequest struct {
	DialogueID       string  `json:"dialogue_id,omitempty"`
	DocID            string  `json:"doc_id"`
	Patch            any     `json:"patch"`
	ExpectedRevision *uint64 `json:"expected_revision,omitempty"`
	DocKind          string  `json:"doc_kind,omitempty"`
	UpdatedAtMS      *int64  `json:"updated_at_ms,omitempty"`
}

func (c *Client) UpsertDialogue(ctx context.Context, req CreateDialogueRequest) (Dialogue, error) {
	var out Dialogue
	err := c.call(ctx, "upsert_dialogue", req, &out)
	return out, err
}

func (c *Client) DeleteDialogue(ctx context.Context, dialogueID string) (bool, error) {
	var out struct {
		Deleted bool `json:"deleted"`
	}
	err := c.call(ctx, "delete_dialogue", map[string]string{"dialogue_id": dialogueID}, &out)
	return out.Deleted, err
}

func (c *Client) GetEntry(ctx context.Context, entryID string) (Entry, error) {
	var out Entry
	err := c.call(ctx, "get_entry", map[string]string{"entry_id": entryID}, &out)
	return out, err
}

func (c *Client) GetSubmission(ctx context.Context, submissionID string) (Submission, error) {
	var out Submission
	err := c.call(ctx, "get_submission", map[string]string{"submission_id": submissionID}, &out)
	return out, err
}

func (c *Client) ListSubmissions(ctx context.Context, req ListSubmissionsRequest) ([]Submission, error) {
	var out []Submission
	err := c.call(ctx, "list_submissions", req, &out)
	return out, err
}

func (c *Client) MarkTaskInFlight(ctx context.Context, req MarkTaskInFlightRequest) (Task, error) {
	var out Task
	err := c.call(ctx, "mark_task_in_flight", req, &out)
	return out, err
}

func (c *Client) GetTask(ctx context.Context, taskID string) (Task, error) {
	var out Task
	err := c.call(ctx, "get_task", map[string]string{"task_id": taskID}, &out)
	return out, err
}

func (c *Client) DeleteDocument(ctx context.Context, dialogueID, docID string) (bool, error) {
	var out struct {
		Deleted bool `json:"deleted"`
	}
	err := c.call(ctx, "delete_document", map[string]string{
		"dialogue_id": dialogueID,
		"doc_id":      docID,
	}, &out)
	return out.Deleted, err
}

func (c *Client) MergeDocument(ctx context.Context, req MergeDocumentRequest) (Document, error) {
	var out Document
	err := c.call(ctx, "merge_document", req, &out)
	return out, err
}

// SchemaTarget selects exactly one entry kind or document namespace.
type SchemaTarget struct {
	EntryKind         string `json:"entry_kind,omitempty"`
	DocumentNamespace string `json:"document_namespace,omitempty"`
}

type SchemaValueType string

const (
	SchemaString  SchemaValueType = "string"
	SchemaInteger SchemaValueType = "integer"
	SchemaNumber  SchemaValueType = "number"
	SchemaBoolean SchemaValueType = "boolean"
	SchemaArray   SchemaValueType = "array"
	SchemaObject  SchemaValueType = "object"
)

// The zero policy allows extra properties. Set Deny or supply their Schema.
type AdditionalPropertiesPolicy struct {
	Deny   bool
	Schema *PayloadSchema
}

func (p AdditionalPropertiesPolicy) MarshalJSON() ([]byte, error) {
	if p.Schema != nil {
		if p.Deny {
			return nil, errors.New("additional properties cannot be both denied and typed")
		}
		return json.Marshal(p.Schema)
	}
	return json.Marshal(!p.Deny)
}

func (p *AdditionalPropertiesPolicy) UnmarshalJSON(data []byte) error {
	switch string(data) {
	case "true", "false":
		*p = AdditionalPropertiesPolicy{Deny: string(data) == "false"}
	case "null":
		return errors.New("additional_properties requires a boolean or schema")
	default:
		var schema PayloadSchema
		if err := json.Unmarshal(data, &schema); err != nil {
			return err
		}
		*p = AdditionalPropertiesPolicy{Schema: &schema}
	}
	return nil
}

type PayloadSchema struct {
	Type                 SchemaValueType            `json:"type,omitempty"`
	Nullable             bool                       `json:"nullable,omitempty"`
	Required             []string                   `json:"required,omitempty"`
	Properties           map[string]PayloadSchema   `json:"properties,omitempty"`
	AdditionalProperties AdditionalPropertiesPolicy `json:"additional_properties"`
	Enum                 []json.RawMessage          `json:"enum,omitzero"`
	Items                *PayloadSchema             `json:"items,omitempty"`
}

type IndexValueKind string

const (
	IndexText IndexValueKind = "text"
	IndexInt  IndexValueKind = "int"
	IndexBool IndexValueKind = "bool"
)

type IndexFieldSpec struct {
	FieldName string         `json:"field_name"`
	Path      string         `json:"path"`
	ValueKind IndexValueKind `json:"value_kind"`
}

type SchemaSpec struct {
	SchemaID   string           `json:"schema_id"`
	Target     SchemaTarget     `json:"target"`
	Validation PayloadSchema    `json:"validation"`
	Indexes    []IndexFieldSpec `json:"indexes,omitempty"`
}

// SchemaScalarValue preserves the distinction between text, integer and boolean lookups.
type SchemaScalarValue interface{ schemaScalar() }
type TextValue string
type IntValue int64
type BoolValue bool

func (TextValue) schemaScalar() {}
func (IntValue) schemaScalar()  {}
func (BoolValue) schemaScalar() {}

type QueryBySchemaFieldRequest struct {
	SchemaID       string            `json:"schema_id"`
	FieldName      string            `json:"field_name"`
	Value          SchemaScalarValue `json:"value"`
	DialogueID     *string           `json:"dialogue_id,omitempty"`
	Limit          *uint64           `json:"limit,omitempty"`
	Offset         uint64            `json:"offset,omitempty"`
	IncludePayload bool              `json:"include_payload,omitempty"`
}

type ProjectedTargetKind string

const (
	ProjectedEntry    ProjectedTargetKind = "entry"
	ProjectedDocument ProjectedTargetKind = "document"
)

type SchemaProjectionMatch struct {
	TargetKind ProjectedTargetKind `json:"target_kind"`
	TargetID   string              `json:"target_id"`
	DialogueID string              `json:"dialogue_id"`
	SchemaID   string              `json:"schema_id"`
	FieldName  string              `json:"field_name"`
	ValText    string              `json:"val_text"`
	ValInt     *int64              `json:"val_int,omitempty"`
	Payload    json.RawMessage     `json:"payload,omitempty"`
}

func (c *Client) RegisterSchema(ctx context.Context, spec SchemaSpec) error {
	return c.call(ctx, "register_schema", spec, nil)
}

func (c *Client) RegisterSchemas(ctx context.Context, specs []SchemaSpec) error {
	if specs == nil {
		specs = []SchemaSpec{}
	}
	return c.call(ctx, "register_schemas", map[string][]SchemaSpec{"specs": specs}, nil)
}

func (c *Client) GetSchema(ctx context.Context, id string) (SchemaSpec, error) {
	var out SchemaSpec
	err := c.call(ctx, "get_schema", map[string]string{"schema_id": id}, &out)
	return out, err
}

func (c *Client) ListSchemas(ctx context.Context) ([]SchemaSpec, error) {
	var out []SchemaSpec
	err := c.call(ctx, "list_schemas", struct{}{}, &out)
	return out, err
}

func (c *Client) UnregisterSchema(ctx context.Context, id string) (bool, error) {
	var out struct {
		Deleted bool `json:"deleted"`
	}
	err := c.call(ctx, "unregister_schema", map[string]string{"schema_id": id}, &out)
	return out.Deleted, err
}

func (c *Client) QueryBySchemaField(ctx context.Context, req QueryBySchemaFieldRequest) ([]SchemaProjectionMatch, error) {
	var out []SchemaProjectionMatch
	err := c.call(ctx, "query_by_schema_field", req, &out)
	return out, err
}

func (c *Client) HasBlob(ctx context.Context, digest string) (bool, error) {
	var out struct {
		Exists bool `json:"exists"`
	}
	err := c.call(ctx, "has_blob", map[string]string{"digest": digest}, &out)
	return out.Exists, err
}

func (c *Client) BlobsDir(ctx context.Context) (string, error) {
	var out struct {
		BlobsDir string `json:"blobs_dir"`
	}
	err := c.call(ctx, "blobs_dir", struct{}{}, &out)
	return out.BlobsDir, err
}
