package telostate

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
)

const Protocol = "telostate.runtime.v1"

var (
	ErrConfiguration = errors.New("telostate_configuration_invalid")
	ErrClosed        = errors.New("telostate_client_closed")
	ErrStart         = errors.New("telostate_process_start_failed")
	ErrTransport     = errors.New("telostate_transport_failed")
	ErrProtocol      = errors.New("telostate_protocol_invalid")
)

type Config struct {
	Binary   string
	Database string
	RootDir  string
	ExtraEnv []string
}

type RemoteError struct {
	Code   string `json:"code"`
	Reason string `json:"reason"`
}

func (e *RemoteError) Error() string {
	if e.Reason == "" {
		return e.Code
	}
	return e.Code + ": " + e.Reason
}

type Client struct {
	config    Config
	gate      chan struct{}
	closed    chan struct{}
	closeOnce sync.Once
	cmd       *exec.Cmd
	stdin     io.WriteCloser
	stdout    io.ReadCloser
	scanner   *bufio.Scanner
	seq       uint64
}

type requestEnvelope struct {
	Protocol string `json:"protocol"`
	ID       uint64 `json:"id"`
	Op       string `json:"op"`
	Payload  any    `json:"payload,omitempty"`
}

type responseEnvelope struct {
	Protocol string          `json:"protocol"`
	ID       uint64          `json:"id"`
	OK       bool            `json:"ok"`
	Result   json.RawMessage `json:"result"`
	Error    *RemoteError    `json:"error"`
}

type ConditionInput struct {
	ConditionID string `json:"condition_id"`
	Description string `json:"description"`
}

type CreateTriadRequest struct {
	TelosID         string           `json:"telos_id"`
	OriginSummary   string           `json:"origin_summary"`
	BaselineRef     string           `json:"baseline_ref,omitempty"`
	Invariants      []string         `json:"invariants,omitempty"`
	Objective       string           `json:"objective"`
	Conditions      []ConditionInput `json:"conditions"`
	InitialFocus    string           `json:"initial_focus,omitempty"`
	MaxWorkingSlots int              `json:"max_working_slots,omitempty"`
}

type PatchWorkingRequest struct {
	TelosID      string            `json:"telos_id"`
	Focus        *string           `json:"focus,omitempty"`
	SetBlocker   **string          `json:"set_blocker,omitempty"`
	ClearBlocker bool              `json:"clear_blocker,omitempty"`
	PutSlots     map[string]string `json:"put_slots,omitempty"`
	DropSlots    []string          `json:"drop_slots,omitempty"`
}

type RecordEvidenceRequest struct {
	TelosID        string `json:"telos_id"`
	ConditionID    string `json:"condition_id"`
	EvidenceRef    string `json:"evidence_ref"`
	EvidenceDigest string `json:"evidence_digest,omitempty"`
}

type TryCloseRequest struct {
	TelosID           string `json:"telos_id"`
	BaselineRegressed bool   `json:"baseline_regressed"`
}

type RewindRequest struct {
	TelosID                string `json:"telos_id"`
	Reason                 string `json:"reason"`
	ClearConditionEvidence bool   `json:"clear_condition_evidence"`
}

type AdvanceEpochRequest struct {
	TelosID           string           `json:"telos_id"`
	NewOriginSummary  string           `json:"new_origin_summary"`
	NewBaselineRef    string           `json:"new_baseline_ref,omitempty"`
	NewInvariants     []string         `json:"new_invariants,omitempty"`
	UpdatedObjective  string           `json:"updated_objective,omitempty"`
	ReplaceConditions []ConditionInput `json:"replace_conditions,omitempty"`
	CarrySlotKeys     []string         `json:"carry_slot_keys,omitempty"`
}

type OriginState struct {
	Epoch       uint32   `json:"epoch"`
	Summary     string   `json:"summary"`
	BaselineRef string   `json:"baseline_ref"`
	Invariants  []string `json:"invariants"`
}

type WorkingSlot struct {
	Value      string `json:"value"`
	Revision   uint64 `json:"revision"`
	TouchedSeq uint64 `json:"touched_seq"`
}

type WorkingState struct {
	Focus       string                 `json:"focus"`
	Blocker     string                 `json:"blocker"`
	MaxSlots    int                    `json:"max_slots"`
	TouchClock  uint64                 `json:"touch_clock"`
	RewindCount uint32                 `json:"rewind_count"`
	Slots       map[string]WorkingSlot `json:"slots"`
}

type ClosureCondition struct {
	ConditionID    string `json:"condition_id"`
	Description    string `json:"description"`
	Satisfied      bool   `json:"satisfied"`
	EvidenceRef    string `json:"evidence_ref"`
	EvidenceDigest string `json:"evidence_digest"`
}

type TelosSpec struct {
	Objective  string             `json:"objective"`
	Revision   uint32             `json:"revision"`
	Conditions []ClosureCondition `json:"conditions"`
}

type TriadRecord struct {
	TelosID string       `json:"telos_id"`
	Status  string       `json:"status"`
	Origin  OriginState  `json:"origin"`
	Working WorkingState `json:"working"`
	Telos   TelosSpec    `json:"telos"`
}

type ArchivedEpoch struct {
	TelosID       string       `json:"telos_id"`
	Epoch         uint32       `json:"epoch"`
	Origin        OriginState  `json:"origin"`
	FinalWorking  WorkingState `json:"final_working"`
	TelosSnapshot TelosSpec    `json:"telos_snapshot"`
}

// AdvanceEpochBuilder preserves intentional empty collections (such as
// clearing invariants to []) that struct omitempty tags would otherwise drop.
type AdvanceEpochBuilder struct {
	payload map[string]any
}

func NewAdvanceEpoch(telosID, newOriginSummary string) *AdvanceEpochBuilder {
	return &AdvanceEpochBuilder{
		payload: map[string]any{
			"telos_id":           telosID,
			"new_origin_summary": newOriginSummary,
		},
	}
}

func (b *AdvanceEpochBuilder) ClearInvariants() *AdvanceEpochBuilder {
	b.payload["new_invariants"] = []string{}
	return b
}

func (b *AdvanceEpochBuilder) Invariants(items []string) *AdvanceEpochBuilder {
	if items == nil {
		items = []string{}
	}
	b.payload["new_invariants"] = items
	return b
}

func (b *AdvanceEpochBuilder) BaselineRef(ref string) *AdvanceEpochBuilder {
	b.payload["new_baseline_ref"] = ref
	return b
}

func (b *AdvanceEpochBuilder) Objective(objective string) *AdvanceEpochBuilder {
	b.payload["updated_objective"] = objective
	return b
}

func (b *AdvanceEpochBuilder) ReplaceConditions(conds []ConditionInput) *AdvanceEpochBuilder {
	b.payload["replace_conditions"] = conds
	return b
}

func (b *AdvanceEpochBuilder) CarrySlotKeys(keys []string) *AdvanceEpochBuilder {
	b.payload["carry_slot_keys"] = keys
	return b
}

func (b *AdvanceEpochBuilder) Payload() map[string]any {
	return b.payload
}

type AnchorProjection struct {
	AnchorID              string   `json:"anchor_id"`
	Epoch                 uint32   `json:"epoch"`
	Status                string   `json:"status"`
	OriginHint            string   `json:"origin_hint"`
	BaselineRef           string   `json:"baseline_ref"`
	GoalHint              string   `json:"goal_hint"`
	WorkingSummary        string   `json:"working_summary"`
	UnsatisfiedConditions []string `json:"unsatisfied_conditions"`
}

func Binary() string {
	if v := strings.TrimSpace(os.Getenv("TELOSTATE_BIN")); v != "" {
		return v
	}
	return "telostate"
}

func NewClient(cfg Config) (*Client, error) {
	var args []string
	switch {
	case cfg.RootDir != "" && cfg.Database != "":
		return nil, ErrConfiguration
	case cfg.RootDir != "":
		if !filepath.IsAbs(cfg.RootDir) {
			return nil, ErrConfiguration
		}
		args = []string{"serve", "--root", cfg.RootDir}
	case cfg.Database != "":
		if !filepath.IsAbs(cfg.Database) {
			return nil, ErrConfiguration
		}
		args = []string{"serve", "--db", cfg.Database}
	default:
		return nil, ErrConfiguration
	}
	if strings.TrimSpace(cfg.Binary) == "" {
		cfg.Binary = Binary()
	}
	cmd := exec.Command(cfg.Binary, args...)
	cmd.Env = append(os.Environ(), cfg.ExtraEnv...)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, ErrStart
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, ErrStart
	}
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, ErrStart
	}

	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 64*1024), 8*1024*1024)

	gate := make(chan struct{}, 1)
	gate <- struct{}{}
	return &Client{
		config:  cfg,
		gate:    gate,
		closed:  make(chan struct{}),
		cmd:     cmd,
		stdin:   stdin,
		stdout:  stdout,
		scanner: sc,
	}, nil
}

func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		close(c.closed)
		_ = c.stdin.Close()
		_ = c.stdout.Close()
		if c.cmd != nil && c.cmd.Process != nil {
			_ = c.cmd.Wait()
		}
	})
	return nil
}

func (c *Client) call(ctx context.Context, op string, payload any, out any) error {
	select {
	case <-c.closed:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	case <-c.gate:
	}
	defer func() { c.gate <- struct{}{} }()

	select {
	case <-c.closed:
		return ErrClosed
	default:
	}

	c.seq++
	req := requestEnvelope{
		Protocol: Protocol,
		ID:       c.seq,
		Op:       op,
		Payload:  payload,
	}
	raw, err := json.Marshal(req)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	if _, err := c.stdin.Write(raw); err != nil {
		return ErrTransport
	}
	if !c.scanner.Scan() {
		return ErrTransport
	}
	var resp responseEnvelope
	if err := json.Unmarshal(c.scanner.Bytes(), &resp); err != nil {
		return ErrProtocol
	}
	if resp.Protocol != Protocol || resp.ID != req.ID {
		return ErrProtocol
	}
	if !resp.OK {
		if resp.Error != nil {
			return resp.Error
		}
		return ErrProtocol
	}
	if out != nil && len(resp.Result) > 0 {
		return json.Unmarshal(resp.Result, out)
	}
	return nil
}

func (c *Client) CreateTriad(ctx context.Context, req CreateTriadRequest) (TriadRecord, error) {
	var out TriadRecord
	err := c.call(ctx, "create_triad", req, &out)
	return out, err
}

func (c *Client) PatchWorking(ctx context.Context, req PatchWorkingRequest) (TriadRecord, error) {
	var out TriadRecord
	err := c.call(ctx, "patch_working", req, &out)
	return out, err
}

func (c *Client) RecordEvidence(ctx context.Context, req RecordEvidenceRequest) (TriadRecord, error) {
	var out TriadRecord
	err := c.call(ctx, "record_evidence", req, &out)
	return out, err
}

func (c *Client) TryClose(ctx context.Context, req TryCloseRequest) (TriadRecord, error) {
	var out TriadRecord
	err := c.call(ctx, "try_close", req, &out)
	return out, err
}

func (c *Client) RewindToOrigin(ctx context.Context, req RewindRequest) (TriadRecord, error) {
	var out TriadRecord
	err := c.call(ctx, "rewind_to_origin", req, &out)
	return out, err
}

func (c *Client) AdvanceEpoch(ctx context.Context, req AdvanceEpochRequest) (TriadRecord, error) {
	var out TriadRecord
	err := c.call(ctx, "advance_epoch", req, &out)
	return out, err
}

// Call invokes any telostate.runtime.v1 operation directly.
func (c *Client) Call(ctx context.Context, op string, payload any, out any) error {
	return c.call(ctx, op, payload, out)
}

func (c *Client) Describe(ctx context.Context) (json.RawMessage, error) {
	var out json.RawMessage
	err := c.call(ctx, "describe", map[string]any{}, &out)
	return out, err
}

func (c *Client) GetTriad(ctx context.Context, telosID string) (TriadRecord, error) {
	var out TriadRecord
	err := c.call(ctx, "get_triad", map[string]string{"telos_id": telosID}, &out)
	return out, err
}

func (c *Client) ListArchives(ctx context.Context, telosID string) ([]ArchivedEpoch, error) {
	var out []ArchivedEpoch
	err := c.call(ctx, "list_archives", map[string]string{"telos_id": telosID}, &out)
	return out, err
}

func (c *Client) AdvanceEpochBuilt(ctx context.Context, builder *AdvanceEpochBuilder) (TriadRecord, error) {
	var out TriadRecord
	err := c.call(ctx, "advance_epoch", builder.Payload(), &out)
	return out, err
}

func (c *Client) ExportAnchor(ctx context.Context, telosID string) (AnchorProjection, error) {
	var out AnchorProjection
	err := c.call(ctx, "export_anchor", map[string]string{"telos_id": telosID}, &out)
	return out, err
}
