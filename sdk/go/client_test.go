package telostate_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	telostate "github.com/Unka-Malloc/Telostate/sdk/go"
)

func testBinary(t *testing.T) string {
	t.Helper()
	if v := os.Getenv("TELOSTATE_TEST_BIN"); v != "" {
		return v
	}
	t.Fatal("TELOSTATE_TEST_BIN not set; run scripts/verify.sh to build and test the runtime")
	return ""
}

func TestTriadLifecycleOverStdio(t *testing.T) {
	ctx := context.Background()
	bin := testBinary(t)
	dbPath := filepath.Join(t.TempDir(), "telostate.sqlite")

	client, err := telostate.NewClient(telostate.Config{
		Binary:   bin,
		Database: dbPath,
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	rec, err := client.CreateTriad(ctx, telostate.CreateTriadRequest{
		TelosID:       "goal-1",
		OriginSummary: "commit a1b2c3 with passing baseline",
		BaselineRef:   "git:a1b2c3",
		Invariants:    []string{"tests_green"},
		Objective:     "deliver unified runtime assembly",
		Conditions: []telostate.ConditionInput{
			{ConditionID: "verify", Description: "verify script passes"},
		},
	})
	if err != nil {
		t.Fatalf("CreateTriad failed: %v", err)
	}
	if rec.Origin.Epoch != 1 || rec.Status != "active" {
		t.Fatalf("unexpected initial triad: %+v", rec)
	}

	if _, err := client.PatchWorking(ctx, telostate.PatchWorkingRequest{
		TelosID:  "goal-1",
		PutSlots: map[string]string{"step": "wiring stdio"},
	}); err != nil {
		t.Fatalf("PatchWorking failed: %v", err)
	}

	anchor, err := client.ExportAnchor(ctx, "goal-1")
	if err != nil {
		t.Fatalf("ExportAnchor failed: %v", err)
	}
	if anchor.GoalHint != "deliver unified runtime assembly" || len(anchor.UnsatisfiedConditions) != 1 {
		t.Fatalf("unexpected anchor projection: %+v", anchor)
	}

	assertRefusal := func(regressed bool, code string) {
		t.Helper()
		_, err := client.TryClose(ctx, telostate.TryCloseRequest{
			TelosID:           "goal-1",
			BaselineRegressed: regressed,
		})
		var remote *telostate.RemoteError
		if !errors.As(err, &remote) || remote.Code != code {
			t.Fatalf("expected %s, got %v", code, err)
		}
	}
	assertRefusal(false, "unsatisfied_conditions")

	if _, err := client.RecordEvidence(ctx, telostate.RecordEvidenceRequest{
		TelosID:        "goal-1",
		ConditionID:    "verify",
		EvidenceRef:    "verify/goal-1-a1b2c3.json",
		EvidenceDigest: "sha256:abcd",
	}); err != nil {
		t.Fatalf("RecordEvidence failed: %v", err)
	}

	assertRefusal(true, "baseline_regression")
	closed, err := client.TryClose(ctx, telostate.TryCloseRequest{
		TelosID:           "goal-1",
		BaselineRegressed: false,
	})
	if err != nil {
		t.Fatalf("TryClose failed: %v", err)
	}
	if closed.Status != "closed" {
		t.Fatalf("expected closed, got %s", closed.Status)
	}
}

func TestDialogueLifecycleOverStdio(t *testing.T) {
	ctx := context.Background()
	bin := testBinary(t)
	rootDir := filepath.Join(t.TempDir(), "state-root")

	client, err := telostate.NewClient(telostate.Config{
		Binary:  bin,
		RootDir: rootDir,
	})
	if err != nil {
		t.Fatalf("NewClient(RootDir) failed: %v", err)
	}
	defer client.Close()

	dlg, err := client.CreateDialogue(ctx, telostate.CreateDialogueRequest{
		DialogueID: "go-dlg-1",
		Title:      "Go SDK Dialogue",
		Meta:       map[string]any{"lang": "go"},
	})
	if err != nil {
		t.Fatalf("CreateDialogue failed: %v", err)
	}
	if dlg.Revision != 1 || dlg.Status != "active" {
		t.Fatalf("unexpected dialogue: %+v", dlg)
	}

	e1, err := client.AppendEntry(ctx, telostate.AppendEntryRequest{
		DialogueID:      "go-dlg-1",
		EntryID:         "ge-1",
		Kind:            "user",
		WorkspaceCommit: "git:go-1",
		SearchText:      "hello stdio needle",
		Payload:         map[string]any{"text": "hello"},
	})
	if err != nil {
		t.Fatalf("AppendEntry failed: %v", err)
	}
	if e1.Seq != 1 {
		t.Fatalf("expected seq 1, got %d", e1.Seq)
	}

	hits, err := client.SearchEntries(ctx, telostate.SearchEntriesRequest{
		Query:      "needle",
		DialogueID: "go-dlg-1",
		Limit:      5,
	})
	if err != nil || len(hits) != 1 || hits[0].EntryID != "ge-1" {
		t.Fatalf("SearchEntries unexpected: hits=%+v err=%v", hits, err)
	}

	forked, err := client.ForkDialogue(ctx, telostate.ForkDialogueRequest{
		SourceDialogueID: "go-dlg-1",
		NewDialogueID:    "go-dlg-fork",
		Title:            "Forked",
	})
	if err != nil || forked.CopiedEntries != 1 {
		t.Fatalf("ForkDialogue unexpected: res=%+v err=%v", forked, err)
	}

	sub1, err := client.EnqueueSubmission(ctx, telostate.EnqueueSubmissionRequest{
		DialogueID:     "go-dlg-1",
		IdempotencyKey: "k-1",
		Kind:           "user_turn",
		Payload:        map[string]any{"text": "ping"},
	})
	if err != nil {
		t.Fatalf("EnqueueSubmission failed: %v", err)
	}
	sub2, err := client.EnqueueSubmission(ctx, telostate.EnqueueSubmissionRequest{
		DialogueID:     "go-dlg-1",
		IdempotencyKey: "k-1",
		Kind:           "user_turn",
		Payload:        map[string]any{"text": "ping"},
	})
	if err != nil || sub1.SubmissionID != sub2.SubmissionID {
		t.Fatalf("expected idempotent submission reuse: sub1=%+v sub2=%+v err=%v", sub1, sub2, err)
	}

	if _, err := client.BeginTask(ctx, telostate.BeginTaskRequest{
		TaskID:       "go-task-1",
		DialogueID:   "go-dlg-1",
		Kind:         "llm_turn",
		InitialPhase: "in_flight",
		ReplayPolicy: "replay_safe",
		MaxAttempts:  2,
		Intent:       map[string]any{"step": 1},
	}); err != nil {
		t.Fatalf("BeginTask failed: %v", err)
	}
	report, err := client.RecoverTasks(ctx, nil)
	if err != nil || len(report.Resumable) != 1 || report.Resumable[0].TaskID != "go-task-1" {
		t.Fatalf("RecoverTasks unexpected: report=%+v err=%v", report, err)
	}

	zero := uint64(0)
	doc, err := client.PutDocument(ctx, telostate.PutDocumentRequest{
		DialogueID:       "go-dlg-1",
		DocID:            "state",
		DocKind:          "projection",
		Snapshot:         map[string]any{"v": 1},
		Delta:            map[string]any{"set": "v"},
		ExpectedRevision: &zero,
	})
	if err != nil || doc.Revision != 1 {
		t.Fatalf("PutDocument unexpected: doc=%+v err=%v", doc, err)
	}
	_, err = client.PutDocument(ctx, telostate.PutDocumentRequest{
		DialogueID:       "go-dlg-1",
		DocID:            "state",
		DocKind:          "projection",
		Snapshot:         map[string]any{"v": 2},
		ExpectedRevision: &zero,
	})
	var remote *telostate.RemoteError
	if !errors.As(err, &remote) || remote.Code != "revision_conflict" {
		t.Fatalf("expected revision_conflict, got %v", err)
	}
	deltas, err := client.ListDocumentDeltas(ctx, "go-dlg-1", "state", 0)
	if err != nil || len(deltas) != 1 {
		t.Fatalf("ListDocumentDeltas unexpected: deltas=%+v err=%v", deltas, err)
	}

	rebuild, err := client.RebuildIndex(ctx)
	if err != nil || rebuild.DialoguesRebuilt < 2 {
		t.Fatalf("RebuildIndex unexpected: rebuild=%+v err=%v", rebuild, err)
	}
}
