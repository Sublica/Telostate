package telostate_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	telostate "github.com/Sublica/Telostate/sdk/go"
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

	// Verify extended wrappers and triad parity (T-01, T-11, T-13)
	if _, err := client.Describe(ctx); err != nil {
		t.Fatalf("Describe failed: %v", err)
	}
	if _, err := client.CreateTriad(ctx, telostate.CreateTriadRequest{
		TelosID:       "go-triad-2",
		OriginSummary: "base",
		Invariants:    []string{"inv1"},
		Objective:     "parity",
		Conditions:    []telostate.ConditionInput{{ConditionID: "c1", Description: "ok"}},
	}); err != nil {
		t.Fatalf("CreateTriad(go-triad-2) failed: %v", err)
	}
	blocker := "paused"
	blockerPtr := &blocker
	if _, err := client.PatchWorking(ctx, telostate.PatchWorkingRequest{
		TelosID:    "go-triad-2",
		SetBlocker: &blockerPtr,
	}); err != nil {
		t.Fatalf("PatchWorking set blocker failed: %v", err)
	}
	unblocked, err := client.PatchWorking(ctx, telostate.PatchWorkingRequest{
		TelosID:      "go-triad-2",
		ClearBlocker: true,
	})
	if err != nil || unblocked.Status != "active" || unblocked.Working.Blocker != "" {
		t.Fatalf("ClearBlocker failed: rec=%+v err=%v", unblocked, err)
	}
	fetched, err := client.GetTriad(ctx, "go-triad-2")
	if err != nil || fetched.Telos.Objective != "parity" || len(fetched.Telos.Conditions) != 1 {
		t.Fatalf("GetTriad missing telos: rec=%+v err=%v", fetched, err)
	}
	ep2, err := client.AdvanceEpochBuilt(ctx, telostate.NewAdvanceEpoch("go-triad-2", "epoch2").ClearInvariants())
	if err != nil || ep2.Origin.Epoch != 2 || len(ep2.Origin.Invariants) != 0 {
		t.Fatalf("ClearInvariants failed: rec=%+v err=%v", ep2, err)
	}
	archives, err := client.ListArchives(ctx, "go-triad-2")
	if err != nil || len(archives) != 1 {
		t.Fatalf("ListArchives unexpected: archives=%+v err=%v", archives, err)
	}
	if _, err := client.GetEntry(ctx, "ge-1"); err != nil {
		t.Fatalf("GetEntry failed: %v", err)
	}
	if _, err := client.GetSubmission(ctx, sub1.SubmissionID); err != nil {
		t.Fatalf("GetSubmission failed: %v", err)
	}
	if subs, err := client.ListSubmissions(ctx, telostate.ListSubmissionsRequest{DialogueID: "go-dlg-1"}); err != nil || len(subs) != 1 {
		t.Fatalf("ListSubmissions unexpected: subs=%+v err=%v", subs, err)
	}
	if _, err := client.GetTask(ctx, "go-task-1"); err != nil {
		t.Fatalf("GetTask failed: %v", err)
	}
	if _, err := client.UpsertDialogue(ctx, telostate.CreateDialogueRequest{
		DialogueID: "go-dlg-upsert",
		Title:      "Upserted",
	}); err != nil {
		t.Fatalf("UpsertDialogue failed: %v", err)
	}
	deletedDlg, err := client.DeleteDialogue(ctx, "go-dlg-upsert")
	if err != nil || !deletedDlg {
		t.Fatalf("DeleteDialogue failed: deleted=%v err=%v", deletedDlg, err)
	}
	merged, err := client.MergeDocument(ctx, telostate.MergeDocumentRequest{
		DialogueID: "go-dlg-1",
		DocID:      "state",
		Patch:      map[string]any{"extra": true},
	})
	if err != nil || merged.Revision != 2 {
		t.Fatalf("MergeDocument unexpected: doc=%+v err=%v", merged, err)
	}
	deletedDoc, err := client.DeleteDocument(ctx, "go-dlg-1", "state")
	if err != nil || !deletedDoc {
		t.Fatalf("DeleteDocument failed: deleted=%v err=%v", deletedDoc, err)
	}
}

func TestSchemasAndSharedBlobsOverStdio(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	c, err := telostate.NewClient(telostate.Config{Binary: testBinary(t), RootDir: root})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	spec := telostate.SchemaSpec{
		SchemaID: "notes", Target: telostate.SchemaTarget{EntryKind: "note"},
		Validation: telostate.PayloadSchema{
			Type: telostate.SchemaObject, Required: []string{"tag"},
			Properties:           map[string]telostate.PayloadSchema{"tag": {Type: telostate.SchemaString}},
			AdditionalProperties: telostate.AdditionalPropertiesPolicy{Schema: &telostate.PayloadSchema{Type: telostate.SchemaString}},
		},
		Indexes: []telostate.IndexFieldSpec{{FieldName: "tag", Path: "/tag", ValueKind: telostate.IndexText}},
	}
	doc := telostate.SchemaSpec{
		SchemaID: "flags", Target: telostate.SchemaTarget{DocumentNamespace: "flag"},
		Validation: telostate.PayloadSchema{
			Type: telostate.SchemaObject, AdditionalProperties: telostate.AdditionalPropertiesPolicy{Deny: true},
			Properties: map[string]telostate.PayloadSchema{"set": {Type: telostate.SchemaBoolean}, "n": {Type: telostate.SchemaInteger}},
		},
		Indexes: []telostate.IndexFieldSpec{{FieldName: "set", Path: "set", ValueKind: telostate.IndexBool}, {FieldName: "n", Path: "n", ValueKind: telostate.IndexInt}},
	}
	if err := c.RegisterSchema(ctx, spec); err != nil {
		t.Fatal(err)
	}
	if err := c.RegisterSchemas(ctx, []telostate.SchemaSpec{spec, doc}); err != nil {
		t.Fatal(err)
	}
	if got, err := c.ListSchemas(ctx); err != nil || len(got) != 2 || !got[0].Validation.AdditionalProperties.Deny {
		t.Fatalf("list: %+v %v", got, err)
	}
	if got, err := c.GetSchema(ctx, "notes"); err != nil || got.Validation.AdditionalProperties.Schema == nil || got.Target != spec.Target {
		t.Fatalf("get: %+v %v", got, err)
	}
	if _, err := c.CreateDialogue(ctx, telostate.CreateDialogueRequest{DialogueID: "a"}); err != nil {
		t.Fatal(err)
	}
	req := telostate.AppendEntryRequest{DialogueID: "a", Kind: "note", Payload: map[string]any{"tag": 4}}
	var remote *telostate.RemoteError
	if _, err := c.AppendEntry(ctx, req); !errors.As(err, &remote) || remote.Code != "schema_validation_failed" || !strings.Contains(remote.Reason, "$.tag") {
		t.Fatalf("unexpected validation error: %v", err)
	}
	req.Payload = map[string]string{"tag": "one", "body": strings.Repeat("x", 20000)}
	entry, err := c.AppendEntry(ctx, req)
	if err != nil || len(entry.Blobs) != 1 {
		t.Fatalf("offload: %v, blobs %v", err, entry.Blobs)
	}
	if dir, err := c.BlobsDir(ctx); err != nil || dir != filepath.Join(root, "blobs") {
		t.Fatalf("blobs_dir: %q %v", dir, err)
	}
	for digest, want := range map[string]bool{entry.Blobs[0].Digest: true, strings.Repeat("0", 64): false} {
		if got, err := c.HasBlob(ctx, digest); err != nil || got != want {
			t.Fatalf("has_blob: %v %v", got, err)
		}
	}
	if _, err := c.PutDocument(ctx, telostate.PutDocumentRequest{DocID: "f", DocKind: "flag", Snapshot: map[string]any{"set": false, "n": -3}}); err != nil {
		t.Fatal(err)
	}
	for _, q := range []telostate.QueryBySchemaFieldRequest{
		{SchemaID: "notes", FieldName: "tag", Value: telostate.TextValue("one")},
		{SchemaID: "flags", FieldName: "set", Value: telostate.BoolValue(false)},
		{SchemaID: "flags", FieldName: "n", Value: telostate.IntValue(-3)},
	} {
		q.IncludePayload = true
		hits, err := c.QueryBySchemaField(ctx, q)
		if err != nil || len(hits) != 1 || len(hits[0].Payload) == 0 {
			t.Fatalf("query %+v: %v (%d rows)", q, err, len(hits))
		}
		if q.SchemaID == "notes" && (hits[0].TargetID != entry.EntryID || len(hits[0].Payload) < 20000) {
			t.Fatal("missing hydrated payload")
		}
		if q.SchemaID == "flags" && (hits[0].TargetKind != telostate.ProjectedDocument || hits[0].ValInt == nil) {
			t.Fatal("missing document projection")
		}
	}
	for _, want := range []bool{true, false} {
		if got, err := c.UnregisterSchema(ctx, "notes"); err != nil || got != want {
			t.Fatalf("unregister: %v %v", got, err)
		}
	}
}
