package workflow

import (
	"context"
	"testing"
	"time"
)

// waitForStatus polls the store until the workflow reaches the wanted status or
// the deadline elapses. Background execution makes this the natural way to test
// the Manager.
func waitForStatus(t *testing.T, store Store, id string, want WorkflowStatus) *Workflow {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		wf, err := store.Load(context.Background(), id)
		if err == nil && wf.Status == want {
			return wf
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("workflow %s did not reach %s within deadline", id, want)
	return nil
}

func TestManagerSubmitRunsToCompletion(t *testing.T) {
	store := NewMemoryStore()
	mgr := NewManager(newMockRunner(), store)

	wf := &Workflow{
		TenantID: "acme",
		Steps:    []*Step{step("a"), step("b", "a")},
	}
	if err := mgr.Submit(context.Background(), wf); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if wf.ID == "" {
		t.Fatal("Submit should assign an ID")
	}
	waitForStatus(t, store, wf.ID, WorkflowSucceeded)
}

func TestManagerRecoversIncompleteWorkflows(t *testing.T) {
	store := NewMemoryStore()

	// Simulate a crash: one workflow mid-flight, one already finished.
	interrupted := &Workflow{
		ID:       "wf-interrupted",
		TenantID: "acme",
		Status:   WorkflowRunning,
		Steps: []*Step{
			{ID: "a", Image: "busybox", Command: []string{"true"}, Status: StepSucceeded},
			{ID: "b", Image: "busybox", Command: []string{"true"}, DependsOn: []string{"a"}, Status: StepRunning},
		},
	}
	finished := &Workflow{
		ID:       "wf-finished",
		TenantID: "acme",
		Status:   WorkflowSucceeded,
		Steps:    []*Step{{ID: "x", Image: "busybox", Command: []string{"true"}, Status: StepSucceeded}},
	}
	for _, wf := range []*Workflow{interrupted, finished} {
		if err := store.Save(context.Background(), wf); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}

	runner := newMockRunner()
	mgr := NewManager(runner, store)
	if err := mgr.RecoverIncomplete(context.Background()); err != nil {
		t.Fatalf("RecoverIncomplete: %v", err)
	}

	waitForStatus(t, store, "wf-interrupted", WorkflowSucceeded)

	// The interrupted workflow's only outstanding step (b) should run exactly once;
	// its already-succeeded step (a) must not re-run, and the finished workflow
	// must not be touched at all.
	if runner.callCount("a") != 0 {
		t.Fatal("recovery re-ran an already-succeeded step")
	}
	if runner.callCount("b") != 1 {
		t.Fatalf("recovery ran step b %d times, want 1", runner.callCount("b"))
	}
	if runner.callCount("x") != 0 {
		t.Fatal("recovery touched an already-finished workflow")
	}
}
