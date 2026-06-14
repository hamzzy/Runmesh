package workflow

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// mockRunner records calls and lets a test script per-step behaviour by attempt
// number. It also records completion order to assert DAG ordering.
type mockRunner struct {
	mu     sync.Mutex
	calls  map[string]int
	order  []string
	behave func(step *Step, attempt int) (StepResult, error)
}

func newMockRunner() *mockRunner {
	return &mockRunner{calls: make(map[string]int)}
}

func (m *mockRunner) RunStep(ctx context.Context, wf *Workflow, step *Step) (StepResult, error) {
	m.mu.Lock()
	m.calls[step.ID]++
	attempt := m.calls[step.ID]
	m.order = append(m.order, step.ID)
	behave := m.behave
	m.mu.Unlock()

	if behave != nil {
		return behave(step, attempt)
	}
	return StepResult{ExitCode: 0}, nil
}

func (m *mockRunner) callCount(id string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls[id]
}

func (m *mockRunner) ranBefore(a, b string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	ai, bi := -1, -1
	for i, id := range m.order {
		if id == a && ai == -1 {
			ai = i
		}
		if id == b {
			bi = i
		}
	}
	return ai != -1 && bi != -1 && ai < bi
}

func step(id string, deps ...string) *Step {
	return &Step{
		ID:        id,
		Image:     "busybox",
		Command:   []string{"true"},
		DependsOn: deps,
	}
}

func TestLinearChainSucceeds(t *testing.T) {
	wf := &Workflow{
		ID:       "wf-linear",
		TenantID: "acme",
		Steps:    []*Step{step("a"), step("b", "a"), step("c", "b")},
	}
	runner := newMockRunner()
	store := NewMemoryStore()

	if err := NewEngine(runner, store).Run(context.Background(), wf); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if !runner.ranBefore("a", "b") || !runner.ranBefore("b", "c") {
		t.Fatalf("steps ran out of order: %v", runner.order)
	}

	saved, _ := store.Load(context.Background(), wf.ID)
	if saved.Status != WorkflowSucceeded {
		t.Fatalf("persisted status = %s, want SUCCEEDED", saved.Status)
	}
	for _, s := range saved.Steps {
		if s.Status != StepSucceeded {
			t.Fatalf("step %s status = %s, want SUCCEEDED", s.ID, s.Status)
		}
	}
}

func TestDiamondFanOutFanIn(t *testing.T) {
	// a → {b, c} → d
	wf := &Workflow{
		ID:       "wf-diamond",
		TenantID: "acme",
		Steps:    []*Step{step("a"), step("b", "a"), step("c", "a"), step("d", "b", "c")},
	}
	runner := newMockRunner()
	store := NewMemoryStore()

	if err := NewEngine(runner, store).Run(context.Background(), wf); err != nil {
		t.Fatalf("Run: %v", err)
	}

	// Fan-in: d must run after both b and c. Fan-out: b and c both after a.
	if !runner.ranBefore("a", "b") || !runner.ranBefore("a", "c") {
		t.Fatalf("fan-out broken: %v", runner.order)
	}
	if !runner.ranBefore("b", "d") || !runner.ranBefore("c", "d") {
		t.Fatalf("fan-in broken: d ran before a dependency: %v", runner.order)
	}
	for _, id := range []string{"a", "b", "c", "d"} {
		if runner.callCount(id) != 1 {
			t.Fatalf("step %s ran %d times, want 1", id, runner.callCount(id))
		}
	}
}

func TestRetryThenSucceed(t *testing.T) {
	wf := &Workflow{
		ID:       "wf-retry",
		TenantID: "acme",
		Steps: []*Step{{
			ID:      "flaky",
			Image:   "busybox",
			Command: []string{"true"},
			Retry:   RetryPolicy{MaxAttempts: 3, InitialBackoff: time.Millisecond},
		}},
	}
	runner := newMockRunner()
	// Fail (non-zero exit) on attempt 1, succeed on attempt 2.
	runner.behave = func(s *Step, attempt int) (StepResult, error) {
		if attempt < 2 {
			return StepResult{ExitCode: 1}, nil
		}
		return StepResult{ExitCode: 0}, nil
	}
	store := NewMemoryStore()

	if err := NewEngine(runner, store).Run(context.Background(), wf); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if runner.callCount("flaky") != 2 {
		t.Fatalf("flaky ran %d times, want 2 (one retry)", runner.callCount("flaky"))
	}
	saved, _ := store.Load(context.Background(), wf.ID)
	if saved.Steps[0].Attempts != 2 {
		t.Fatalf("persisted attempts = %d, want 2", saved.Steps[0].Attempts)
	}
}

func TestPermanentFailureSkipsDownstream(t *testing.T) {
	// a(fail) → b → c ; and an independent d that should still succeed.
	wf := &Workflow{
		ID:       "wf-fail",
		TenantID: "acme",
		Steps: []*Step{
			{ID: "a", Image: "busybox", Command: []string{"false"}, Retry: RetryPolicy{MaxAttempts: 2, InitialBackoff: time.Millisecond}},
			step("b", "a"),
			step("c", "b"),
			step("d"),
		},
	}
	runner := newMockRunner()
	runner.behave = func(s *Step, attempt int) (StepResult, error) {
		if s.ID == "a" {
			return StepResult{ExitCode: 1}, nil
		}
		return StepResult{ExitCode: 0}, nil
	}
	store := NewMemoryStore()

	err := NewEngine(runner, store).Run(context.Background(), wf)
	if err == nil {
		t.Fatal("expected Run to return an error for a failed workflow")
	}

	saved, _ := store.Load(context.Background(), wf.ID)
	want := map[string]StepStatus{
		"a": StepFailed,
		"b": StepSkipped,
		"c": StepSkipped,
		"d": StepSucceeded,
	}
	for _, s := range saved.Steps {
		if s.Status != want[s.ID] {
			t.Fatalf("step %s status = %s, want %s", s.ID, s.Status, want[s.ID])
		}
	}
	if runner.callCount("a") != 2 {
		t.Fatalf("a ran %d times, want 2 (retry budget exhausted)", runner.callCount("a"))
	}
	if runner.callCount("b") != 0 || runner.callCount("c") != 0 {
		t.Fatal("skipped steps must never invoke the runner")
	}
	if saved.Status != WorkflowFailed {
		t.Fatalf("workflow status = %s, want FAILED", saved.Status)
	}
}

func TestResumeSkipsCompletedSteps(t *testing.T) {
	// Simulate a crash mid-workflow: a already SUCCEEDED, b was left RUNNING.
	store := NewMemoryStore()
	persisted := &Workflow{
		ID:       "wf-resume",
		TenantID: "acme",
		Status:   WorkflowRunning,
		Steps: []*Step{
			{ID: "a", Image: "busybox", Command: []string{"true"}, Status: StepSucceeded},
			{ID: "b", Image: "busybox", Command: []string{"true"}, DependsOn: []string{"a"}, Status: StepRunning},
		},
	}
	if err := store.Save(context.Background(), persisted); err != nil {
		t.Fatalf("seed store: %v", err)
	}

	loaded, _ := store.Load(context.Background(), "wf-resume")
	runner := newMockRunner()
	if err := NewEngine(runner, store).Run(context.Background(), loaded); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if runner.callCount("a") != 0 {
		t.Fatal("resume must not re-run an already-SUCCEEDED step")
	}
	if runner.callCount("b") != 1 {
		t.Fatalf("resume must run the interrupted step b once, got %d", runner.callCount("b"))
	}
}

func TestValidateRejectsCycle(t *testing.T) {
	wf := &Workflow{
		ID:       "wf-cycle",
		TenantID: "acme",
		Steps:    []*Step{step("a", "b"), step("b", "a")},
	}
	if err := wf.Validate(); err == nil {
		t.Fatal("expected a cycle to be rejected")
	}
}

func TestValidateRejectsUnknownDependency(t *testing.T) {
	wf := &Workflow{
		ID:       "wf-bad-dep",
		TenantID: "acme",
		Steps:    []*Step{step("a", "ghost")},
	}
	if err := wf.Validate(); err == nil {
		t.Fatal("expected an unknown dependency to be rejected")
	}
}

func TestMaxParallelSerialises(t *testing.T) {
	// Two independent steps with MaxParallel=1 must not overlap.
	var (
		mu       sync.Mutex
		inflight int
		maxSeen  int
	)
	wf := &Workflow{
		ID:       "wf-parallel",
		TenantID: "acme",
		Steps:    []*Step{step("x"), step("y")},
	}
	runner := newMockRunner()
	runner.behave = func(s *Step, attempt int) (StepResult, error) {
		mu.Lock()
		inflight++
		if inflight > maxSeen {
			maxSeen = inflight
		}
		mu.Unlock()
		time.Sleep(5 * time.Millisecond)
		mu.Lock()
		inflight--
		mu.Unlock()
		return StepResult{ExitCode: 0}, nil
	}

	eng := NewEngine(runner, NewMemoryStore())
	eng.MaxParallel = 1
	if err := eng.Run(context.Background(), wf); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if maxSeen != 1 {
		t.Fatalf("observed %d concurrent steps with MaxParallel=1", maxSeen)
	}
}

// Ensure the production runner type satisfies the interface the engine needs.
var _ StepRunner = (*SandboxRunner)(nil)

func Example() {
	wf := &Workflow{
		ID:       "demo",
		TenantID: "acme",
		Steps: []*Step{
			step("fetch"),
			step("process", "fetch"),
		},
	}
	_ = NewEngine(newMockRunner(), NewMemoryStore()).Run(context.Background(), wf)
	fmt.Println(wf.Status)
	// Output: SUCCEEDED
}
