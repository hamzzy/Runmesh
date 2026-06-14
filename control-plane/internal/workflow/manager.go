package workflow

import (
	"context"
	"fmt"
	"log"
	"sync"

	"github.com/google/uuid"
)

// Manager owns the lifecycle of workflows: it accepts submissions, runs them in
// the background, and — crucially for durability — resumes any workflow left
// unfinished by a previous control-plane instance on startup.
//
// The engine already persists every transition and treats Run as a resume; the
// Manager is the piece that decides *which* workflows to (re)run and tracks
// what's currently in flight so the same workflow isn't launched twice.
type Manager struct {
	engine *Engine
	store  Store

	mu      sync.Mutex
	running map[string]bool
}

func NewManager(runner StepRunner, store Store) *Manager {
	return &Manager{
		engine:  NewEngine(runner, store),
		store:   store,
		running: make(map[string]bool),
	}
}

// Submit validates a workflow, persists it as PENDING, and launches execution in
// the background. It returns once the workflow is durably recorded — so a crash
// immediately after Submit still leaves a workflow the recovery loop will pick up.
func (m *Manager) Submit(ctx context.Context, wf *Workflow) error {
	if wf.ID == "" {
		wf.ID = "wf-" + uuid.New().String()[:8]
	}
	for _, s := range wf.Steps {
		if s.Status == "" {
			s.Status = StepPending
		}
	}
	if err := wf.Validate(); err != nil {
		return err
	}
	wf.Status = WorkflowPending
	if err := m.store.Save(ctx, wf); err != nil {
		return fmt.Errorf("persist workflow %s: %w", wf.ID, err)
	}
	m.launch(wf.ID)
	return nil
}

// Get returns the current persisted state of a workflow.
func (m *Manager) Get(ctx context.Context, id string) (*Workflow, error) {
	return m.store.Load(ctx, id)
}

// List returns all known workflow IDs.
func (m *Manager) List(ctx context.Context) ([]string, error) {
	return m.store.List(ctx)
}

// RecoverIncomplete scans the store and resumes every workflow that isn't in a
// terminal state. Call this once on control-plane startup: it's what makes
// durability end-to-end rather than a capability waiting for an external caller.
func (m *Manager) RecoverIncomplete(ctx context.Context) error {
	ids, err := m.store.List(ctx)
	if err != nil {
		return err
	}
	resumed := 0
	for _, id := range ids {
		wf, err := m.store.Load(ctx, id)
		if err != nil {
			log.Printf("workflow recovery: skipping %s: %v", id, err)
			continue
		}
		if wf.Status == WorkflowSucceeded || wf.Status == WorkflowFailed {
			continue
		}
		log.Printf("workflow recovery: resuming %s (status=%s)", id, wf.Status)
		m.launch(id)
		resumed++
	}
	if resumed > 0 {
		log.Printf("workflow recovery: resumed %d incomplete workflow(s)", resumed)
	}
	return nil
}

// launch runs the workflow in a background goroutine, de-duplicating against
// anything already in flight. Execution uses a background context so it isn't
// tied to the request that triggered it — an interrupted run is picked up again
// by RecoverIncomplete on the next start.
func (m *Manager) launch(id string) {
	m.mu.Lock()
	if m.running[id] {
		m.mu.Unlock()
		return
	}
	m.running[id] = true
	m.mu.Unlock()

	go func() {
		defer func() {
			m.mu.Lock()
			delete(m.running, id)
			m.mu.Unlock()
		}()

		wf, err := m.store.Load(context.Background(), id)
		if err != nil {
			log.Printf("workflow %s: failed to load for execution: %v", id, err)
			return
		}
		if err := m.engine.Run(context.Background(), wf); err != nil {
			log.Printf("workflow %s: %v", id, err)
		} else {
			log.Printf("workflow %s: completed successfully", id)
		}
	}()
}
