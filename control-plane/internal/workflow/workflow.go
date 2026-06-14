// Package workflow provides a durable DAG execution engine for multi-step agent
// workflows. Unlike a simple sequential chain, it supports fan-out/fan-in via
// per-step dependencies, per-step retries with exponential backoff, and crash
// recovery by persisting every state transition to a [Store].
package workflow

import (
	"fmt"
	"time"
)

// StepStatus is the lifecycle state of a single step.
type StepStatus string

const (
	StepPending   StepStatus = "PENDING"
	StepRunning   StepStatus = "RUNNING"
	StepSucceeded StepStatus = "SUCCEEDED"
	StepFailed    StepStatus = "FAILED"
	// StepSkipped means an upstream dependency failed, so the step never ran.
	StepSkipped StepStatus = "SKIPPED"
)

// WorkflowStatus is the lifecycle state of the whole workflow.
type WorkflowStatus string

const (
	WorkflowPending   WorkflowStatus = "PENDING"
	WorkflowRunning   WorkflowStatus = "RUNNING"
	WorkflowSucceeded WorkflowStatus = "SUCCEEDED"
	WorkflowFailed    WorkflowStatus = "FAILED"
)

// RetryPolicy controls how a failed step is retried. A step "fails" when the
// runner returns an error or the command exits non-zero.
type RetryPolicy struct {
	// MaxAttempts is the total number of tries. Values < 1 are treated as 1.
	MaxAttempts int `json:"max_attempts"`
	// InitialBackoff is the wait before the second attempt; it doubles each
	// retry, capped at MaxBackoff.
	InitialBackoff time.Duration `json:"initial_backoff"`
	MaxBackoff     time.Duration `json:"max_backoff"`
}

// Step is one sandboxed command in a workflow DAG.
type Step struct {
	ID      string            `json:"id"`
	Image   string            `json:"image"`
	Command []string          `json:"command"`
	Env     map[string]string `json:"env,omitempty"`
	// DependsOn lists step IDs that must succeed before this step runs. An empty
	// list makes this a root step.
	DependsOn []string    `json:"depends_on,omitempty"`
	Retry     RetryPolicy `json:"retry"`

	// Execution state — persisted on every transition so a restarted control
	// plane can resume exactly where it left off.
	Status   StepStatus `json:"status"`
	Attempts int        `json:"attempts"`
	ExitCode int        `json:"exit_code"`
	Error    string     `json:"error,omitempty"`
}

// Workflow is a DAG of steps owned by a tenant.
type Workflow struct {
	ID       string         `json:"id"`
	TenantID string         `json:"tenant_id"`
	Steps    []*Step        `json:"steps"`
	Status   WorkflowStatus `json:"status"`
}

// step returns the step with the given ID, or nil.
func (w *Workflow) step(id string) *Step {
	for _, s := range w.Steps {
		if s.ID == id {
			return s
		}
	}
	return nil
}

// Validate checks structural invariants: unique non-empty step IDs, an image and
// command per step, dependencies that reference real steps, and an acyclic graph.
func (w *Workflow) Validate() error {
	if w.ID == "" {
		return fmt.Errorf("workflow id is required")
	}
	if len(w.Steps) == 0 {
		return fmt.Errorf("workflow %s has no steps", w.ID)
	}

	seen := make(map[string]bool, len(w.Steps))
	for _, s := range w.Steps {
		if s.ID == "" {
			return fmt.Errorf("workflow %s has a step with an empty id", w.ID)
		}
		if seen[s.ID] {
			return fmt.Errorf("workflow %s has duplicate step id %q", w.ID, s.ID)
		}
		seen[s.ID] = true
		if s.Image == "" {
			return fmt.Errorf("step %q has no image", s.ID)
		}
		if len(s.Command) == 0 {
			return fmt.Errorf("step %q has no command", s.ID)
		}
	}

	for _, s := range w.Steps {
		for _, dep := range s.DependsOn {
			if dep == s.ID {
				return fmt.Errorf("step %q depends on itself", s.ID)
			}
			if !seen[dep] {
				return fmt.Errorf("step %q depends on unknown step %q", s.ID, dep)
			}
		}
	}

	if cycle := w.findCycle(); cycle != "" {
		return fmt.Errorf("workflow %s has a dependency cycle through step %q", w.ID, cycle)
	}
	return nil
}

// findCycle returns a step ID involved in a cycle, or "" if the graph is acyclic.
// Standard DFS three-colour cycle detection.
func (w *Workflow) findCycle() string {
	const (
		white = 0 // unvisited
		grey  = 1 // on the current DFS stack
		black = 2 // fully explored
	)
	color := make(map[string]int, len(w.Steps))

	var visit func(id string) string
	visit = func(id string) string {
		color[id] = grey
		if s := w.step(id); s != nil {
			for _, dep := range s.DependsOn {
				switch color[dep] {
				case grey:
					return dep
				case white:
					if c := visit(dep); c != "" {
						return c
					}
				}
			}
		}
		color[id] = black
		return ""
	}

	for _, s := range w.Steps {
		if color[s.ID] == white {
			if c := visit(s.ID); c != "" {
				return c
			}
		}
	}
	return ""
}
