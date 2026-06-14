package workflow

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// Engine executes a workflow DAG to completion. It is the orchestration layer:
//
//   - fan-out: independent ready steps run concurrently (bounded by MaxParallel),
//   - fan-in: a step starts only once all of its dependencies have succeeded,
//   - retries: a failed step is retried per its RetryPolicy with exponential
//     backoff,
//   - durability: every state transition is written through to the Store, so a
//     crashed control plane can Resume from the last committed snapshot,
//   - skip propagation: if a step fails permanently, everything downstream of it
//     is marked SKIPPED rather than left hanging.
type Engine struct {
	runner StepRunner
	store  Store
	// MaxParallel caps concurrent step execution. <= 0 means "as many as are
	// ready at once".
	MaxParallel int
}

func NewEngine(runner StepRunner, store Store) *Engine {
	return &Engine{runner: runner, store: store}
}

// Run executes wf to completion, persisting after every transition. It returns
// nil only if every step succeeded; otherwise it returns an error describing the
// failure (the persisted workflow status is the source of truth).
//
// Run is also the resume path: any step left in PENDING/RUNNING (e.g. from a
// crash) is reset to PENDING and re-run, while SUCCEEDED steps are treated as
// done and never re-executed. Step execution is therefore assumed idempotent —
// each step gets a fresh sandbox.
func (e *Engine) Run(ctx context.Context, wf *Workflow) error {
	if err := wf.Validate(); err != nil {
		return fmt.Errorf("invalid workflow: %w", err)
	}

	for _, s := range wf.Steps {
		if s.Status == StepRunning || s.Status == "" || s.Status == StepPending {
			s.Status = StepPending
			s.Error = ""
		}
	}
	wf.Status = WorkflowRunning

	var (
		mu         sync.Mutex // guards wf state and the Store write-through
		persistErr error
		wg         sync.WaitGroup
	)

	limit := e.MaxParallel
	if limit <= 0 {
		limit = len(wf.Steps)
	}
	sem := make(chan struct{}, limit)
	// Buffered to len(Steps) so a completing goroutine never blocks on send,
	// even when the scheduler isn't currently waiting.
	done := make(chan struct{}, len(wf.Steps))

	// persist must be called with mu held.
	persist := func() {
		if err := e.store.Save(ctx, wf); err != nil && persistErr == nil {
			persistErr = err
		}
	}

	mu.Lock()
	persist()
	mu.Unlock()

	for {
		cancelled := ctx.Err() != nil

		mu.Lock()
		resolveSkips(wf, persist)
		var ready []*Step
		if !cancelled {
			ready = readySteps(wf)
			for _, s := range ready {
				s.Status = StepRunning
			}
			if len(ready) > 0 {
				persist()
			}
		}
		pending := countStatus(wf, StepPending)
		running := countStatus(wf, StepRunning)
		mu.Unlock()

		for _, s := range ready {
			wg.Add(1)
			sem <- struct{}{}
			go func(step *Step) {
				defer wg.Done()
				defer func() { <-sem }()

				res, err := e.runWithRetry(ctx, wf, step, &mu, persist)

				mu.Lock()
				if err != nil {
					step.Status = StepFailed
					if step.Error == "" {
						step.Error = err.Error()
					}
				} else {
					step.Status = StepSucceeded
					step.ExitCode = res.ExitCode
				}
				persist()
				mu.Unlock()

				done <- struct{}{}
			}(s)
		}

		// Termination: nothing pending, nothing running, nothing just launched.
		if running == 0 && len(ready) == 0 && (pending == 0 || cancelled) {
			break
		}

		// If we couldn't launch anything new, wait for an in-flight step to
		// finish before recomputing the ready set.
		if len(ready) == 0 {
			if cancelled {
				<-done // drain outstanding goroutines without spinning on ctx
			} else {
				select {
				case <-done:
				case <-ctx.Done():
				}
			}
		}
	}

	wg.Wait()

	mu.Lock()
	wf.Status = finalStatus(wf)
	persist()
	err := persistErr
	status := wf.Status
	mu.Unlock()

	if err != nil {
		return fmt.Errorf("workflow %s: persist failed: %w", wf.ID, err)
	}
	if status != WorkflowSucceeded {
		return fmt.Errorf("workflow %s did not succeed (status=%s)", wf.ID, status)
	}
	return nil
}

// runWithRetry runs a single step up to its retry budget. It returns success as
// soon as an attempt exits zero; otherwise it returns the last failure. mu/persist
// are used only for the brief state updates, never held across RunStep or backoff.
func (e *Engine) runWithRetry(
	ctx context.Context,
	wf *Workflow,
	step *Step,
	mu *sync.Mutex,
	persist func(),
) (StepResult, error) {
	attempts := step.Retry.MaxAttempts
	if attempts < 1 {
		attempts = 1
	}
	backoff := step.Retry.InitialBackoff

	var (
		lastRes StepResult
		lastErr error
	)
	for attempt := 1; attempt <= attempts; attempt++ {
		mu.Lock()
		step.Attempts = attempt
		persist()
		mu.Unlock()

		res, err := e.runner.RunStep(ctx, wf, step)
		lastRes = res
		if err == nil && res.ExitCode == 0 {
			return res, nil
		}
		if err != nil {
			lastErr = err
		} else {
			lastErr = fmt.Errorf("step %s exited with code %d", step.ID, res.ExitCode)
		}

		mu.Lock()
		step.ExitCode = res.ExitCode
		step.Error = lastErr.Error()
		persist()
		mu.Unlock()

		if attempt < attempts {
			if backoff > 0 {
				select {
				case <-time.After(backoff):
				case <-ctx.Done():
					return lastRes, ctx.Err()
				}
			}
			backoff *= 2
			if step.Retry.MaxBackoff > 0 && backoff > step.Retry.MaxBackoff {
				backoff = step.Retry.MaxBackoff
			}
		}
	}
	return lastRes, lastErr
}

// readySteps returns PENDING steps whose dependencies have all succeeded.
func readySteps(wf *Workflow) []*Step {
	var ready []*Step
	for _, s := range wf.Steps {
		if s.Status != StepPending {
			continue
		}
		allDone := true
		for _, dep := range s.DependsOn {
			if d := wf.step(dep); d == nil || d.Status != StepSucceeded {
				allDone = false
				break
			}
		}
		if allDone {
			ready = append(ready, s)
		}
	}
	return ready
}

// resolveSkips marks every PENDING step whose dependency failed or was skipped
// as SKIPPED, propagating transitively until the set is stable. Called with mu held.
func resolveSkips(wf *Workflow, persist func()) {
	for {
		changed := false
		for _, s := range wf.Steps {
			if s.Status != StepPending {
				continue
			}
			for _, dep := range s.DependsOn {
				d := wf.step(dep)
				if d != nil && (d.Status == StepFailed || d.Status == StepSkipped) {
					s.Status = StepSkipped
					if s.Error == "" {
						s.Error = fmt.Sprintf("skipped: dependency %q did not succeed", dep)
					}
					changed = true
					break
				}
			}
		}
		if changed {
			persist()
		} else {
			return
		}
	}
}

func countStatus(wf *Workflow, status StepStatus) int {
	n := 0
	for _, s := range wf.Steps {
		if s.Status == status {
			n++
		}
	}
	return n
}

// finalStatus is SUCCEEDED iff every step succeeded, else FAILED.
func finalStatus(wf *Workflow) WorkflowStatus {
	for _, s := range wf.Steps {
		if s.Status != StepSucceeded {
			return WorkflowFailed
		}
	}
	return WorkflowSucceeded
}
