package workflow

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/runtime-fabric/fabric/pkg/nodeagentclient"
)

// StepResult is the outcome of running a single step.
type StepResult struct {
	ExitCode int
	Stdout   string
	Stderr   string
}

// StepRunner executes one step and reports its result. The engine depends only
// on this interface, so the orchestration logic is tested against a fake runner
// while production uses [SandboxRunner]. A non-nil error means the step could
// not be run at all (infrastructure failure); a zero error with a non-zero
// ExitCode means the command ran but failed.
type StepRunner interface {
	RunStep(ctx context.Context, wf *Workflow, step *Step) (StepResult, error)
}

// sandboxControl is the slice of the control-plane API handler the runner needs.
// *api.Handler satisfies it; narrowing to an interface keeps the runner testable
// and the dependency explicit.
type sandboxControl interface {
	CreateSandbox(ctx context.Context, id, tenantID, image, runtimeClass, cpu, memory string, ttl int32, checkpointID string) error
	DestroySandbox(ctx context.Context, id, tenantID string) error
	GetNode(ctx context.Context, id, tenantID string) (string, error)
	GetSandboxStatus(ctx context.Context, id string) (string, error)
}

// SandboxRunner runs each step in its own fresh sandbox: create → wait for the
// scheduler to place and start it → exec the command → tear it down. Isolation
// per step is the whole point; nothing leaks between steps except the data the
// workflow author threads through explicitly.
type SandboxRunner struct {
	control sandboxControl
	// CPU/Memory/RuntimeClass applied to every step's sandbox.
	CPU          string
	Memory       string
	RuntimeClass string
	// ReadyTimeout bounds how long to wait for the scheduler to place a sandbox.
	ReadyTimeout time.Duration
	// PollInterval is how often to check whether the sandbox has a node yet.
	PollInterval time.Duration
}

// NewSandboxRunner builds a runner with sensible defaults.
func NewSandboxRunner(control sandboxControl) *SandboxRunner {
	return &SandboxRunner{
		control:      control,
		CPU:          "500m",
		Memory:       "512Mi",
		RuntimeClass: "standard",
		ReadyTimeout: 60 * time.Second,
		PollInterval: 250 * time.Millisecond,
	}
}

// RunStep implements StepRunner.
func (r *SandboxRunner) RunStep(ctx context.Context, wf *Workflow, step *Step) (StepResult, error) {
	sandboxID := fmt.Sprintf("wf-%s-%s", wf.ID, step.ID)

	if err := r.control.CreateSandbox(
		ctx, sandboxID, wf.TenantID, step.Image, r.RuntimeClass, r.CPU, r.Memory, 0, "",
	); err != nil {
		return StepResult{}, fmt.Errorf("create sandbox for step %s: %w", step.ID, err)
	}
	// Always attempt teardown, even if exec fails partway.
	defer func() {
		_ = r.control.DestroySandbox(context.Background(), sandboxID, wf.TenantID)
	}()

	nodeAddr, err := r.waitForRunning(ctx, sandboxID, wf.TenantID)
	if err != nil {
		return StepResult{}, fmt.Errorf("step %s never became runnable: %w", step.ID, err)
	}

	res, err := nodeagentclient.NewNodeAgentClient(nodeAddr).
		DispatchExec(ctx, sandboxID, wf.TenantID, step.Command, step.Env)
	if err != nil {
		return StepResult{}, fmt.Errorf("exec step %s: %w", step.ID, err)
	}
	return StepResult{ExitCode: res.ExitCode, Stdout: res.Stdout, Stderr: res.Stderr}, nil
}

// waitForRunning polls until the scheduler has placed, created, and *started*
// the sandbox — not merely assigned a node. The scheduler assigns a node and
// then creates+starts the container asynchronously, so waiting only for node
// assignment races exec ahead of container creation. It returns the node agent
// address to dial for exec, and fails fast if the sandbox enters ERROR.
func (r *SandboxRunner) waitForRunning(ctx context.Context, sandboxID, tenantID string) (string, error) {
	deadline := time.Now().Add(r.ReadyTimeout)
	ticker := time.NewTicker(r.PollInterval)
	defer ticker.Stop()

	for {
		status, err := r.control.GetSandboxStatus(ctx, sandboxID)
		if err == nil {
			switch strings.ToUpper(status) {
			case "RUNNING":
				return r.control.GetNode(ctx, sandboxID, tenantID)
			case "ERROR":
				return "", fmt.Errorf("sandbox %s entered ERROR state", sandboxID)
			}
		}
		if time.Now().After(deadline) {
			return "", fmt.Errorf("timed out after %s waiting for sandbox to run (last status=%q)", r.ReadyTimeout, status)
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-ticker.C:
		}
	}
}
