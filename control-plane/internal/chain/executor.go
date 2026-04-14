package chain

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/runtime-fabric/fabric/control-plane/internal/api"
)

// TaskStep represents a single sandbox execution in a chain.
type TaskStep struct {
	Image   string
	Command []string
	Env     map[string]string
}

// ChainExecutor handles multi-step sandbox pipelines.
// It pipelines artifacts by ensuring steps share the same tenant and logical context.
type ChainExecutor struct {
	apiHandler *api.Handler
}

// NewChainExecutor creates a new task chain manager.
func NewChainExecutor(h *api.Handler) *ChainExecutor {
	return &ChainExecutor{apiHandler: h}
}

// ExecuteChain runs a sequence of steps. In V1, it executes them sequentially.
func (e *ChainExecutor) ExecuteChain(ctx context.Context, tenantID string, steps []TaskStep) error {
	fmt.Printf("Chain: Starting execution for tenant %s [%d steps]\n", tenantID, len(steps))

	for i, step := range steps {
		stepID := fmt.Sprintf("chain-%s-step-%d", tenantID, i)
		
		fmt.Printf("Chain: Executing step %d/%d (image=%s)\n", i+1, len(steps), step.Image)
		
		// 1. Create sandbox for this step
		err := e.apiHandler.CreateSandbox(ctx, stepID, tenantID, step.Image, "standard", "500m", "512Mi", 0, "")
		if err != nil {
			return fmt.Errorf("failed at step %d: create failed: %w", i, err)
		}

		// 2. Start sandbox
		err = e.apiHandler.StartSandbox(ctx, stepID, tenantID)
		if err != nil {
			return fmt.Errorf("failed at step %d: start failed: %w", i, err)
		}

		// 3. Simulated Command Execution
		// In production, we would call nodeAgent.ExecCommand here.
		time.Sleep(500 * time.Millisecond)

		// 4. Cleanup/Teardown
		err = e.apiHandler.DestroySandbox(ctx, stepID, tenantID)
		if err != nil {
			log.Printf("Chain Warning: failed to cleanup step %d: %v", i, err)
		}
	}

	fmt.Println("Chain: Execution completed successfully")
	return nil
}
