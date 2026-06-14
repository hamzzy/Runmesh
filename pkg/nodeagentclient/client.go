package nodeagentclient

import (
	"context"
	"fmt"
	"io"
	"strings"

	pb "github.com/runtime-fabric/fabric/api/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// SandboxSpec mirrors the proto SandboxSpec for internal dispatch.
type SandboxSpec struct {
	Image        string
	RuntimeClass string
	CPU          string
	Memory       string
	TTL          int32
	Snapshot     string
	TenantID     string
	CheckpointID string
}

// NodeAgentClient communicates with a single node agent over gRPC.
type NodeAgentClient struct {
	address string
}

func NewNodeAgentClient(address string) *NodeAgentClient {
	return &NodeAgentClient{address: address}
}

func (c *NodeAgentClient) withClient(ctx context.Context, fn func(pb.SandboxServiceClient) error) error {
	conn, err := grpc.DialContext(ctx, c.address,
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("failed to dial node %s: %w", c.address, err)
	}
	defer conn.Close()
	return fn(pb.NewSandboxServiceClient(conn))
}

// DispatchCreate sends a CreateSandbox RPC to the node agent, including the
// caller-assigned sandbox ID so the node agent doesn't generate its own.
func (c *NodeAgentClient) DispatchCreate(ctx context.Context, sandboxID string, spec SandboxSpec) error {
	return c.withClient(ctx, func(cl pb.SandboxServiceClient) error {
		_, err := cl.CreateSandbox(ctx, &pb.CreateSandboxRequest{
			SandboxId: sandboxID,
			Spec: &pb.SandboxSpec{
				Image:        spec.Image,
				RuntimeClass: spec.RuntimeClass,
				Cpu:          spec.CPU,
				Memory:       spec.Memory,
				Ttl:          spec.TTL,
				TenantId:     spec.TenantID,
				CheckpointId: spec.CheckpointID,
			},
		})
		return err
	})
}

// DispatchStart sends a StartSandbox RPC.
func (c *NodeAgentClient) DispatchStart(ctx context.Context, sandboxID string, tenantID string) error {
	return c.withClient(ctx, func(cl pb.SandboxServiceClient) error {
		_, err := cl.StartSandbox(ctx, &pb.StartSandboxRequest{
			Id:       sandboxID,
			TenantId: tenantID,
		})
		return err
	})
}

// DispatchStop sends a StopSandbox (SIGTERM) RPC.
func (c *NodeAgentClient) DispatchStop(ctx context.Context, sandboxID string, tenantID string) error {
	return c.withClient(ctx, func(cl pb.SandboxServiceClient) error {
		_, err := cl.StopSandbox(ctx, &pb.StopSandboxRequest{
			Id:       sandboxID,
			TenantId: tenantID,
		})
		return err
	})
}

// DispatchDestroy sends a DestroySandbox RPC.
func (c *NodeAgentClient) DispatchDestroy(ctx context.Context, sandboxID string, tenantID string) error {
	return c.withClient(ctx, func(cl pb.SandboxServiceClient) error {
		_, err := cl.DestroySandbox(ctx, &pb.DestroySandboxRequest{
			Id:       sandboxID,
			TenantId: tenantID,
		})
		return err
	})
}

// DispatchPause freezes a running task (cgroups freeze via containerd).
// Used by the warm pool manager to prepare a sandbox for fast claiming.
func (c *NodeAgentClient) DispatchPause(ctx context.Context, sandboxID string) error {
	return c.withClient(ctx, func(cl pb.SandboxServiceClient) error {
		_, err := cl.PauseSandbox(ctx, &pb.PauseSandboxRequest{
			Id:       sandboxID,
			TenantId: "system",
		})
		return err
	})
}

// DispatchResume unfreezes a warm (paused) sandbox so it can serve a new request.
func (c *NodeAgentClient) DispatchResume(ctx context.Context, sandboxID string, tenantID string) error {
	return c.withClient(ctx, func(cl pb.SandboxServiceClient) error {
		_, err := cl.ResumeSandbox(ctx, &pb.ResumeSandboxRequest{
			Id:       sandboxID,
			TenantId: tenantID,
		})
		return err
	})
}

// ExecResult is the captured outcome of running a command inside a sandbox.
type ExecResult struct {
	Stdout   string
	Stderr   string
	ExitCode int
}

// DispatchExec runs a command inside a running sandbox and drains the streaming
// response into a single result. The node agent streams stdout/stderr as data
// chunks (exit_code 0) and terminates with one empty-data chunk carrying the
// real exit code — see runtime::containerd::exec_command.
func (c *NodeAgentClient) DispatchExec(
	ctx context.Context,
	sandboxID, tenantID string,
	command []string,
	env map[string]string,
) (ExecResult, error) {
	var res ExecResult
	err := c.withClient(ctx, func(cl pb.SandboxServiceClient) error {
		stream, err := cl.ExecCommand(ctx, &pb.ExecRequest{
			Id:       sandboxID,
			TenantId: tenantID,
			Command:  command,
			Env:      env,
		})
		if err != nil {
			return err
		}

		var stdout, stderr strings.Builder
		for {
			msg, err := stream.Recv()
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
			// The terminating chunk has no data and carries the exit code.
			if len(msg.Data) == 0 {
				res.ExitCode = int(msg.ExitCode)
				continue
			}
			if msg.IsStderr {
				stderr.Write(msg.Data)
			} else {
				stdout.Write(msg.Data)
			}
		}
		res.Stdout = stdout.String()
		res.Stderr = stderr.String()
		return nil
	})
	return res, err
}

// DispatchMigrate triggers checkpoint-and-stream on the source node.
func (c *NodeAgentClient) DispatchMigrate(ctx context.Context, sandboxID string, tenantID string, targetNodeID string) error {
	return c.withClient(ctx, func(cl pb.SandboxServiceClient) error {
		_, err := cl.MigrateSandbox(ctx, &pb.MigrateRequest{
			Id:           sandboxID,
			TenantId:     tenantID,
			TargetNodeId: targetNodeID,
		})
		return err
	})
}
