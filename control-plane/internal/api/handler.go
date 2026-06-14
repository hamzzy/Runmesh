package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/runtime-fabric/fabric/control-plane/internal/metrics"
	"github.com/runtime-fabric/fabric/control-plane/internal/state"
	"github.com/runtime-fabric/fabric/pkg/nodeagentclient"
	"github.com/runtime-fabric/fabric/pkg/noderegistry"
)

var ErrPermissionDenied = errors.New("permission denied: tenant mismatch")

const pendingPrefix = "/fabric/pending/"
const sandboxPrefix = "/fabric/sandboxes/"

// pendingRequest is written to etcd so the scheduler can pick it up.
type pendingRequest struct {
	SandboxID    string `json:"sandbox_id"`
	Image        string `json:"image"`
	RuntimeClass string `json:"runtime_class"`
	CPU          string `json:"cpu"`
	Memory       string `json:"memory"`
	TTL          int32  `json:"ttl,omitempty"`
	TenantID     string `json:"tenant_id"`
	CheckpointID string `json:"checkpoint_id,omitempty"`
}

// Handler implements the control-plane business logic.
type Handler struct {
	store      state.Store
	etcdClient *clientv3.Client
}

func NewHandler(store state.Store, etcdClient *clientv3.Client) *Handler {
	return &Handler{store: store, etcdClient: etcdClient}
}

func expiresAtKey(id string) string {
	return sandboxPrefix + id + "/expires_at"
}

func createdAtKey(id string) string {
	return sandboxPrefix + id + "/created_at"
}

func imageKey(id string) string {
	return sandboxPrefix + id + "/image"
}

func runtimeClassKey(id string) string {
	return sandboxPrefix + id + "/runtime_class"
}

func cpuKey(id string) string {
	return sandboxPrefix + id + "/cpu"
}

func memoryKey(id string) string {
	return sandboxPrefix + id + "/memory"
}

// verifyTenant checks that requestingTenant owns the sandbox.
func (h *Handler) verifyTenant(ctx context.Context, sandboxID string, requestingTenant string) error {
	owner, err := h.store.GetSandboxTenant(ctx, sandboxID)
	if err != nil {
		return fmt.Errorf("failed to lookup sandbox tenant: %w", err)
	}
	if owner != requestingTenant {
		return fmt.Errorf("%w: sandbox %s belongs to %s, not %s",
			ErrPermissionDenied, sandboxID, owner, requestingTenant)
	}
	return nil
}

// CreateSandbox saves the sandbox to the store and publishes a pending scheduling
// request to etcd so the scheduler picks it up.
func (h *Handler) CreateSandbox(
	ctx context.Context,
	id, tenantID, image, runtimeClass, cpu, memory string, ttl int32, checkpointID string,
) error {
	if err := h.store.SaveSandbox(ctx, id, "PENDING"); err != nil {
		return err
	}
	if err := h.store.SaveSandboxTenant(ctx, id, tenantID); err != nil {
		return err
	}

	// Publish scheduling request — the scheduler watches this prefix.
	// Skipped when etcdClient is nil (unit test mode).
	if h.etcdClient == nil {
		return nil
	}

	req := pendingRequest{
		SandboxID:    id,
		Image:        image,
		RuntimeClass: runtimeClass,
		CPU:          cpu,
		Memory:       memory,
		TTL:          ttl,
		TenantID:     tenantID,
		CheckpointID: checkpointID,
	}
	data, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("failed to marshal pending request: %w", err)
	}
	if _, err = h.etcdClient.Put(ctx, pendingPrefix+id, string(data)); err != nil {
		return err
	}
	if _, err := h.etcdClient.Put(ctx, imageKey(id), image); err != nil {
		return fmt.Errorf("failed to persist sandbox image: %w", err)
	}
	if _, err := h.etcdClient.Put(ctx, runtimeClassKey(id), runtimeClass); err != nil {
		return fmt.Errorf("failed to persist sandbox runtime class: %w", err)
	}
	if _, err := h.etcdClient.Put(ctx, cpuKey(id), cpu); err != nil {
		return fmt.Errorf("failed to persist sandbox cpu: %w", err)
	}
	if _, err := h.etcdClient.Put(ctx, memoryKey(id), memory); err != nil {
		return fmt.Errorf("failed to persist sandbox memory: %w", err)
	}
	if _, err := h.etcdClient.Put(ctx, createdAtKey(id), strconv.FormatInt(time.Now().Unix(), 10)); err != nil {
		return fmt.Errorf("failed to persist sandbox create time: %w", err)
	}
	if ttl > 0 {
		expiresAt := time.Now().Add(time.Duration(ttl) * time.Second).Unix()
		if _, err := h.etcdClient.Put(ctx, expiresAtKey(id), strconv.FormatInt(expiresAt, 10)); err != nil {
			return fmt.Errorf("failed to persist sandbox ttl: %w", err)
		}
	}

	metrics.SandboxCreateTotal.Inc()
	metrics.SandboxActiveCount.Inc()
	return nil
}

// StartSandbox verifies tenant and transitions status to STARTING.
func (h *Handler) StartSandbox(ctx context.Context, id string, tenantID string) error {
	if err := h.verifyTenant(ctx, id, tenantID); err != nil {
		return err
	}
	return h.store.UpdateStatus(ctx, id, "STARTING")
}

// StopSandbox verifies tenant and transitions status to STOPPING.
func (h *Handler) StopSandbox(ctx context.Context, id string, tenantID string) error {
	if err := h.verifyTenant(ctx, id, tenantID); err != nil {
		return err
	}
	return h.store.UpdateStatus(ctx, id, "STOPPING")
}

// DestroySandbox verifies tenant and removes the sandbox from the store.
func (h *Handler) DestroySandbox(ctx context.Context, id string, tenantID string) error {
	if err := h.verifyTenant(ctx, id, tenantID); err != nil {
		return err
	}
	return h.destroySandbox(ctx, id, tenantID)
}

// DestroyExpiredSandbox removes a sandbox whose TTL has elapsed.
func (h *Handler) DestroyExpiredSandbox(ctx context.Context, id string) error {
	tenantID, err := h.store.GetSandboxTenant(ctx, id)
	if err != nil {
		if errors.Is(err, state.ErrNotFound) {
			return nil
		}
		return err
	}
	return h.destroySandbox(ctx, id, tenantID)
}

// GetSandboxStatus returns the lifecycle status of a sandbox (PENDING, STARTING,
// RUNNING, ERROR, ...). Used by the workflow runner to wait until a step's
// sandbox is actually running before exec'ing into it.
func (h *Handler) GetSandboxStatus(ctx context.Context, id string) (string, error) {
	return h.store.GetSandbox(ctx, id)
}

// GetNode returns the node address for a sandbox after verifying tenant ownership.
// Used by the gRPC layer to proxy streaming RPCs to the right node agent.
func (h *Handler) GetNode(ctx context.Context, id string, tenantID string) (string, error) {
	if err := h.verifyTenant(ctx, id, tenantID); err != nil {
		return "", err
	}
	nodeID, err := h.store.GetSandboxNode(ctx, id)
	if err != nil {
		return "", fmt.Errorf("sandbox %s has no assigned node: %w", id, err)
	}
	// nodeID is the gRPC address (host:port) stored by the scheduler.
	return nodeID, nil
}

// MigrateSandbox orchestrates a cross-node live migration.
func (h *Handler) MigrateSandbox(ctx context.Context, id string, tenantID string, targetNodeID string) error {
	if err := h.verifyTenant(ctx, id, tenantID); err != nil {
		return err
	}

	sourceNodeID, err := h.store.GetSandboxNode(ctx, id)
	if err != nil {
		return fmt.Errorf("failed to locate source node: %w", err)
	}

	fmt.Printf("Migration: %s → %s (sandbox %s)\n", sourceNodeID, targetNodeID, id)

	cli := nodeagentclient.NewNodeAgentClient(sourceNodeID)
	if err := cli.DispatchMigrate(ctx, id, tenantID, targetNodeID); err != nil {
		return fmt.Errorf("node migration failed: %w", err)
	}

	if err := h.store.SaveSandboxNode(ctx, id, targetNodeID); err != nil {
		return err
	}
	return h.store.UpdateStatus(ctx, id, "RUNNING")
}

// FindAvailableNode queries the node registry and returns the address of the
// node with the most free CPU — used by self-healing evacuation.
func (h *Handler) FindAvailableNode(ctx context.Context, excludeNodeID string) (string, error) {
	reg := noderegistry.NewNodeRegistry(h.etcdClient)
	nodes, err := reg.ListNodes(ctx)
	if err != nil || len(nodes) == 0 {
		return "", fmt.Errorf("no nodes available: %w", err)
	}

	var best *noderegistry.NodeInfo
	for _, n := range nodes {
		if n.ID == excludeNodeID {
			continue
		}
		if best == nil || n.AvailableCPU() > best.AvailableCPU() {
			best = n
		}
	}
	if best == nil {
		return "", fmt.Errorf("no node available besides %s", excludeNodeID)
	}
	return best.ID, nil
}

func (h *Handler) destroySandbox(ctx context.Context, id string, tenantID string) error {
	nodeID, err := h.store.GetSandboxNode(ctx, id)
	switch {
	case err == nil:
		cli := nodeagentclient.NewNodeAgentClient(nodeID)
		if derr := cli.DispatchDestroy(ctx, id, tenantID); derr != nil {
			return fmt.Errorf("destroy dispatch failed for sandbox %s on node %s: %w", id, nodeID, derr)
		}
	case errors.Is(err, state.ErrNotFound):
		// The sandbox was never assigned to a node or the assignment was already cleaned up.
	default:
		return fmt.Errorf("failed to lookup sandbox node: %w", err)
	}

	if err := h.store.DeleteSandbox(ctx, id); err != nil {
		return err
	}
	if h.etcdClient != nil {
		_, _ = h.etcdClient.Delete(ctx, sandboxPrefix+id+"/", clientv3.WithPrefix())
		_, _ = h.etcdClient.Delete(ctx, pendingPrefix+id)
	}

	metrics.SandboxDestroyTotal.Inc()
	metrics.SandboxActiveCount.Dec()
	return nil
}
