package noderegistry

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	nodeKeyPrefix = "/fabric/nodes/"
	leaseTTL      = 30 // seconds — node must heartbeat within this window
)

// NodeInfo represents a registered node's advertised capacity and state.
type NodeInfo struct {
	ID             string         `json:"id"`
	Address        string         `json:"address"`          // e.g. "10.0.1.5:50051"
	TotalCPUMillis int64          `json:"total_cpu_millis"` // e.g. 4000 = 4 cores
	TotalMemoryMiB int64          `json:"total_memory_mib"` // e.g. 8192
	UsedCPUMillis  int64          `json:"used_cpu_millis"`
	UsedMemoryMiB  int64          `json:"used_memory_mib"`
	RuntimeClasses []string       `json:"runtime_classes"`  // e.g. ["standard", "sandboxed"]
	WarmPoolCounts map[string]int `json:"warm_pool_counts"` // image -> count of WARM sandboxes
	LastHeartbeat  int64          `json:"last_heartbeat"`
}

// AvailableCPU returns remaining allocatable CPU in millicores.
func (n *NodeInfo) AvailableCPU() int64 {
	return n.TotalCPUMillis - n.UsedCPUMillis
}

// AvailableMemory returns remaining allocatable memory in MiB.
func (n *NodeInfo) AvailableMemory() int64 {
	return n.TotalMemoryMiB - n.UsedMemoryMiB
}

// SupportsRuntime checks if the node can run a given runtime class.
func (n *NodeInfo) SupportsRuntime(class string) bool {
	requested := normalizeRuntimeClass(class)
	for _, rc := range n.RuntimeClasses {
		if normalizeRuntimeClass(rc) == requested {
			return true
		}
	}
	return false
}

func normalizeRuntimeClass(class string) string {
	switch strings.ToLower(strings.TrimSpace(class)) {
	case "sandboxed":
		return "gvisor"
	case "microvm":
		return "firecracker"
	default:
		return strings.ToLower(strings.TrimSpace(class))
	}
}

// NodeRegistry tracks all live nodes via etcd leases.
type NodeRegistry struct {
	client *clientv3.Client
}

// NewNodeRegistry creates a registry backed by etcd.
func NewNodeRegistry(client *clientv3.Client) *NodeRegistry {
	return &NodeRegistry{client: client}
}

// Register advertises a node with a TTL lease. The node must call Heartbeat
// to keep the lease alive; if it stops, etcd auto-deletes the key.
func (r *NodeRegistry) Register(ctx context.Context, node *NodeInfo) (clientv3.LeaseID, error) {
	lease, err := r.client.Grant(ctx, leaseTTL)
	if err != nil {
		return 0, fmt.Errorf("failed to create lease: %w", err)
	}

	node.LastHeartbeat = time.Now().Unix()
	data, err := json.Marshal(node)
	if err != nil {
		return 0, fmt.Errorf("failed to marshal node: %w", err)
	}

	key := nodeKeyPrefix + node.ID
	_, err = r.client.Put(ctx, key, string(data), clientv3.WithLease(lease.ID))
	if err != nil {
		return 0, fmt.Errorf("failed to register node: %w", err)
	}

	return lease.ID, nil
}

// Heartbeat keeps the lease alive. Should be called every leaseTTL/3 seconds.
func (r *NodeRegistry) Heartbeat(ctx context.Context, leaseID clientv3.LeaseID) error {
	_, err := r.client.KeepAliveOnce(ctx, leaseID)
	return err
}

// ListNodes retrieves all currently registered nodes.
func (r *NodeRegistry) ListNodes(ctx context.Context) ([]*NodeInfo, error) {
	resp, err := r.client.Get(ctx, nodeKeyPrefix, clientv3.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("failed to list nodes: %w", err)
	}

	nodes := make([]*NodeInfo, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		var node NodeInfo
		if err := json.Unmarshal(kv.Value, &node); err != nil {
			continue // skip malformed entries
		}
		nodes = append(nodes, &node)
	}
	return nodes, nil
}

// GetNode retrieves a specific node by ID.
func (r *NodeRegistry) GetNode(ctx context.Context, nodeID string) (*NodeInfo, error) {
	resp, err := r.client.Get(ctx, nodeKeyPrefix+nodeID)
	if err != nil {
		return nil, err
	}
	if len(resp.Kvs) == 0 {
		return nil, fmt.Errorf("node %s not found", nodeID)
	}
	var node NodeInfo
	if err := json.Unmarshal(resp.Kvs[0].Value, &node); err != nil {
		return nil, err
	}
	return &node, nil
}

// ParseCPU converts a Kubernetes-style CPU string (e.g. "500m", "2") to millicores.
func ParseCPU(cpu string) int64 {
	if strings.HasSuffix(cpu, "m") {
		var millis int64
		fmt.Sscanf(cpu, "%dm", &millis)
		return millis
	}
	var cores int64
	fmt.Sscanf(cpu, "%d", &cores)
	return cores * 1000
}

// ParseMemory converts a K8s-style memory string (e.g. "512Mi", "1Gi") to MiB.
func ParseMemory(mem string) int64 {
	if strings.HasSuffix(mem, "Gi") {
		var gib int64
		fmt.Sscanf(mem, "%dGi", &gib)
		return gib * 1024
	}
	var mib int64
	fmt.Sscanf(mem, "%dMi", &mib)
	return mib
}
