package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/runtime-fabric/fabric/pkg/metrics"
	"github.com/runtime-fabric/fabric/pkg/pool"
	"github.com/runtime-fabric/fabric/pkg/state"
	"github.com/runtime-fabric/fabric/scheduler/internal/client"
	"github.com/runtime-fabric/fabric/scheduler/internal/registry"
)

const (
	cpuOvercommitRatio = 1.5
	memOvercommitRatio = 1.0
	pendingPrefix      = "/fabric/pending/"
	reservationTTL     = 15 * time.Second
)

// SandboxRequest is an inbound scheduling request.
type SandboxRequest struct {
	SandboxID    string `json:"sandbox_id"`
	Image        string `json:"image"`
	RuntimeClass string `json:"runtime_class"`
	CPUMillis    int64  `json:"cpu_millis"`
	MemoryMiB    int64  `json:"memory_mib"`
	TTL          int32  `json:"ttl,omitempty"`
	TenantID     string `json:"tenant_id"`
	Snapshot     string `json:"snapshot,omitempty"`
	CheckpointID string `json:"checkpoint_id,omitempty"`
}

// PlacementDecision is the output of the scheduling algorithm.
type PlacementDecision struct {
	NodeID        string
	NodeAddress   string
	UsedWarmPool  bool
	WarmSandboxID string
}

type scoredNode struct {
	node  *registry.NodeInfo
	score float64
}

type reservation struct {
	cpu       int64
	mem       int64
	expiresAt time.Time
}

// Engine is the production scheduler.
type Engine struct {
	queue        chan SandboxRequest
	nodeRegistry *registry.NodeRegistry
	store        state.Store
	etcdClient   *clientv3.Client
	clients      map[string]*client.NodeAgentClient
	mu           sync.Mutex
	reserved     map[string]reservation
}

// NewEngine creates a scheduler engine.
func NewEngine(reg *registry.NodeRegistry, store state.Store, etcdClient *clientv3.Client) *Engine {
	return &Engine{
		queue:        make(chan SandboxRequest, 256),
		nodeRegistry: reg,
		store:        store,
		etcdClient:   etcdClient,
		clients:      make(map[string]*client.NodeAgentClient),
		reserved:     make(map[string]reservation),
	}
}

// Enqueue adds a request to the in-process scheduling queue.
func (e *Engine) Enqueue(req SandboxRequest) {
	e.queue <- req
}

// Run processes scheduling requests from both the in-process queue and the
// etcd /fabric/pending/ prefix until the context is cancelled.
func (e *Engine) Run(ctx context.Context) {
	// Watch etcd for requests published by the control plane.
	go e.watchPending(ctx)

	for {
		select {
		case <-ctx.Done():
			fmt.Println("Scheduler engine stopping")
			return
		case req := <-e.queue:
			e.dispatch(ctx, req)
		}
	}
}

// watchPending watches /fabric/pending/ in etcd and enqueues new requests.
func (e *Engine) watchPending(ctx context.Context) {
	// Drain any requests that arrived before this leader became active.
	resp, err := e.etcdClient.Get(ctx, pendingPrefix, clientv3.WithPrefix())
	if err == nil {
		for _, kv := range resp.Kvs {
			if req, err := parsePending(kv.Value); err == nil {
				e.queue <- req
			}
		}
	}

	wch := e.etcdClient.Watch(ctx, pendingPrefix, clientv3.WithPrefix())
	for {
		select {
		case <-ctx.Done():
			return
		case wresp, ok := <-wch:
			if !ok {
				return
			}
			for _, ev := range wresp.Events {
				if ev.Type == clientv3.EventTypePut {
					if req, err := parsePending(ev.Kv.Value); err == nil {
						e.queue <- req
					}
				}
			}
		}
	}
}

func parsePending(data []byte) (SandboxRequest, error) {
	var raw struct {
		SandboxID    string `json:"sandbox_id"`
		Image        string `json:"image"`
		RuntimeClass string `json:"runtime_class"`
		CPU          string `json:"cpu"`
		Memory       string `json:"memory"`
		TTL          int32  `json:"ttl,omitempty"`
		TenantID     string `json:"tenant_id"`
		Snapshot     string `json:"snapshot,omitempty"`
		CheckpointID string `json:"checkpoint_id,omitempty"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return SandboxRequest{}, err
	}

	r := SandboxRequest{
		SandboxID:    raw.SandboxID,
		Image:        raw.Image,
		RuntimeClass: raw.RuntimeClass,
		CPUMillis:    registry.ParseCPU(raw.CPU),
		MemoryMiB:    registry.ParseMemory(raw.Memory),
		TTL:          raw.TTL,
		TenantID:     raw.TenantID,
		Snapshot:     raw.Snapshot,
		CheckpointID: raw.CheckpointID,
	}
	if r.CPUMillis == 0 {
		r.CPUMillis = 500
	}
	if r.MemoryMiB == 0 {
		r.MemoryMiB = 512
	}
	if r.RuntimeClass == "" {
		r.RuntimeClass = "standard"
	}
	return r, nil
}

func (e *Engine) dispatch(ctx context.Context, req SandboxRequest) {
	timer := metrics.NewTimer(metrics.SchedulingLatency)
	defer timer.ObserveDuration()

	decision, err := e.schedule(ctx, req)
	if err != nil {
		fmt.Printf("Failed to schedule sandbox %s: %v\n", req.SandboxID, err)
		return
	}
	fmt.Printf("Sandbox %s → node %s (warm=%v)\n",
		req.SandboxID, decision.NodeID, decision.UsedWarmPool)

	// Clean up the pending key now that we've claimed it.
	_, _ = e.etcdClient.Delete(ctx, pendingPrefix+req.SandboxID)

	// Update state to reflect assigned node.
	_ = e.store.SaveSandboxNode(ctx, req.SandboxID, decision.NodeID)
	_ = e.store.UpdateStatus(ctx, req.SandboxID, "STARTING")

	cli := e.getClient(decision.NodeID, decision.NodeAddress)

	if decision.UsedWarmPool {
		// Warm path: resume the frozen sandbox and reassign it.
		startTimer := metrics.NewTimer(metrics.SandboxStartupDuration)
		go func(c *client.NodeAgentClient, r SandboxRequest, warmID string) {
			if err := c.DispatchResume(context.Background(), warmID, r.TenantID); err != nil {
				fmt.Printf("Warm resume error for %s: %v\n", warmID, err)
				return
			}
			_ = e.store.UpdateStatus(context.Background(), r.SandboxID, "RUNNING")
			startTimer.ObserveDuration()
		}(cli, req, decision.WarmSandboxID)
		return
	}

	// Cold path: create + start.
	e.UpdateNodeUsage(ctx, decision.NodeID, req.CPUMillis, req.MemoryMiB)
	startTimer := metrics.NewTimer(metrics.SandboxStartupDuration)
	go func(c *client.NodeAgentClient, r SandboxRequest) {
		spec := client.SandboxSpec{
			Image:        r.Image,
			RuntimeClass: r.RuntimeClass,
			CPU:          fmt.Sprintf("%dm", r.CPUMillis),
			Memory:       fmt.Sprintf("%dMi", r.MemoryMiB),
			TTL:          r.TTL,
			TenantID:     r.TenantID,
			Snapshot:     r.Snapshot,
			CheckpointID: r.CheckpointID,
		}
		if err := c.DispatchCreate(context.Background(), r.SandboxID, spec); err != nil {
			fmt.Printf("Dispatch Create error: %v\n", err)
			e.UpdateNodeUsage(context.Background(), decision.NodeID, -r.CPUMillis, -r.MemoryMiB)
			_ = e.store.UpdateStatus(context.Background(), r.SandboxID, "ERROR")
			return
		}
		if err := c.DispatchStart(context.Background(), r.SandboxID, r.TenantID); err != nil {
			fmt.Printf("Dispatch Start error: %v\n", err)
			e.UpdateNodeUsage(context.Background(), decision.NodeID, -r.CPUMillis, -r.MemoryMiB)
			_ = e.store.UpdateStatus(context.Background(), r.SandboxID, "ERROR")
			return
		}
		_ = e.store.UpdateStatus(context.Background(), r.SandboxID, "RUNNING")
		startTimer.ObserveDuration()
	}(cli, req)
}

// schedule runs the 3-phase placement algorithm.
func (e *Engine) schedule(ctx context.Context, req SandboxRequest) (*PlacementDecision, error) {
	nodes, err := e.nodeRegistry.ListNodes(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list nodes: %w", err)
	}
	if len(nodes) == 0 {
		return nil, fmt.Errorf("no nodes registered")
	}
	reserved := e.snapshotReservations()

	// Phase 1: warm pool scan — atomic etcd claim.
	warmID, warmAddr, err := pool.ClaimWarm(ctx, e.etcdClient, e.store, e.nodeRegistry, req.Image)
	if err == nil {
		// Find the node ID from the address for routing.
		nodeID := warmAddr // stored as address for simplicity; registry maps ID↔address
		for _, n := range nodes {
			if n.Address == warmAddr {
				nodeID = n.ID
				break
			}
		}
		return &PlacementDecision{
			NodeID:        nodeID,
			NodeAddress:   warmAddr,
			UsedWarmPool:  true,
			WarmSandboxID: warmID,
		}, nil
	}

	// Phases 2+3 delegated to pure scoring function (also used in tests).
	best := scoreAndSelect(nodes, req, reserved)
	if best == nil {
		return nil, fmt.Errorf("no node has capacity for %dm CPU / %dMi mem (runtime=%s)",
			req.CPUMillis, req.MemoryMiB, req.RuntimeClass)
	}

	return &PlacementDecision{
		NodeID:      best.ID,
		NodeAddress: best.Address,
	}, nil
}

// scoreAndSelect runs phases 2+3 of the placement algorithm on a slice of nodes.
// Returns the best-fit node, or nil if no node is eligible.
// Extracted as a pure function so it can be unit-tested without etcd.
func scoreAndSelect(nodes []*registry.NodeInfo, req SandboxRequest, reserved map[string]reservation) *registry.NodeInfo {
	var eligible []*registry.NodeInfo
	for _, n := range nodes {
		if !n.SupportsRuntime(req.RuntimeClass) {
			continue
		}
		res := reserved[n.ID]
		effCPU := int64(float64(n.TotalCPUMillis) * cpuOvercommitRatio)
		effMem := int64(float64(n.TotalMemoryMiB) * memOvercommitRatio)
		if (effCPU-n.UsedCPUMillis-res.cpu) >= req.CPUMillis &&
			(effMem-n.UsedMemoryMiB-res.mem) >= req.MemoryMiB {
			eligible = append(eligible, n)
		}
	}
	if len(eligible) == 0 {
		return nil
	}

	scored := make([]scoredNode, len(eligible))
	for i, n := range eligible {
		res := reserved[n.ID]
		cpuRem := float64(n.TotalCPUMillis-n.UsedCPUMillis-res.cpu-req.CPUMillis) / float64(n.TotalCPUMillis)
		memRem := float64(n.TotalMemoryMiB-n.UsedMemoryMiB-res.mem-req.MemoryMiB) / float64(n.TotalMemoryMiB)
		scored[i] = scoredNode{node: n, score: cpuRem + memRem}
	}
	sort.Slice(scored, func(i, j int) bool { return scored[i].score < scored[j].score })

	best := scored[0]
	if math.IsNaN(best.score) || math.IsInf(best.score, 0) {
		best = scored[len(scored)-1]
	}
	return best.node
}

func (e *Engine) getClient(nodeID, nodeAddress string) *client.NodeAgentClient {
	if cli, ok := e.clients[nodeID]; ok {
		return cli
	}
	cli := client.NewNodeAgentClient(nodeAddress)
	e.clients[nodeID] = cli
	return cli
}

// UpdateNodeUsage adjusts the in-memory node resource counters after a placement.
// Called after dispatch to keep scheduling decisions consistent within one epoch.
func (e *Engine) UpdateNodeUsage(ctx context.Context, nodeID string, cpuDelta, memDelta int64) {
	_ = ctx

	e.mu.Lock()
	defer e.mu.Unlock()

	e.purgeExpiredReservationsLocked()

	current := e.reserved[nodeID]
	current.cpu += cpuDelta
	current.mem += memDelta
	if current.cpu <= 0 && current.mem <= 0 {
		delete(e.reserved, nodeID)
		return
	}
	if current.cpu < 0 {
		current.cpu = 0
	}
	if current.mem < 0 {
		current.mem = 0
	}
	current.expiresAt = time.Now().Add(reservationTTL)
	e.reserved[nodeID] = current
}

func clamp(v, lo, hi int64) int64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func (e *Engine) snapshotReservations() map[string]reservation {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.purgeExpiredReservationsLocked()

	out := make(map[string]reservation, len(e.reserved))
	for nodeID, usage := range e.reserved {
		out[nodeID] = usage
	}
	return out
}

func (e *Engine) purgeExpiredReservationsLocked() {
	now := time.Now()
	for nodeID, usage := range e.reserved {
		if !usage.expiresAt.IsZero() && now.After(usage.expiresAt) {
			delete(e.reserved, nodeID)
		}
	}
}

// WarmPoolEntry is used by ClaimWarm to carry the sandbox/node info.
type WarmPoolEntry struct {
	SandboxID string
	NodeID    string
	NodeAddr  string
}

// ─── helpers ────────────────────────────────────────────────────────────────

// unused import guard
var _ = strings.TrimPrefix
var _ = time.Second
