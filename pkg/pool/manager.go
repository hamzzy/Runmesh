package pool

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/google/uuid"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/runtime-fabric/fabric/pkg/metrics"
	"github.com/runtime-fabric/fabric/pkg/nodeagentclient"
	"github.com/runtime-fabric/fabric/pkg/noderegistry"
	"github.com/runtime-fabric/fabric/pkg/state"
)

const warmPrefix = "/fabric/warm/"

var ErrNoNodesAvailable = errors.New("no nodes available")

// WarmPoolManager reconciles pre-warmed sandbox pools against configured targets.
// It dispatches directly to node agents (Create → Start → Pause) so that the scheduler
// can claim and resume warm sandboxes instantly without a cold-boot.
type WarmPoolManager struct {
	store        state.Store
	etcdClient   *clientv3.Client
	nodeRegistry *noderegistry.NodeRegistry
	// image → desired count of WARM (paused) sandboxes
	targetImages map[string]int
}

func NewWarmPoolManager(
	store state.Store,
	etcdClient *clientv3.Client,
	targets map[string]int,
) *WarmPoolManager {
	if targets == nil {
		targets = map[string]int{
			"python:3.11": 5,
		}
	}
	return &WarmPoolManager{
		store:        store,
		etcdClient:   etcdClient,
		nodeRegistry: noderegistry.NewNodeRegistry(etcdClient),
		targetImages: targets,
	}
}

// Run reconciles the warm pool every 10 s until the context is cancelled.
func (m *WarmPoolManager) Run(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	// Run once immediately on startup.
	m.reconcile(ctx)

	for {
		select {
		case <-ctx.Done():
			log.Println("WarmPoolManager: stopping")
			return
		case <-ticker.C:
			m.reconcile(ctx)
		}
	}
}

func (m *WarmPoolManager) reconcile(ctx context.Context) {
	current, err := m.countWarmByImage(ctx)
	if err != nil {
		log.Printf("WarmPoolManager: failed to count warm sandboxes: %v", err)
		return
	}
	var totalWarm int
	for _, count := range current {
		totalWarm += count
	}
	metrics.WarmPoolSize.Set(float64(totalWarm))

	for image, target := range m.targetImages {
		deficit := target - current[image]
		if deficit <= 0 {
			continue
		}
		log.Printf("WarmPoolManager: image=%s current=%d target=%d — creating %d warm sandbox(es)",
			image, current[image], target, deficit)

		for i := 0; i < deficit; i++ {
			if err := m.createWarmSandbox(ctx, image); err != nil {
				if errors.Is(err, ErrNoNodesAvailable) {
					log.Printf("WarmPoolManager: no registered nodes available yet; deferring warm sandbox creation")
					return
				}
				log.Printf("WarmPoolManager: failed to create warm sandbox for %s: %v", image, err)
			}
		}
	}
}

// countWarmByImage reads the /fabric/warm/ prefix and tallies image counts.
func (m *WarmPoolManager) countWarmByImage(ctx context.Context) (map[string]int, error) {
	resp, err := m.etcdClient.Get(ctx, warmPrefix, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}
	counts := make(map[string]int)
	for _, kv := range resp.Kvs {
		counts[string(kv.Value)]++
	}
	return counts, nil
}

// createWarmSandbox picks an eligible node, creates a sandbox, starts it, then pauses it.
func (m *WarmPoolManager) createWarmSandbox(ctx context.Context, image string) error {
	nodes, err := m.nodeRegistry.ListNodes(ctx)
	if err != nil {
		return fmt.Errorf("list nodes: %w", err)
	}
	if len(nodes) == 0 {
		return ErrNoNodesAvailable
	}
	node := pickBestNode(nodes)

	id := "warm-" + uuid.New().String()[:8]
	cli := nodeagentclient.NewNodeAgentClient(node.Address)

	spec := nodeagentclient.SandboxSpec{
		Image:        image,
		RuntimeClass: "standard",
		CPU:          "500m",
		Memory:       "512Mi",
		TenantID:     "system",
	}

	if err := cli.DispatchCreate(ctx, id, spec); err != nil {
		return fmt.Errorf("warm create: %w", err)
	}
	if err := cli.DispatchStart(ctx, id, "system"); err != nil {
		return fmt.Errorf("warm start: %w", err)
	}
	// Freeze so we can hand it off instantly when a request arrives.
	if err := cli.DispatchPause(ctx, id); err != nil {
		return fmt.Errorf("warm pause: %w", err)
	}

	// Persist in store.
	if err := m.store.SaveSandbox(ctx, id, "WARM"); err != nil {
		return err
	}
	if err := m.store.SaveSandboxTenant(ctx, id, "system"); err != nil {
		return err
	}
	if err := m.store.SaveSandboxNode(ctx, id, node.ID); err != nil {
		return err
	}

	// Register in the warm-pool index so the scheduler can find it.
	_, err = m.etcdClient.Put(ctx, warmPrefix+id, image)
	return err
}

// pickBestNode returns the node with the most available CPU (simple heuristic).
func pickBestNode(nodes []*noderegistry.NodeInfo) *noderegistry.NodeInfo {
	best := nodes[0]
	for _, n := range nodes[1:] {
		if n.AvailableCPU() > best.AvailableCPU() {
			best = n
		}
	}
	return best
}

// ClaimWarm atomically claims a warm sandbox for the given image.
// Returns the sandbox ID and its assigned node address, or an error if none available.
func ClaimWarm(
	ctx context.Context,
	etcdClient *clientv3.Client,
	store state.Store,
	nodeRegistry *noderegistry.NodeRegistry,
	image string,
) (sandboxID, nodeAddr string, err error) {
	resp, err := etcdClient.Get(ctx, warmPrefix, clientv3.WithPrefix())
	if err != nil {
		return "", "", err
	}

	for _, kv := range resp.Kvs {
		if string(kv.Value) != image {
			continue
		}

		// Atomic claim: delete only if the key version hasn't changed.
		txnResp, txnErr := etcdClient.Txn(ctx).
			If(clientv3.Compare(clientv3.Version(string(kv.Key)), "=", kv.Version)).
			Then(clientv3.OpDelete(string(kv.Key))).
			Commit()
		if txnErr != nil || !txnResp.Succeeded {
			continue // race — another scheduler claimed it
		}

		sbID := strings.TrimPrefix(string(kv.Key), warmPrefix)
		nID, storeErr := store.GetSandboxNode(ctx, sbID)
		if storeErr != nil {
			continue
		}
		node, regErr := nodeRegistry.GetNode(ctx, nID)
		if regErr != nil {
			continue
		}

		return sbID, node.Address, nil
	}

	return "", "", fmt.Errorf("no warm sandbox available for image %s", image)
}
