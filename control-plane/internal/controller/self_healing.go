package controller

import (
	"context"
	"log"

	"github.com/runtime-fabric/fabric/control-plane/internal/api"
	"github.com/runtime-fabric/fabric/control-plane/internal/state"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// HealthWatcher monitors node-key deletions in etcd and evacuates any sandboxes
// that were running on the failed node.
type HealthWatcher struct {
	cli     *clientv3.Client
	store   state.Store
	handler *api.Handler
}

func NewHealthWatcher(cli *clientv3.Client, store state.Store, handler *api.Handler) *HealthWatcher {
	return &HealthWatcher{cli: cli, store: store, handler: handler}
}

// WatchNodes blocks until ctx is cancelled, listening for node evictions.
func (h *HealthWatcher) WatchNodes(ctx context.Context) {
	log.Println("HealthWatcher: monitoring node heartbeat registry")

	watchChan := h.cli.Watch(ctx, "/fabric/nodes/", clientv3.WithPrefix())

	for watchResp := range watchChan {
		for _, ev := range watchResp.Events {
			if ev.Type == clientv3.EventTypeDelete {
				nodeID := string(ev.Kv.Key)
				log.Printf("HealthWatcher: node failure detected — evacuating %s", nodeID)
				go h.evacuateNode(ctx, nodeID)
			}
		}
	}
}

func (h *HealthWatcher) evacuateNode(ctx context.Context, nodeID string) {
	sandboxes, err := h.store.ListSandboxesByNode(ctx, nodeID)
	if err != nil {
		log.Printf("HealthWatcher: failed to list sandboxes for node %s: %v", nodeID, err)
		return
	}

	log.Printf("HealthWatcher: evacuating %d sandbox(es) from node %s", len(sandboxes), nodeID)

	for _, sbID := range sandboxes {
		tenantID, _ := h.store.GetSandboxTenant(ctx, sbID)

		// Ask the handler to find the best available node (excluding the failed one).
		targetNodeID, err := h.handler.FindAvailableNode(ctx, nodeID)
		if err != nil {
			log.Printf("HealthWatcher: no evacuation target for sandbox %s: %v", sbID, err)
			continue
		}

		if err := h.handler.MigrateSandbox(ctx, sbID, tenantID, targetNodeID); err != nil {
			log.Printf("HealthWatcher: evacuation failed for sandbox %s → %s: %v", sbID, targetNodeID, err)
		} else {
			log.Printf("HealthWatcher: sandbox %s evacuated to %s", sbID, targetNodeID)
		}
	}
}
