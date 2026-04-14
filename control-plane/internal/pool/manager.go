// Package pool re-exports the shared warm pool manager for the control plane.
package pool

import (
	"context"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/runtime-fabric/fabric/pkg/noderegistry"
	"github.com/runtime-fabric/fabric/pkg/pool"
	"github.com/runtime-fabric/fabric/pkg/state"
)

type WarmPoolManager = pool.WarmPoolManager

func NewWarmPoolManager(
	store state.Store,
	etcdClient *clientv3.Client,
	targets map[string]int,
) *WarmPoolManager {
	return pool.NewWarmPoolManager(store, etcdClient, targets)
}

func ClaimWarm(
	ctx context.Context,
	etcdClient *clientv3.Client,
	store state.Store,
	nodeRegistry *noderegistry.NodeRegistry,
	image string,
) (sandboxID, nodeAddr string, err error) {
	return pool.ClaimWarm(ctx, etcdClient, store, nodeRegistry, image)
}
