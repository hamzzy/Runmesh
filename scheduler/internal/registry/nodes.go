// Package registry re-exports the shared node registry for use within the scheduler.
package registry

import (
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/runtime-fabric/fabric/pkg/noderegistry"
)

// Re-export types so existing scheduler code needs no import path changes.
type NodeInfo = noderegistry.NodeInfo
type NodeRegistry = noderegistry.NodeRegistry

func NewNodeRegistry(client *clientv3.Client) *NodeRegistry {
	return noderegistry.NewNodeRegistry(client)
}

// Re-export parse helpers.
var ParseCPU = noderegistry.ParseCPU
var ParseMemory = noderegistry.ParseMemory
