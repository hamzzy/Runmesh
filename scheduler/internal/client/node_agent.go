// Package client re-exports the shared node agent client for use within the scheduler.
package client

import "github.com/runtime-fabric/fabric/pkg/nodeagentclient"

// Re-export types and constructor so existing scheduler code needs no changes.
type SandboxSpec = nodeagentclient.SandboxSpec
type NodeAgentClient = nodeagentclient.NodeAgentClient

func NewNodeAgentClient(address string) *NodeAgentClient {
	return nodeagentclient.NewNodeAgentClient(address)
}
