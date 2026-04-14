// Package state re-exports the shared sandbox state store for the control plane.
package state

import (
	shared "github.com/runtime-fabric/fabric/pkg/state"
)

var ErrNotFound = shared.ErrNotFound

// Re-export types so existing control-plane code needs no changes.
type Store = shared.Store
type MemoryStore = shared.MemoryStore
type EtcdStore = shared.EtcdStore

func NewMemoryStore() *MemoryStore {
	return shared.NewMemoryStore()
}

func NewEtcdStore(endpoints []string) (*EtcdStore, error) {
	return shared.NewEtcdStore(endpoints)
}
