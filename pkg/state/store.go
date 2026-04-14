package state

import (
	"context"
	"errors"
	"sync"
)

var ErrNotFound = errors.New("sandbox not found")

// Store is the persistence interface used by the control plane.
type Store interface {
	SaveSandbox(ctx context.Context, id string, status string) error
	GetSandbox(ctx context.Context, id string) (string, error)
	UpdateStatus(ctx context.Context, id string, status string) error
	DeleteSandbox(ctx context.Context, id string) error
	SaveSandboxTenant(ctx context.Context, id string, tenant string) error
	GetSandboxTenant(ctx context.Context, id string) (string, error)
	SaveSandboxNode(ctx context.Context, id string, nodeID string) error
	GetSandboxNode(ctx context.Context, id string) (string, error)
	ListSandboxesByNode(ctx context.Context, nodeID string) ([]string, error)
	ListAllSandboxes(ctx context.Context) ([]string, error)
	Close() error
}

// MemoryStore is an in-memory implementation for testing and local dev.
type MemoryStore struct {
	mu        sync.RWMutex
	statuses  map[string]string
	tenants   map[string]string
	nodes     map[string]string
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		statuses: make(map[string]string),
		tenants:  make(map[string]string),
		nodes:    make(map[string]string),
	}
}

func (s *MemoryStore) SaveSandbox(ctx context.Context, id string, status string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.statuses[id] = status
	return nil
}

func (s *MemoryStore) GetSandbox(ctx context.Context, id string) (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.statuses[id]
	if !ok {
		return "", ErrNotFound
	}
	return v, nil
}

func (s *MemoryStore) UpdateStatus(ctx context.Context, id string, status string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.statuses[id]; !ok {
		return ErrNotFound
	}
	s.statuses[id] = status
	return nil
}

func (s *MemoryStore) DeleteSandbox(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.statuses, id)
	delete(s.tenants, id)
	delete(s.nodes, id)
	return nil
}

func (s *MemoryStore) SaveSandboxTenant(ctx context.Context, id string, tenant string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tenants[id] = tenant
	return nil
}

func (s *MemoryStore) GetSandboxTenant(ctx context.Context, id string) (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.tenants[id]
	if !ok {
		return "", ErrNotFound
	}
	return v, nil
}

func (s *MemoryStore) SaveSandboxNode(ctx context.Context, id string, nodeID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nodes[id] = nodeID
	return nil
}

func (s *MemoryStore) GetSandboxNode(ctx context.Context, id string) (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.nodes[id]
	if !ok {
		return "", ErrNotFound
	}
	return v, nil
}

func (s *MemoryStore) ListSandboxesByNode(ctx context.Context, nodeID string) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var ids []string
	for id, n := range s.nodes {
		if n == nodeID {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

func (s *MemoryStore) ListAllSandboxes(ctx context.Context) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var ids []string
	for id := range s.statuses {
		ids = append(ids, id)
	}
	return ids, nil
}

func (s *MemoryStore) Close() error { return nil }
