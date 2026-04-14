package state

import (
	"context"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// EtcdStore implements the Store interface using etcd as the backend.
type EtcdStore struct {
	client *clientv3.Client
}

// NewEtcdStore establishes a connection to etcd and returns an EtcdStore.
func NewEtcdStore(endpoints []string) (*EtcdStore, error) {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return nil, err
	}

	return &EtcdStore{
		client: cli,
	}, nil
}

// Close closes the etcd client.
func (s *EtcdStore) Close() error {
	return s.client.Close()
}

func (s *EtcdStore) getSandboxKey(id string) string {
	return "/fabric/sandboxes/" + id + "/status"
}

func (s *EtcdStore) getTenantKey(id string) string {
	return "/fabric/sandboxes/" + id + "/tenant"
}

func (s *EtcdStore) getNodeKey(id string) string {
	return "/fabric/sandboxes/" + id + "/node"
}

func (s *EtcdStore) SaveSandbox(ctx context.Context, id string, status string) error {
	_, err := s.client.Put(ctx, s.getSandboxKey(id), status)
	return err
}

func (s *EtcdStore) GetSandbox(ctx context.Context, id string) (string, error) {
	resp, err := s.client.Get(ctx, s.getSandboxKey(id))
	if err != nil {
		return "", err
	}
	if len(resp.Kvs) == 0 {
		return "", ErrNotFound
	}
	return string(resp.Kvs[0].Value), nil
}

func (s *EtcdStore) UpdateStatus(ctx context.Context, id string, status string) error {
	// Simple put for V1; in production this should ideally be a transaction ensuring the key exists.
	_, err := s.client.Put(ctx, s.getSandboxKey(id), status)
	return err
}

func (s *EtcdStore) DeleteSandbox(ctx context.Context, id string) error {
	_, err := s.client.Delete(ctx, s.getSandboxKey(id))
	_, _ = s.client.Delete(ctx, s.getTenantKey(id)) // cleanup
	_, _ = s.client.Delete(ctx, s.getNodeKey(id))
	return err
}

func (s *EtcdStore) SaveSandboxTenant(ctx context.Context, id string, tenant string) error {
	_, err := s.client.Put(ctx, s.getTenantKey(id), tenant)
	return err
}

func (s *EtcdStore) GetSandboxTenant(ctx context.Context, id string) (string, error) {
	resp, err := s.client.Get(ctx, s.getTenantKey(id))
	if err != nil {
		return "", err
	}
	if len(resp.Kvs) == 0 {
		return "", ErrNotFound
	}
	return string(resp.Kvs[0].Value), nil
}

func (s *EtcdStore) SaveSandboxNode(ctx context.Context, id string, nodeID string) error {
	_, err := s.client.Put(ctx, s.getNodeKey(id), nodeID)
	return err
}

func (s *EtcdStore) GetSandboxNode(ctx context.Context, id string) (string, error) {
	resp, err := s.client.Get(ctx, s.getNodeKey(id))
	if err != nil {
		return "", err
	}
	if len(resp.Kvs) == 0 {
		return "", ErrNotFound
	}
	return string(resp.Kvs[0].Value), nil
}

func (s *EtcdStore) ListSandboxesByNode(ctx context.Context, nodeID string) ([]string, error) {
	// In production, we'd use a secondary index.
	// For now, we'll prefix scan the assignments.
	resp, err := s.client.Get(ctx, "/fabric/sandboxes/", clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}

	var sandboxes []string
	for _, kv := range resp.Kvs {
		key := string(kv.Key)
		// Check if it's a node assignment key
		if len(key) > 6 && key[len(key)-5:] == "/node" && string(kv.Value) == nodeID {
			// Extract sandbox ID: /fabric/sandboxes/<id>/node
			id := key[18 : len(key)-5]
			sandboxes = append(sandboxes, id)
		}
	}
	return sandboxes, nil
}
func (s *EtcdStore) ListAllSandboxes(ctx context.Context) ([]string, error) {
	resp, err := s.client.Get(ctx, "/fabric/sandboxes/", clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}

	// We filter for keys that end in "/status" to identify sandbox IDs
	var ids []string
	for _, kv := range resp.Kvs {
		key := string(kv.Key)
		if len(key) > 7 && key[len(key)-7:] == "/status" {
			// Extract id: /fabric/sandboxes/<id>/status
			id := key[18 : len(key)-7]
			ids = append(ids, id)
		}
	}
	return ids, nil
}
