package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// ErrNotFound is returned by a Store when no workflow exists for an ID.
var ErrNotFound = errors.New("workflow not found")

// workflowPrefix is the etcd keyspace for persisted workflows.
const workflowPrefix = "/fabric/workflows/"

// Store persists workflow state so the engine survives a control-plane restart.
// Every step transition is written through, which is what makes execution
// durable: on restart, Load returns the last committed snapshot and the engine
// resumes from it.
type Store interface {
	Save(ctx context.Context, wf *Workflow) error
	Load(ctx context.Context, id string) (*Workflow, error)
	List(ctx context.Context) ([]string, error)
	Delete(ctx context.Context, id string) error
}

// clone deep-copies a workflow via JSON so callers can't mutate stored state
// after the fact — mirroring the serialise/deserialise boundary of a real
// backend and keeping durability semantics honest in tests.
func clone(wf *Workflow) (*Workflow, error) {
	data, err := json.Marshal(wf)
	if err != nil {
		return nil, err
	}
	var out Workflow
	if err := json.Unmarshal(data, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// MemoryStore is an in-memory Store for tests and local dev.
type MemoryStore struct {
	mu        sync.RWMutex
	workflows map[string][]byte
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{workflows: make(map[string][]byte)}
}

func (s *MemoryStore) Save(ctx context.Context, wf *Workflow) error {
	data, err := json.Marshal(wf)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.workflows[wf.ID] = data
	return nil
}

func (s *MemoryStore) Load(ctx context.Context, id string) (*Workflow, error) {
	s.mu.RLock()
	data, ok := s.workflows[id]
	s.mu.RUnlock()
	if !ok {
		return nil, ErrNotFound
	}
	var wf Workflow
	if err := json.Unmarshal(data, &wf); err != nil {
		return nil, err
	}
	return &wf, nil
}

func (s *MemoryStore) List(ctx context.Context) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := make([]string, 0, len(s.workflows))
	for id := range s.workflows {
		ids = append(ids, id)
	}
	return ids, nil
}

func (s *MemoryStore) Delete(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.workflows, id)
	return nil
}

// EtcdStore persists workflows under /fabric/workflows/{id} as JSON.
type EtcdStore struct {
	client *clientv3.Client
}

func NewEtcdStore(client *clientv3.Client) *EtcdStore {
	return &EtcdStore{client: client}
}

func (s *EtcdStore) Save(ctx context.Context, wf *Workflow) error {
	data, err := json.Marshal(wf)
	if err != nil {
		return err
	}
	_, err = s.client.Put(ctx, workflowPrefix+wf.ID, string(data))
	return err
}

func (s *EtcdStore) Load(ctx context.Context, id string) (*Workflow, error) {
	resp, err := s.client.Get(ctx, workflowPrefix+id)
	if err != nil {
		return nil, err
	}
	if len(resp.Kvs) == 0 {
		return nil, ErrNotFound
	}
	var wf Workflow
	if err := json.Unmarshal(resp.Kvs[0].Value, &wf); err != nil {
		return nil, err
	}
	return &wf, nil
}

func (s *EtcdStore) List(ctx context.Context) ([]string, error) {
	resp, err := s.client.Get(ctx, workflowPrefix, clientv3.WithPrefix(), clientv3.WithKeysOnly())
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		ids = append(ids, strings.TrimPrefix(string(kv.Key), workflowPrefix))
	}
	return ids, nil
}

func (s *EtcdStore) Delete(ctx context.Context, id string) error {
	_, err := s.client.Delete(ctx, workflowPrefix+id)
	return err
}
