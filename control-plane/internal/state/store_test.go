package state

import (
	"context"
	"errors"
	"testing"
)

func newTestStore() *MemoryStore {
	return NewMemoryStore()
}

func TestMemoryStore_SaveAndGet(t *testing.T) {
	ctx   := context.Background()
	store := newTestStore()

	if err := store.SaveSandbox(ctx, "sb-1", "PENDING"); err != nil {
		t.Fatalf("SaveSandbox: %v", err)
	}

	status, err := store.GetSandbox(ctx, "sb-1")
	if err != nil {
		t.Fatalf("GetSandbox: %v", err)
	}
	if status != "PENDING" {
		t.Fatalf("expected PENDING, got %s", status)
	}
}

func TestMemoryStore_GetNotFound(t *testing.T) {
	ctx   := context.Background()
	store := newTestStore()

	_, err := store.GetSandbox(ctx, "missing")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestMemoryStore_UpdateStatus(t *testing.T) {
	ctx   := context.Background()
	store := newTestStore()

	store.SaveSandbox(ctx, "sb-1", "PENDING")
	if err := store.UpdateStatus(ctx, "sb-1", "RUNNING"); err != nil {
		t.Fatalf("UpdateStatus: %v", err)
	}

	status, _ := store.GetSandbox(ctx, "sb-1")
	if status != "RUNNING" {
		t.Fatalf("expected RUNNING, got %s", status)
	}
}

func TestMemoryStore_UpdateStatus_NotFound(t *testing.T) {
	ctx   := context.Background()
	store := newTestStore()

	err := store.UpdateStatus(ctx, "missing", "RUNNING")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestMemoryStore_DeleteSandbox(t *testing.T) {
	ctx   := context.Background()
	store := newTestStore()

	store.SaveSandbox(ctx, "sb-1", "RUNNING")
	store.SaveSandboxTenant(ctx, "sb-1", "tenant-a")
	store.SaveSandboxNode(ctx, "sb-1", "node-1")

	store.DeleteSandbox(ctx, "sb-1")

	if _, err := store.GetSandbox(ctx, "sb-1"); !errors.Is(err, ErrNotFound) {
		t.Fatal("sandbox should be gone after delete")
	}
	// Tenant and node should also be cleaned up.
	if _, err := store.GetSandboxTenant(ctx, "sb-1"); !errors.Is(err, ErrNotFound) {
		t.Fatal("tenant should be gone after delete")
	}
	if _, err := store.GetSandboxNode(ctx, "sb-1"); !errors.Is(err, ErrNotFound) {
		t.Fatal("node should be gone after delete")
	}
}

func TestMemoryStore_TenantRoundtrip(t *testing.T) {
	ctx   := context.Background()
	store := newTestStore()

	store.SaveSandbox(ctx, "sb-1", "RUNNING")
	store.SaveSandboxTenant(ctx, "sb-1", "acme")

	tenant, err := store.GetSandboxTenant(ctx, "sb-1")
	if err != nil {
		t.Fatalf("GetSandboxTenant: %v", err)
	}
	if tenant != "acme" {
		t.Fatalf("expected acme, got %s", tenant)
	}
}

func TestMemoryStore_NodeRoundtrip(t *testing.T) {
	ctx   := context.Background()
	store := newTestStore()

	store.SaveSandbox(ctx, "sb-1", "RUNNING")
	store.SaveSandboxNode(ctx, "sb-1", "node-42")

	node, err := store.GetSandboxNode(ctx, "sb-1")
	if err != nil {
		t.Fatalf("GetSandboxNode: %v", err)
	}
	if node != "node-42" {
		t.Fatalf("expected node-42, got %s", node)
	}
}

func TestMemoryStore_ListSandboxesByNode(t *testing.T) {
	ctx   := context.Background()
	store := newTestStore()

	store.SaveSandbox(ctx, "sb-1", "RUNNING")
	store.SaveSandboxNode(ctx, "sb-1", "node-A")
	store.SaveSandbox(ctx, "sb-2", "RUNNING")
	store.SaveSandboxNode(ctx, "sb-2", "node-A")
	store.SaveSandbox(ctx, "sb-3", "RUNNING")
	store.SaveSandboxNode(ctx, "sb-3", "node-B")

	sbs, err := store.ListSandboxesByNode(ctx, "node-A")
	if err != nil {
		t.Fatalf("ListSandboxesByNode: %v", err)
	}
	if len(sbs) != 2 {
		t.Fatalf("expected 2 sandboxes on node-A, got %d", len(sbs))
	}

	sbs2, _ := store.ListSandboxesByNode(ctx, "node-B")
	if len(sbs2) != 1 {
		t.Fatalf("expected 1 sandbox on node-B, got %d", len(sbs2))
	}

	sbs3, _ := store.ListSandboxesByNode(ctx, "node-C")
	if len(sbs3) != 0 {
		t.Fatalf("expected 0 sandboxes on node-C, got %d", len(sbs3))
	}
}
