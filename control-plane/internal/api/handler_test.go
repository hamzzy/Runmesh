package api

import (
	"context"
	"errors"
	"testing"

	"github.com/runtime-fabric/fabric/control-plane/internal/state"
)

// newTestHandler returns a Handler backed by an in-memory store and no etcd
// client (nil).  CreateSandbox will skip the etcd publish; all other methods
// only use the store and are fully testable without etcd.
func newTestHandler() *Handler {
	return &Handler{
		store:      state.NewMemoryStore(),
		etcdClient: nil,
	}
}

func seedSandbox(t *testing.T, h *Handler, id, tenantID string) {
	t.Helper()
	ctx := context.Background()
	if err := h.store.SaveSandbox(ctx, id, "PENDING"); err != nil {
		t.Fatalf("seed SaveSandbox: %v", err)
	}
	if err := h.store.SaveSandboxTenant(ctx, id, tenantID); err != nil {
		t.Fatalf("seed SaveSandboxTenant: %v", err)
	}
}

// ── StartSandbox ────────────────────────────────────────────────────────────

func TestStartSandbox_OK(t *testing.T) {
	ctx := context.Background()
	h   := newTestHandler()
	seedSandbox(t, h, "sb-1", "tenant-a")

	if err := h.StartSandbox(ctx, "sb-1", "tenant-a"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	status, _ := h.store.GetSandbox(ctx, "sb-1")
	if status != "STARTING" {
		t.Fatalf("expected STARTING, got %s", status)
	}
}

func TestStartSandbox_WrongTenant(t *testing.T) {
	ctx := context.Background()
	h   := newTestHandler()
	seedSandbox(t, h, "sb-1", "tenant-a")

	err := h.StartSandbox(ctx, "sb-1", "tenant-b")
	if !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("expected ErrPermissionDenied, got %v", err)
	}
}

// ── StopSandbox ─────────────────────────────────────────────────────────────

func TestStopSandbox_OK(t *testing.T) {
	ctx := context.Background()
	h   := newTestHandler()
	seedSandbox(t, h, "sb-1", "acme")
	h.store.UpdateStatus(ctx, "sb-1", "RUNNING")

	if err := h.StopSandbox(ctx, "sb-1", "acme"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	status, _ := h.store.GetSandbox(ctx, "sb-1")
	if status != "STOPPING" {
		t.Fatalf("expected STOPPING, got %s", status)
	}
}

func TestStopSandbox_WrongTenant(t *testing.T) {
	ctx := context.Background()
	h   := newTestHandler()
	seedSandbox(t, h, "sb-1", "acme")

	err := h.StopSandbox(ctx, "sb-1", "evil-corp")
	if !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("expected ErrPermissionDenied, got %v", err)
	}
}

// ── DestroySandbox ──────────────────────────────────────────────────────────

func TestDestroySandbox_OK(t *testing.T) {
	ctx := context.Background()
	h   := newTestHandler()
	seedSandbox(t, h, "sb-1", "acme")

	if err := h.DestroySandbox(ctx, "sb-1", "acme"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	_, err := h.store.GetSandbox(ctx, "sb-1")
	if !errors.Is(err, state.ErrNotFound) {
		t.Fatal("sandbox should be deleted")
	}
}

func TestDestroySandbox_WrongTenant(t *testing.T) {
	ctx := context.Background()
	h   := newTestHandler()
	seedSandbox(t, h, "sb-1", "acme")

	err := h.DestroySandbox(ctx, "sb-1", "intruder")
	if !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("expected ErrPermissionDenied, got %v", err)
	}
}

// ── GetNode ─────────────────────────────────────────────────────────────────

func TestGetNode_OK(t *testing.T) {
	ctx := context.Background()
	h   := newTestHandler()
	seedSandbox(t, h, "sb-1", "acme")
	h.store.SaveSandboxNode(ctx, "sb-1", "10.0.0.5:50051")

	addr, err := h.GetNode(ctx, "sb-1", "acme")
	if err != nil {
		t.Fatalf("GetNode: %v", err)
	}
	if addr != "10.0.0.5:50051" {
		t.Fatalf("expected 10.0.0.5:50051, got %s", addr)
	}
}

func TestGetNode_WrongTenant(t *testing.T) {
	ctx := context.Background()
	h   := newTestHandler()
	seedSandbox(t, h, "sb-1", "acme")
	h.store.SaveSandboxNode(ctx, "sb-1", "10.0.0.5:50051")

	_, err := h.GetNode(ctx, "sb-1", "hacker")
	if !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("expected ErrPermissionDenied, got %v", err)
	}
}

func TestGetNode_NoAssignment(t *testing.T) {
	ctx := context.Background()
	h   := newTestHandler()
	seedSandbox(t, h, "sb-1", "acme")

	_, err := h.GetNode(ctx, "sb-1", "acme")
	if err == nil {
		t.Fatal("expected error when no node assigned")
	}
}
