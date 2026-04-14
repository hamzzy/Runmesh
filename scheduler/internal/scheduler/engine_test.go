package scheduler

import (
	"testing"

	"github.com/runtime-fabric/fabric/scheduler/internal/registry"
)

// ── pure scoring logic tests (no etcd required) ─────────────────────────────

func makeNode(id string, totalCPU, totalMem, usedCPU, usedMem int64, runtimes ...string) *registry.NodeInfo {
	return &registry.NodeInfo{
		ID:             id,
		Address:        id + ":50051",
		TotalCPUMillis: totalCPU,
		TotalMemoryMiB: totalMem,
		UsedCPUMillis:  usedCPU,
		UsedMemoryMiB:  usedMem,
		RuntimeClasses: runtimes,
		WarmPoolCounts: map[string]int{},
	}
}

func TestScoreAndSelect_BestFit(t *testing.T) {
	// Node A is tighter (less remaining after placement) → should win.
	nodeA := makeNode("A", 2000, 4096, 1200, 3000, "standard") // 800m CPU / 1096Mi left
	nodeB := makeNode("B", 4000, 8192, 0, 0, "standard")       // 4000m CPU / 8192Mi left (loose)

	nodes := []*registry.NodeInfo{nodeA, nodeB}
	req := SandboxRequest{CPUMillis: 500, MemoryMiB: 512, RuntimeClass: "standard"}
	chosen := scoreAndSelect(nodes, req, nil)

	if chosen == nil {
		t.Fatal("scoreAndSelect returned nil")
	}
	if chosen.ID != "A" {
		t.Fatalf("best-fit should pick node A (tighter), got %s", chosen.ID)
	}
}

func TestScoreAndSelect_FiltersInsufficientCapacity(t *testing.T) {
	small := makeNode("small", 500, 256, 400, 200, "standard") // only 100m CPU left
	req := SandboxRequest{CPUMillis: 500, MemoryMiB: 128, RuntimeClass: "standard"}

	chosen := scoreAndSelect([]*registry.NodeInfo{small}, req, nil)
	if chosen != nil {
		t.Fatalf("expected nil (no capacity), got %s", chosen.ID)
	}
}

func TestScoreAndSelect_FiltersWrongRuntime(t *testing.T) {
	node := makeNode("n1", 4000, 8192, 0, 0, "standard") // doesn't support "sandboxed"
	req := SandboxRequest{CPUMillis: 500, MemoryMiB: 512, RuntimeClass: "sandboxed"}

	chosen := scoreAndSelect([]*registry.NodeInfo{node}, req, nil)
	if chosen != nil {
		t.Fatalf("expected nil (runtime mismatch), got %s", chosen.ID)
	}
}

func TestScoreAndSelect_SingleEligible(t *testing.T) {
	node := makeNode("only", 4000, 8192, 0, 0, "sandboxed")
	req := SandboxRequest{CPUMillis: 500, MemoryMiB: 512, RuntimeClass: "sandboxed"}

	chosen := scoreAndSelect([]*registry.NodeInfo{node}, req, nil)
	if chosen == nil || chosen.ID != "only" {
		t.Fatalf("expected node 'only', got %v", chosen)
	}
}

func TestScoreAndSelect_OvercommitCPU(t *testing.T) {
	// Node has 2000m total, 1800m used → 200m available.
	// With 1.5× overcommit: effective = 3000m, so 3000 - 1800 = 1200m available.
	// A request for 1000m should be schedulable.
	node := makeNode("n1", 2000, 8192, 1800, 100, "standard")
	req := SandboxRequest{CPUMillis: 1000, MemoryMiB: 100, RuntimeClass: "standard"}

	chosen := scoreAndSelect([]*registry.NodeInfo{node}, req, nil)
	if chosen == nil {
		t.Fatal("overcommit should allow this placement")
	}
}

func TestScoreAndSelect_EmptyNodeList(t *testing.T) {
	req := SandboxRequest{CPUMillis: 500, MemoryMiB: 512, RuntimeClass: "standard"}
	chosen := scoreAndSelect(nil, req, nil)
	if chosen != nil {
		t.Fatal("expected nil for empty node list")
	}
}

// ── ParseCPU / ParseMemory helpers (used by registry) ───────────────────────

func TestParseCPU(t *testing.T) {
	cases := []struct {
		in   string
		want int64
	}{
		{"500m", 500},
		{"1000m", 1000},
		{"2", 2000},
		{"4", 4000},
	}
	for _, tc := range cases {
		got := registry.ParseCPU(tc.in)
		if got != tc.want {
			t.Errorf("ParseCPU(%q) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestParseMemory(t *testing.T) {
	cases := []struct {
		in   string
		want int64
	}{
		{"512Mi", 512},
		{"1024Mi", 1024},
		{"2Gi", 2048},
		{"4Gi", 4096},
	}
	for _, tc := range cases {
		got := registry.ParseMemory(tc.in)
		if got != tc.want {
			t.Errorf("ParseMemory(%q) = %d, want %d", tc.in, got, tc.want)
		}
	}
}
