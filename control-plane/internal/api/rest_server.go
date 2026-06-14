package api

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/runtime-fabric/fabric/control-plane/internal/workflow"
	"github.com/runtime-fabric/fabric/pkg/noderegistry"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const warmPoolPrefix = "/fabric/warm/"

// RESTServer provides an HTTP/JSON API for the dashboard.
type RESTServer struct {
	handler     *Handler
	broadcaster *Broadcaster
	workflows   *workflow.Manager
}

func NewRESTServer(h *Handler) *RESTServer {
	return &RESTServer{
		handler:     h,
		broadcaster: NewBroadcaster(),
	}
}

// SetWorkflowManager enables the /api/v1/workflows endpoints. Optional — when
// unset, those routes return 503.
func (s *RESTServer) SetWorkflowManager(m *workflow.Manager) {
	s.workflows = m
}

func (s *RESTServer) Serve(addr string) error {
	mux := http.NewServeMux()

	// API Routes
	mux.HandleFunc("/api/v1/clusters/state", s.handleClusterState)
	mux.HandleFunc("/api/v1/sandboxes/create", s.handleCreateSandbox)
	mux.HandleFunc("/api/v1/workflows", s.handleWorkflows)
	mux.HandleFunc("/api/v1/workflows/", s.handleWorkflowByID)
	mux.HandleFunc("/api/v1/ws", s.handleWS)

	// Serve dashboard — look in /dashboard (K8s ConfigMap mount) or beside binary.
	dashboardDirs := []string{"/dashboard", "./dashboard"}
	for _, dir := range dashboardDirs {
		if _, err := http.Dir(dir).Open("index.html"); err == nil {
			mux.Handle("/", http.FileServer(http.Dir(dir)))
			log.Printf("Dashboard serving from %s", dir)
			break
		}
	}

	// Start broadcaster background loop
	go s.broadcaster.Run()

	// Middleware: CORS + Logging
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// CORS
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")

		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}

		start := time.Now()
		mux.ServeHTTP(w, r)
		log.Printf("REST: %s %s took %s", r.Method, r.URL.Path, time.Since(start))
	})

	log.Printf("REST API server starting on %s", addr)
	return http.ListenAndServe(addr, handler)
}

type clusterState struct {
	GeneratedAt    string         `json:"generated_at"`
	Summary        summaryView    `json:"summary"`
	Nodes          []nodeView     `json:"nodes"`
	Sandboxes      []sandboxView  `json:"sandboxes"`
	WarmPool       []warmPoolView `json:"warm_pool"`
	RuntimeClasses []string       `json:"runtime_classes"`
	Warnings       []string       `json:"warnings,omitempty"`
}

type summaryView struct {
	OnlineNodes      int   `json:"online_nodes"`
	StaleNodes       int   `json:"stale_nodes"`
	TotalSandboxes   int   `json:"total_sandboxes"`
	RunningSandboxes int   `json:"running_sandboxes"`
	PendingSandboxes int   `json:"pending_sandboxes"`
	WarmSandboxes    int   `json:"warm_sandboxes"`
	TotalCPUMillis   int64 `json:"total_cpu_millis"`
	UsedCPUMillis    int64 `json:"used_cpu_millis"`
	TotalMemoryMiB   int64 `json:"total_memory_mib"`
	UsedMemoryMiB    int64 `json:"used_memory_mib"`
}

type nodeView struct {
	ID                   string         `json:"id"`
	Address              string         `json:"address"`
	Status               string         `json:"status"`
	TotalCPUMillis       int64          `json:"total_cpu_millis"`
	UsedCPUMillis        int64          `json:"used_cpu_millis"`
	AvailableCPUMillis   int64          `json:"available_cpu_millis"`
	TotalMemoryMiB       int64          `json:"total_memory_mib"`
	UsedMemoryMiB        int64          `json:"used_memory_mib"`
	AvailableMemoryMiB   int64          `json:"available_memory_mib"`
	CPUUtilizationPct    float64        `json:"cpu_utilization_pct"`
	MemoryUtilizationPct float64        `json:"memory_utilization_pct"`
	RuntimeClasses       []string       `json:"runtime_classes"`
	WarmPoolCounts       map[string]int `json:"warm_pool_counts"`
	LastHeartbeat        int64          `json:"last_heartbeat"`
	LastHeartbeatAgeSec  int64          `json:"last_heartbeat_age_sec"`
}

type sandboxView struct {
	ID           string `json:"id"`
	Status       string `json:"status"`
	Tenant       string `json:"tenant"`
	Node         string `json:"node"`
	Image        string `json:"image,omitempty"`
	RuntimeClass string `json:"runtime_class,omitempty"`
	CPU          string `json:"cpu,omitempty"`
	Memory       string `json:"memory,omitempty"`
	CreatedAt    int64  `json:"created_at,omitempty"`
	ExpiresAt    int64  `json:"expires_at,omitempty"`
	IsWarm       bool   `json:"is_warm"`
}

type warmPoolView struct {
	Image string `json:"image"`
	Count int    `json:"count"`
}

func (s *RESTServer) handleClusterState(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	state, err := s.buildClusterState(ctx)
	if err != nil {
		log.Printf("Error building cluster state: %v", err)
		http.Error(w, "failed to build cluster state", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(state)
}

type createSandboxRequest struct {
	Image        string `json:"image"`
	TenantID     string `json:"tenant_id"`
	RuntimeClass string `json:"runtime_class"`
	CPU          string `json:"cpu"`
	Memory       string `json:"memory"`
	TTL          int32  `json:"ttl"`
}

func (s *RESTServer) handleCreateSandbox(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req createSandboxRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	// Generate a unique ID
	id := "sb-" + time.Now().Format("05.000") // simple timestamp-based ID for demo

	log.Printf("REST: Creating sandbox %s (image=%s, tenant=%s)", id, req.Image, req.TenantID)

	if req.Image == "" {
		req.Image = "docker.io/library/python:3.11"
	}
	if req.TenantID == "" {
		req.TenantID = "ui"
	}
	if req.RuntimeClass == "" {
		req.RuntimeClass = "standard"
	}
	if req.CPU == "" {
		req.CPU = "200m"
	}
	if req.Memory == "" {
		req.Memory = "256Mi"
	}

	err := s.handler.CreateSandbox(
		r.Context(),
		id,
		req.TenantID,
		req.Image,
		req.RuntimeClass,
		req.CPU,
		req.Memory,
		req.TTL,
		"",
	)
	if err != nil {
		log.Printf("Error creating sandbox: %v", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{
		"id":     id,
		"status": "PENDING",
	})
}

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true // Allow all for local dashboard
	},
}

func (s *RESTServer) handleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("WS: Upgrade error: %v", err)
		return
	}
	s.broadcaster.StartClient(conn)
}

// BroadcastState pushes a fresh state refresh to all connected clients.
func (s *RESTServer) BroadcastState() {
	ctx := context.Background()

	state, err := s.buildClusterState(ctx)
	if err != nil {
		return
	}

	data, err := json.Marshal(map[string]interface{}{
		"type": "state_update",
		"data": state,
	})
	if err == nil {
		s.broadcaster.Broadcast(data)
	}
}

func (s *RESTServer) buildClusterState(ctx context.Context) (clusterState, error) {
	nodes, err := s.listNodeViews(ctx)
	if err != nil {
		return clusterState{}, err
	}
	sandboxes, err := s.listSandboxViews(ctx)
	if err != nil {
		return clusterState{}, err
	}
	warmPool, err := s.listWarmPool(ctx)
	if err != nil {
		return clusterState{}, err
	}

	runtimeSet := make(map[string]struct{})
	summary := summaryView{}
	for _, node := range nodes {
		summary.TotalCPUMillis += node.TotalCPUMillis
		summary.UsedCPUMillis += node.UsedCPUMillis
		summary.TotalMemoryMiB += node.TotalMemoryMiB
		summary.UsedMemoryMiB += node.UsedMemoryMiB
		switch node.Status {
		case "online":
			summary.OnlineNodes++
		default:
			summary.StaleNodes++
		}
		for _, rc := range node.RuntimeClasses {
			runtimeSet[rc] = struct{}{}
		}
	}
	for _, sandbox := range sandboxes {
		summary.TotalSandboxes++
		switch strings.ToUpper(sandbox.Status) {
		case "RUNNING":
			summary.RunningSandboxes++
		case "PENDING", "STARTING":
			summary.PendingSandboxes++
		case "WARM":
			summary.WarmSandboxes++
		}
		if sandbox.RuntimeClass != "" {
			runtimeSet[sandbox.RuntimeClass] = struct{}{}
		}
	}

	runtimeClasses := make([]string, 0, len(runtimeSet))
	for rc := range runtimeSet {
		runtimeClasses = append(runtimeClasses, rc)
	}
	sort.Strings(runtimeClasses)

	var warnings []string
	if len(nodes) == 0 {
		warnings = append(warnings, "No registered nodes are available. Check the node-agent DaemonSet and its containerd socket mount.")
	}
	if summary.PendingSandboxes > 0 && summary.OnlineNodes == 0 {
		warnings = append(warnings, "Sandboxes are queued but no live nodes are registered, so scheduling cannot proceed.")
	}

	return clusterState{
		GeneratedAt:    time.Now().UTC().Format(time.RFC3339),
		Summary:        summary,
		Nodes:          nodes,
		Sandboxes:      sandboxes,
		WarmPool:       warmPool,
		RuntimeClasses: runtimeClasses,
		Warnings:       warnings,
	}, nil
}

func (s *RESTServer) listNodeViews(ctx context.Context) ([]nodeView, error) {
	reg := noderegistry.NewNodeRegistry(s.handler.etcdClient)
	nodes, err := reg.ListNodes(ctx)
	if err != nil {
		return nil, err
	}

	now := time.Now().Unix()
	views := make([]nodeView, 0, len(nodes))
	for _, node := range nodes {
		heartbeatAge := now - node.LastHeartbeat
		status := "online"
		if heartbeatAge > 45 {
			status = "stale"
		}
		views = append(views, nodeView{
			ID:                   node.ID,
			Address:              node.Address,
			Status:               status,
			TotalCPUMillis:       node.TotalCPUMillis,
			UsedCPUMillis:        node.UsedCPUMillis,
			AvailableCPUMillis:   node.AvailableCPU(),
			TotalMemoryMiB:       node.TotalMemoryMiB,
			UsedMemoryMiB:        node.UsedMemoryMiB,
			AvailableMemoryMiB:   node.AvailableMemory(),
			CPUUtilizationPct:    percentage(node.UsedCPUMillis, node.TotalCPUMillis),
			MemoryUtilizationPct: percentage(node.UsedMemoryMiB, node.TotalMemoryMiB),
			RuntimeClasses:       node.RuntimeClasses,
			WarmPoolCounts:       node.WarmPoolCounts,
			LastHeartbeat:        node.LastHeartbeat,
			LastHeartbeatAgeSec:  heartbeatAge,
		})
	}

	sort.Slice(views, func(i, j int) bool {
		if views[i].Status != views[j].Status {
			return views[i].Status < views[j].Status
		}
		return views[i].ID < views[j].ID
	})
	return views, nil
}

func (s *RESTServer) listSandboxViews(ctx context.Context) ([]sandboxView, error) {
	if s.handler.etcdClient == nil {
		return nil, nil
	}

	resp, err := s.handler.etcdClient.Get(ctx, sandboxPrefix, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}

	viewsByID := make(map[string]*sandboxView)
	for _, kv := range resp.Kvs {
		key := strings.TrimPrefix(string(kv.Key), sandboxPrefix)
		parts := strings.SplitN(key, "/", 2)
		if len(parts) != 2 {
			continue
		}
		id, field := parts[0], parts[1]
		view := viewsByID[id]
		if view == nil {
			view = &sandboxView{ID: id, Node: "unassigned"}
			viewsByID[id] = view
		}

		value := string(kv.Value)
		switch field {
		case "status":
			view.Status = value
			view.IsWarm = strings.EqualFold(value, "WARM")
		case "tenant":
			view.Tenant = value
		case "node":
			view.Node = value
		case "image":
			view.Image = value
		case "runtime_class":
			view.RuntimeClass = value
		case "cpu":
			view.CPU = value
		case "memory":
			view.Memory = value
		case "created_at":
			view.CreatedAt, _ = strconv.ParseInt(value, 10, 64)
		case "expires_at":
			view.ExpiresAt, _ = strconv.ParseInt(value, 10, 64)
		}
	}

	views := make([]sandboxView, 0, len(viewsByID))
	for _, view := range viewsByID {
		if view.Status == "" {
			continue
		}
		if view.Tenant == "" {
			view.Tenant = "unknown"
		}
		views = append(views, *view)
	}

	sort.Slice(views, func(i, j int) bool {
		if views[i].CreatedAt != views[j].CreatedAt {
			return views[i].CreatedAt > views[j].CreatedAt
		}
		return views[i].ID < views[j].ID
	})
	return views, nil
}

func (s *RESTServer) listWarmPool(ctx context.Context) ([]warmPoolView, error) {
	if s.handler.etcdClient == nil {
		return nil, nil
	}

	resp, err := s.handler.etcdClient.Get(ctx, warmPoolPrefix, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}

	counts := make(map[string]int)
	for _, kv := range resp.Kvs {
		counts[string(kv.Value)]++
	}

	views := make([]warmPoolView, 0, len(counts))
	for image, count := range counts {
		views = append(views, warmPoolView{Image: image, Count: count})
	}
	sort.Slice(views, func(i, j int) bool {
		if views[i].Count != views[j].Count {
			return views[i].Count > views[j].Count
		}
		return views[i].Image < views[j].Image
	})
	return views, nil
}

func percentage(used, total int64) float64 {
	if total <= 0 {
		return 0
	}
	return (float64(used) / float64(total)) * 100
}
