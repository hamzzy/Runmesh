package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/runtime-fabric/fabric/control-plane/internal/workflow"
)

// ── request / response DTOs ──────────────────────────────────────────────────
//
// The wire format is deliberately friendlier than the internal types: retry
// backoff is expressed in seconds (not Go duration nanoseconds), and responses
// expose only the fields a client cares about.

type workflowStepRequest struct {
	ID                string            `json:"id"`
	Image             string            `json:"image"`
	Command           []string          `json:"command"`
	Env               map[string]string `json:"env,omitempty"`
	DependsOn         []string          `json:"depends_on,omitempty"`
	MaxAttempts       int               `json:"max_attempts,omitempty"`
	BackoffSeconds    float64           `json:"backoff_seconds,omitempty"`
	MaxBackoffSeconds float64           `json:"max_backoff_seconds,omitempty"`
}

type workflowSubmitRequest struct {
	ID       string                `json:"id,omitempty"`
	TenantID string                `json:"tenant_id"`
	Steps    []workflowStepRequest `json:"steps"`
}

type workflowStepView struct {
	ID        string   `json:"id"`
	Status    string   `json:"status"`
	Attempts  int      `json:"attempts"`
	ExitCode  int      `json:"exit_code"`
	Error     string   `json:"error,omitempty"`
	DependsOn []string `json:"depends_on,omitempty"`
}

type workflowView struct {
	ID       string             `json:"id"`
	TenantID string             `json:"tenant_id"`
	Status   string             `json:"status"`
	Steps    []workflowStepView `json:"steps"`
}

func toWorkflowView(wf *workflow.Workflow) workflowView {
	steps := make([]workflowStepView, 0, len(wf.Steps))
	for _, s := range wf.Steps {
		steps = append(steps, workflowStepView{
			ID:        s.ID,
			Status:    string(s.Status),
			Attempts:  s.Attempts,
			ExitCode:  s.ExitCode,
			Error:     s.Error,
			DependsOn: s.DependsOn,
		})
	}
	return workflowView{
		ID:       wf.ID,
		TenantID: wf.TenantID,
		Status:   string(wf.Status),
		Steps:    steps,
	}
}

func (r *workflowSubmitRequest) toWorkflow() *workflow.Workflow {
	steps := make([]*workflow.Step, 0, len(r.Steps))
	for _, s := range r.Steps {
		steps = append(steps, &workflow.Step{
			ID:        s.ID,
			Image:     s.Image,
			Command:   s.Command,
			Env:       s.Env,
			DependsOn: s.DependsOn,
			Retry: workflow.RetryPolicy{
				MaxAttempts:    s.MaxAttempts,
				InitialBackoff: time.Duration(s.BackoffSeconds * float64(time.Second)),
				MaxBackoff:     time.Duration(s.MaxBackoffSeconds * float64(time.Second)),
			},
		})
	}
	return &workflow.Workflow{
		ID:       r.ID,
		TenantID: r.TenantID,
		Steps:    steps,
	}
}

// ── handlers ─────────────────────────────────────────────────────────────────

// handleWorkflows serves POST (submit) and GET (list) on /api/v1/workflows.
func (s *RESTServer) handleWorkflows(w http.ResponseWriter, r *http.Request) {
	if s.workflows == nil {
		http.Error(w, "workflow engine not enabled", http.StatusServiceUnavailable)
		return
	}
	switch r.Method {
	case http.MethodPost:
		s.submitWorkflow(w, r)
	case http.MethodGet:
		ids, err := s.workflows.List(r.Context())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"workflows": ids})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *RESTServer) submitWorkflow(w http.ResponseWriter, r *http.Request) {
	var req workflowSubmitRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return
	}
	if req.TenantID == "" {
		http.Error(w, "tenant_id is required", http.StatusBadRequest)
		return
	}

	wf := req.toWorkflow()
	if err := s.workflows.Submit(r.Context(), wf); err != nil {
		// Validation failures are the caller's fault (400); anything else is ours.
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	// 202: accepted and durably recorded; execution runs in the background.
	writeJSON(w, http.StatusAccepted, toWorkflowView(wf))
}

// handleWorkflowByID serves GET /api/v1/workflows/{id}.
func (s *RESTServer) handleWorkflowByID(w http.ResponseWriter, r *http.Request) {
	if s.workflows == nil {
		http.Error(w, "workflow engine not enabled", http.StatusServiceUnavailable)
		return
	}
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	id := strings.TrimPrefix(r.URL.Path, "/api/v1/workflows/")
	if id == "" {
		http.Error(w, "workflow id required", http.StatusBadRequest)
		return
	}
	wf, err := s.workflows.Get(r.Context(), id)
	if err != nil {
		if errors.Is(err, workflow.ErrNotFound) {
			http.Error(w, "workflow not found", http.StatusNotFound)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, toWorkflowView(wf))
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
