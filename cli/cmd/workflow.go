package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"text/tabwriter"
	"time"
)

// runWorkflow drives the `runmesh workflow` subcommands against the control
// plane's REST API. It is intentionally REST-based (not gRPC): the same surface
// the Python SDK uses, so the two stay in lockstep.
func runWorkflow(args []string, restURL, tenant string) error {
	if len(args) < 1 {
		printWorkflowUsage()
		return fmt.Errorf("missing subcommand")
	}
	switch args[0] {
	case "submit":
		return workflowSubmit(args[1:], restURL, tenant)
	case "get":
		return workflowGet(args[1:], restURL)
	case "list":
		return workflowList(restURL)
	default:
		printWorkflowUsage()
		return fmt.Errorf("unknown workflow subcommand %q", args[0])
	}
}

func printWorkflowUsage() {
	fmt.Println("Usage: runmesh workflow <command>")
	fmt.Println("\nCommands:")
	fmt.Println("  submit <spec.json> [--wait]   Submit a workflow DAG (use '-' to read stdin)")
	fmt.Println("  get <id>                      Show a workflow's status and steps")
	fmt.Println("  list                          List workflow IDs")
}

func workflowSubmit(args []string, restURL, tenant string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: runmesh workflow submit <spec.json> [--wait]")
	}
	wait := false
	specPath := ""
	for _, a := range args {
		if a == "--wait" {
			wait = true
		} else {
			specPath = a
		}
	}
	if specPath == "" {
		return fmt.Errorf("a workflow spec file is required")
	}

	var raw []byte
	var err error
	if specPath == "-" {
		raw, err = io.ReadAll(os.Stdin)
	} else {
		raw, err = os.ReadFile(specPath)
	}
	if err != nil {
		return fmt.Errorf("read spec: %w", err)
	}

	// Parse to inject the tenant if the spec omitted it, then re-marshal.
	var spec map[string]any
	if err := json.Unmarshal(raw, &spec); err != nil {
		return fmt.Errorf("parse spec JSON: %w", err)
	}
	if _, ok := spec["tenant_id"]; !ok {
		spec["tenant_id"] = tenant
	}
	body, _ := json.Marshal(spec)

	resp, err := http.Post(restURL+"/api/v1/workflows", "application/json", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("submit: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		return httpError("submit", resp)
	}

	var wf workflowView
	if err := json.NewDecoder(resp.Body).Decode(&wf); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	fmt.Printf("✅ Submitted workflow %s (%d steps)\n", wf.ID, len(wf.Steps))

	if wait {
		return waitForWorkflow(restURL, wf.ID)
	}
	fmt.Printf("   Track it: runmesh workflow get %s\n", wf.ID)
	return nil
}

func workflowGet(args []string, restURL string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: runmesh workflow get <id>")
	}
	wf, err := fetchWorkflow(restURL, args[0])
	if err != nil {
		return err
	}
	printWorkflow(wf)
	return nil
}

func workflowList(restURL string) error {
	resp, err := http.Get(restURL + "/api/v1/workflows")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return httpError("list", resp)
	}
	var out struct {
		Workflows []string `json:"workflows"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return err
	}
	if len(out.Workflows) == 0 {
		fmt.Println("No workflows found.")
		return nil
	}
	for _, id := range out.Workflows {
		fmt.Println(id)
	}
	return nil
}

// waitForWorkflow polls until the workflow reaches a terminal status, printing
// the final state. Exits non-zero on failure so it composes in scripts.
func waitForWorkflow(restURL, id string) error {
	for {
		wf, err := fetchWorkflow(restURL, id)
		if err != nil {
			return err
		}
		if wf.Status == "SUCCEEDED" || wf.Status == "FAILED" {
			printWorkflow(wf)
			if wf.Status == "FAILED" {
				return fmt.Errorf("workflow %s failed", id)
			}
			return nil
		}
		time.Sleep(time.Second)
	}
}

func fetchWorkflow(restURL, id string) (*workflowView, error) {
	resp, err := http.Get(restURL + "/api/v1/workflows/" + id)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, httpError("get", resp)
	}
	var wf workflowView
	if err := json.NewDecoder(resp.Body).Decode(&wf); err != nil {
		return nil, err
	}
	return &wf, nil
}

func printWorkflow(wf *workflowView) {
	fmt.Printf("Workflow %s  [tenant=%s]  status=%s\n", wf.ID, wf.TenantID, wf.Status)
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "STEP\tSTATUS\tATTEMPTS\tEXIT\tERROR")
	for _, s := range wf.Steps {
		fmt.Fprintf(w, "%s\t%s\t%d\t%d\t%s\n", s.ID, s.Status, s.Attempts, s.ExitCode, s.Error)
	}
	_ = w.Flush()
}

func httpError(action string, resp *http.Response) error {
	body, _ := io.ReadAll(resp.Body)
	return fmt.Errorf("%s failed (%d): %s", action, resp.StatusCode, bytes.TrimSpace(body))
}

// workflowView mirrors the control-plane REST response shape.
type workflowView struct {
	ID       string `json:"id"`
	TenantID string `json:"tenant_id"`
	Status   string `json:"status"`
	Steps    []struct {
		ID       string `json:"id"`
		Status   string `json:"status"`
		Attempts int    `json:"attempts"`
		ExitCode int    `json:"exit_code"`
		Error    string `json:"error"`
	} `json:"steps"`
}
