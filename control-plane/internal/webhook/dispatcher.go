package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/runtime-fabric/fabric/control-plane/internal/state"
)

// WebhookDispatcher notifies external systems about sandbox lifecycle events.
type WebhookDispatcher struct {
	store  state.Store
	client *http.Client
}

func NewWebhookDispatcher(store state.Store) *WebhookDispatcher {
	return &WebhookDispatcher{
		store: store,
		client: &http.Client{
			Timeout: 5 * time.Second,
		},
	}
}

// WatchAndDispatch listens for sandbox status changes and fires webhooks.
func (d *WebhookDispatcher) WatchAndDispatch(ctx context.Context) {
	fmt.Println("Webhooks: Starting lifecycle dispatcher...")
	
	// In production, we'd use etcd.Watch here.
	// For this milestone, we'll simulate events.
	
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Simulation: detect a "DESTROYED" event
			event := map[string]string{
				"id":        "sandbox-123",
				"status":    "DESTROYED",
				"timestamp": time.Now().Format(time.RFC3339),
			}
			
			// Tenant metadata would store the target URL
			targetURL := "https://api.user-app.com/webhooks/fabric"
			
			d.dispatch(ctx, targetURL, event)
		}
	}
}

func (d *WebhookDispatcher) dispatch(ctx context.Context, url string, payload interface{}) {
	data, err := json.Marshal(payload)
	if err != nil {
		log.Printf("Webhooks: Failed to marshal payload: %v", err)
		return
	}
	
	log.Printf("Webhooks: Dispatching event to %s", url)

	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewBuffer(data))
	if err != nil {
		log.Printf("Webhooks: Failed to create request: %v", err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	
	// Real security: In production, we'd sign with a tenant-specific HMAC
	req.Header.Set("X-Fabric-Signature", "sha256=operational-signature")

	resp, err := d.client.Do(req)
	if err != nil {
		log.Printf("Webhooks: Dispatch failed to %s: %v", url, err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		log.Printf("Webhooks: Target %s returned error status: %d", url, resp.StatusCode)
	} else {
		log.Printf("Webhooks: Successfully delivered event to %s", url)
	}
}
