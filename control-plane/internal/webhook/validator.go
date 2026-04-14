package webhook

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"

	admissionv1 "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"github.com/runtime-fabric/fabric/control-plane/internal/controller"
)

// SandboxValidator handles K8s admission review requests for Sandboxes.
type SandboxValidator struct{}

func (v *SandboxValidator) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body []byte
	if r.Body != nil {
		if data, err := io.ReadAll(r.Body); err == nil {
			body = data
		}
	}

	if len(body) == 0 {
		http.Error(w, "empty body", http.StatusBadRequest)
		return
	}

	contentType := r.Header.Get("Content-Type")
	if contentType != "application/json" {
		http.Error(w, "invalid content type, want application/json", http.StatusUnsupportedMediaType)
		return
	}

	var admissionReview admissionv1.AdmissionReview
	if err := json.Unmarshal(body, &admissionReview); err != nil {
		http.Error(w, fmt.Sprintf("could not decode body: %v", err), http.StatusBadRequest)
		return
	}

	// Logic to validate the Sandbox object
	response := v.validateSandbox(admissionReview.Request)
	
	reviewResponse := admissionv1.AdmissionReview{
		TypeMeta: metav1.TypeMeta{
			Kind:       "AdmissionReview",
			APIVersion: "admission.k8s.io/v1",
		},
		Response: response,
	}
	reviewResponse.Response.UID = admissionReview.Request.UID

	resp, err := json.Marshal(reviewResponse)
	if err != nil {
		http.Error(w, fmt.Sprintf("could not encode response: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write(resp)
}

func (v *SandboxValidator) validateSandbox(req *admissionv1.AdmissionRequest) *admissionv1.AdmissionResponse {
	var sb controller.Sandbox
	if err := json.Unmarshal(req.Object.Raw, &sb); err != nil {
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Message: fmt.Sprintf("could not unmarshal sandbox object: %v", err),
			},
		}
	}

	log.Printf("Webhook: Validating Sandbox %s [image=%s, tenant=%s]", sb.Name, sb.Spec.Image, sb.Spec.TenantID)

	// QUOTA ENFORCEMENT EXAMPLE:
	// Reject if CPU is not specified or over a certain limit for this tenant.
	if sb.Spec.CPU == "" {
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Message: "CPU specification is required for all sandboxes",
			},
		}
	}

	// In a real implementation, we'd lookup tenant-specific quotas in etcd.

	return &admissionv1.AdmissionResponse{
		Allowed: true,
	}
}
