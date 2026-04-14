package controller

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// SandboxSpec defines the desired state of Sandbox
type SandboxSpec struct {
	Image        string   `json:"image"`
	RuntimeClass string   `json:"runtimeClass"`
	CPU          string   `json:"cpu"`
	Memory       string   `json:"memory"`
	TenantID     string   `json:"tenantId"`
	Tools        []string `json:"tools,omitempty"`
}

// SandboxStatus defines the observed state of Sandbox
type SandboxStatus struct {
	Phase              string      `json:"phase,omitempty"`
	NodeID             string      `json:"nodeId,omitempty"`
	IP                 string      `json:"ip,omitempty"`
	LastTransitionTime metav1.Time `json:"lastTransitionTime,omitempty"`
}

// Sandbox is the Schema for the sandboxes API
type Sandbox struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   SandboxSpec   `json:"spec,omitempty"`
	Status SandboxStatus `json:"status,omitempty"`
}

// SandboxList contains a list of Sandbox
type SandboxList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Sandbox `json:"items"`
}

func (s *Sandbox) DeepCopyObject() runtime.Object {
	out := *s
	return &out
}

func (s *SandboxList) DeepCopyObject() runtime.Object {
	out := SandboxList{
		TypeMeta: s.TypeMeta,
		ListMeta: s.ListMeta,
		Items:    make([]Sandbox, len(s.Items)),
	}
	copy(out.Items, s.Items)
	return &out
}

// Define GroupVersion and add types to Scheme
var (
	GroupVersion = schema.GroupVersion{Group: "fabric.runtime", Version: "v1"}
	SchemeBuilder = runtime.NewSchemeBuilder(func(scheme *runtime.Scheme) error {
		scheme.AddKnownTypes(GroupVersion, &Sandbox{}, &SandboxList{})
		metav1.AddToGroupVersion(scheme, GroupVersion)
		return nil
	})
	AddToScheme = SchemeBuilder.AddToScheme
)
