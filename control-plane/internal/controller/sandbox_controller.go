package controller

import (
	"context"

	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/runtime-fabric/fabric/control-plane/internal/state"
)

// SandboxReconciler reconciles a Sandbox object
type SandboxReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	Store  state.Store
}

// Reconcile is the main loop that synchronizes K8s Sandbox objects with the internal state.
func (r *SandboxReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	l := log.FromContext(ctx)

	var sandbox Sandbox
	if err := r.Get(ctx, req.NamespacedName, &sandbox); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	l.Info("Reconciling Sandbox", "name", sandbox.Name, "image", sandbox.Spec.Image)

	// Logic to check if our internal etcd knows about this sandbox.
	// If not, we trigger the internal creation flow.
	_, err := r.Store.GetSandbox(ctx, sandbox.Name)
	if err != nil {
		// New sandbox detected via K8s API! 
		// We "sync" it into our high-performance etcd layer.
		l.Info("Syncing new K8s Sandbox to internal state", "id", sandbox.Name)
		err = r.Store.SaveSandbox(ctx, sandbox.Name, "PENDING")
		if err != nil {
			return ctrl.Result{}, err
		}
		err = r.Store.SaveSandboxTenant(ctx, sandbox.Name, sandbox.Spec.TenantID)
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	return ctrl.Result{}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *SandboxReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&Sandbox{}).
		Complete(r)
}
