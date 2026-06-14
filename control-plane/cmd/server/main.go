package main

import (
	"context"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	pb "github.com/runtime-fabric/fabric/api/proto/v1"
	"github.com/runtime-fabric/fabric/control-plane/internal/api"
	"github.com/runtime-fabric/fabric/control-plane/internal/controller"
	"github.com/runtime-fabric/fabric/control-plane/internal/metrics"
	"github.com/runtime-fabric/fabric/control-plane/internal/pool"
	"github.com/runtime-fabric/fabric/control-plane/internal/state"
	"github.com/runtime-fabric/fabric/control-plane/internal/tracing"
	"github.com/runtime-fabric/fabric/control-plane/internal/webhook"
	"github.com/runtime-fabric/fabric/control-plane/internal/workflow"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

func main() {
	// ── context + signals ───────────────────────────────────────────────────
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sig
		log.Println("Shutdown signal received")
		cancel()
	}()

	// Set controller-runtime logger to suppress "log.SetLogger never called" warnings.
	ctrl.SetLogger(zap.New(zap.UseDevMode(true)))

	// ── tracing ─────────────────────────────────────────────────────────────
	tracingShutdown, err := tracing.Init(ctx)
	if err != nil {
		log.Printf("Warning: tracing unavailable: %v", err)
	} else {
		defer func() {
			shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer shutCancel()
			if err := tracingShutdown(shutCtx); err != nil {
				log.Printf("tracing shutdown error: %v", err)
			}
		}()
	}

	// ── etcd ────────────────────────────────────────────────────────────────
	etcdEndpoints := os.Getenv("ETCD_ENDPOINTS")
	if etcdEndpoints == "" {
		etcdEndpoints = "localhost:2379"
	}
	endpoints := strings.Split(etcdEndpoints, ",")

	etcdClient, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		log.Fatalf("failed to connect to etcd: %v", err)
	}
	defer etcdClient.Close()

	// ── state store + handler ───────────────────────────────────────────────
	store, err := state.NewEtcdStore(endpoints)
	if err != nil {
		log.Fatalf("failed to create etcd store: %v", err)
	}
	defer store.Close()

	handler := api.NewHandler(store, etcdClient)

	// ── kubernetes controller manager (optional) ────────────────────────────
	// Gracefully degrades if no kubeconfig / CRD is available.
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(controller.AddToScheme(scheme))

	kubeConfig, kubeErr := ctrl.GetConfig()
	if kubeErr != nil {
		log.Printf("Warning: no kubeconfig found — Kubernetes controller disabled: %v", kubeErr)
	} else {
		mgr, mgrErr := ctrl.NewManager(kubeConfig, ctrl.Options{
			Scheme:                 scheme,
			Metrics:                metricsserver.Options{BindAddress: "0"},
			HealthProbeBindAddress: "0",
		})
		if mgrErr != nil {
			log.Printf("Warning: unable to create k8s manager — controller disabled: %v", mgrErr)
		} else {
			if setupErr := (&controller.SandboxReconciler{
				Client: mgr.GetClient(),
				Scheme: mgr.GetScheme(),
				Store:  store,
			}).SetupWithManager(mgr); setupErr != nil {
				log.Printf("Warning: unable to register controller: %v", setupErr)
			} else {
				go func() {
					log.Println("Starting Kubernetes controller manager")
					if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
						log.Printf("controller manager stopped: %v", err)
					}
				}()
			}
		}
	}

	// ── self-healing health watcher ─────────────────────────────────────────
	hw := controller.NewHealthWatcher(etcdClient, store, handler)
	go hw.WatchNodes(ctx)

	// ── ttl sweeper ─────────────────────────────────────────────────────────
	ttlSweeper := controller.NewTTLSweeper(etcdClient, handler)
	go ttlSweeper.Run(ctx)

	// ── warm pool manager ───────────────────────────────────────────────────
	warmTargets := map[string]int{
		"docker.io/library/python:3.11": 2,
		"docker.io/library/alpine:3.19": 2,
	}
	warmPool := pool.NewWarmPoolManager(store, etcdClient, warmTargets)
	go warmPool.Run(ctx)

	// ── metrics server (:9090) ──────────────────────────────────────────────
	go func() {
		mux := http.NewServeMux()
		mux.Handle("/metrics", metrics.Handler())
		log.Println("Metrics server listening on :9090")
		if err := http.ListenAndServe(":9090", mux); err != nil {
			log.Printf("metrics server error: %v", err)
		}
	}()

	// ── admission webhook (:9443) ───────────────────────────────────────────
	go func() {
		certDir := "/tmp/fabric-certs"
		os.MkdirAll(certDir, 0755)
		cert, key, err := webhook.GenerateSelfSignedCert(certDir)
		if err != nil {
			log.Printf("Warning: failed to generate webhook certs: %v", err)
			return
		}
		mux := http.NewServeMux()
		mux.Handle("/validate", &webhook.SandboxValidator{})
		log.Println("Admission webhook listening on :9443")
		if err := http.ListenAndServeTLS(":9443", cert, key, mux); err != nil {
			log.Printf("webhook server error: %v", err)
		}
	}()

	// ── gRPC server ─────────────────────────────────────────────────────────
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	grpcSrv := grpc.NewServer()
	pb.RegisterSandboxServiceServer(grpcSrv, api.NewGRPCServer(handler))

	listener, err := net.Listen("tcp", ":"+port)
	if err != nil {
		log.Fatalf("failed to listen on :%s: %v", port, err)
	}

	go func() {
		<-ctx.Done()
		log.Println("Stopping gRPC server")
		grpcSrv.GracefulStop()
	}()

	log.Printf("Control Plane gRPC server listening on :%s", port)

	// ── durable workflow engine ──────────────────────────────────────────────
	// Each step runs in its own fresh sandbox via the control-plane handler.
	wfStore := workflow.NewEtcdStore(etcdClient)
	wfManager := workflow.NewManager(workflow.NewSandboxRunner(handler), wfStore)
	// Resume anything a previous control-plane instance left unfinished.
	if err := wfManager.RecoverIncomplete(ctx); err != nil {
		log.Printf("Warning: workflow recovery failed: %v", err)
	}

	// ── REST + WebSocket server (:8081) ──────────────────────────────────────
	restSrv := api.NewRESTServer(handler)
	restSrv.SetWorkflowManager(wfManager)
	go func() {
		if err := restSrv.Serve(":8081"); err != nil {
			log.Printf("REST server error: %v", err)
		}
	}()

	// ── etcd state watcher → WebSocket broadcast ─────────────────────────────
	go func() {
		log.Println("WS: Starting etcd state watcher")
		watchChan := etcdClient.Watch(ctx, "/fabric/", clientv3.WithPrefix())
		for {
			select {
			case <-ctx.Done():
				return
			case <-watchChan:
				restSrv.BroadcastState()
			}
		}
	}()

	if err := grpcSrv.Serve(listener); err != nil {
		log.Printf("gRPC server stopped: %v", err)
	}
}
