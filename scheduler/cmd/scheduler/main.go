package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"

	"github.com/runtime-fabric/fabric/pkg/state"
	"github.com/runtime-fabric/fabric/scheduler/internal/registry"
	"github.com/runtime-fabric/fabric/scheduler/internal/scheduler"
)

func main() {
	etcdEndpoints := os.Getenv("ETCD_ENDPOINTS")
	if etcdEndpoints == "" {
		etcdEndpoints = "localhost:2379"
	}
	endpoints := strings.Split(etcdEndpoints, ",")

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		log.Fatalf("failed to connect to etcd: %v", err)
	}
	defer cli.Close()

	// State store — shares the same etcd cluster as the control plane.
	store, err := state.NewEtcdStore(endpoints)
	if err != nil {
		log.Fatalf("failed to create state store: %v", err)
	}
	defer store.Close()

	reg    := registry.NewNodeRegistry(cli)
	engine := scheduler.NewEngine(reg, store, cli)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Leader election — only the elected leader runs the engine.
	session, err := concurrency.NewSession(cli, concurrency.WithTTL(10))
	if err != nil {
		log.Fatalf("failed to create etcd session: %v", err)
	}
	defer session.Close()

	election := concurrency.NewElection(session, "/fabric/scheduler/leader")
	hostname, _ := os.Hostname()

	go func() {
		fmt.Printf("Scheduler [%s] campaigning for leadership...\n", hostname)
		if err := election.Campaign(ctx, hostname); err != nil {
			if ctx.Err() == nil {
				log.Fatalf("campaign failed: %v", err)
			}
			return
		}
		fmt.Printf("Scheduler [%s] is leader — starting engine\n", hostname)
		engine.Run(ctx)
	}()

	// Handle signals.
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	<-c

	fmt.Println("Shutting down scheduler gracefully...")
	cancel()

	// Resign leadership so another instance can take over immediately.
	resignCtx, resignCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer resignCancel()
	_ = election.Resign(resignCtx)
}
