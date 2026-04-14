package controller

import (
	"context"
	"log"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/runtime-fabric/fabric/control-plane/internal/api"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const expiresAtSuffix = "/expires_at"

// TTLSweeper periodically destroys sandboxes whose persisted TTL has elapsed.
type TTLSweeper struct {
	cli     *clientv3.Client
	handler *api.Handler
}

func NewTTLSweeper(cli *clientv3.Client, handler *api.Handler) *TTLSweeper {
	return &TTLSweeper{cli: cli, handler: handler}
}

func (s *TTLSweeper) Run(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	s.sweep(ctx)

	for {
		select {
		case <-ctx.Done():
			log.Println("TTLSweeper: stopping")
			return
		case <-ticker.C:
			s.sweep(ctx)
		}
	}
}

func (s *TTLSweeper) sweep(ctx context.Context) {
	resp, err := s.cli.Get(ctx, "/fabric/sandboxes/", clientv3.WithPrefix())
	if err != nil {
		log.Printf("TTLSweeper: list failed: %v", err)
		return
	}

	now := time.Now().Unix()
	for _, kv := range resp.Kvs {
		key := string(kv.Key)
		if !strings.HasSuffix(key, expiresAtSuffix) {
			continue
		}

		expiresAt, err := strconv.ParseInt(string(kv.Value), 10, 64)
		if err != nil {
			log.Printf("TTLSweeper: invalid expiry for %s: %v", key, err)
			continue
		}
		if expiresAt > now {
			continue
		}

		sandboxID := path.Base(strings.TrimSuffix(key, expiresAtSuffix))
		if sandboxID == "." || sandboxID == "" {
			continue
		}

		if err := s.handler.DestroyExpiredSandbox(ctx, sandboxID); err != nil {
			log.Printf("TTLSweeper: failed to destroy expired sandbox %s: %v", sandboxID, err)
			continue
		}
		log.Printf("TTLSweeper: destroyed expired sandbox %s", sandboxID)
	}
}
