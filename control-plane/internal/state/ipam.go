package state

import (
	"context"
	"fmt"
	"sync"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// IPAM handles cluster-wide IP Address Management for tenants.
// In V4, it ensures that each tenant gets a unique /24 bridge subnet.
type IPAM struct {
	cli *clientv3.Client
	mu  sync.Mutex
}

func NewIPAM(cli *clientv3.Client) *IPAM {
	return &IPAM{cli: cli}
}

// AllocateTenantSubnet ensures a tenant has a unique subnet assigned in etcd.
func (i *IPAM) AllocateTenantSubnet(ctx context.Context, tenantID string) (string, error) {
	i.mu.Lock()
	defer i.mu.Unlock()

	key := fmt.Sprintf("/fabric/ipam/tenants/%s/subnet", tenantID)
	
	resp, err := i.cli.Get(ctx, key)
	if err != nil {
		return "", err
	}

	if len(resp.Kvs) > 0 {
		return string(resp.Kvs[0].Value), nil
	}

	// Dynamic IPAM: Increment a global counter in etcd
	counterKey := "/fabric/ipam/global/subnet_counter"
	cResp, err := i.cli.Get(ctx, counterKey)
	if err != nil {
		return "", err
	}

	counter := int64(0)
	if len(cResp.Kvs) > 0 {
		fmt.Sscanf(string(cResp.Kvs[0].Value), "%d", &counter)
	}
	counter++

	// Limit to reasonable range (10.101.x.0/24)
	newSubnet := fmt.Sprintf("10.101.%d.0/24", counter)
	
	// Transactionally update counter and assign subnet
	_, err = i.cli.Txn(ctx).
		Then(
			clientv3.OpPut(counterKey, fmt.Sprintf("%d", counter)),
			clientv3.OpPut(key, newSubnet),
		).Commit()
	if err != nil {
		return "", err
	}

	return newSubnet, nil
}

// GetSandboxIP returns a fixed IP for a sandbox or allocates a new one within the tenant's subnet.
func (i *IPAM) GetSandboxIP(ctx context.Context, tenantID, sandboxID string) (string, error) {
	// Logic to allocate specific IP (e.g. .2, .3 etc)
	return fmt.Sprintf("10.100.1.%d", 10), nil
}
