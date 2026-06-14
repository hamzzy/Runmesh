package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/runtime-fabric/fabric/api/proto/v1"
)

func main() {
	serverAddr := flag.String("addr", "localhost:8080", "Control Plane address")
	restURL := flag.String("rest", "http://localhost:8081", "Control Plane REST URL (for workflows)")
	tenantID := flag.String("tenant", "default-tenant", "Tenant ID")
	image := flag.String("image", "python:3.11", "Image to run")
	runtime := flag.String("runtime", "standard", "Runtime class (standard, gvisor, sandboxed, firecracker, microvm, secure, wasm, microsandbox)")
	checkpoint := flag.String("from-checkpoint", "", "Optional checkpoint ID to restore from")
	tools := flag.String("tools", "", "Comma-separated list of tools to inject")
	ttl := flag.Int("ttl", 0, "Sandbox TTL in seconds (0 disables expiry)")

	flag.Parse()

	if len(flag.Args()) < 1 {
		fmt.Println("Usage: fabric <command> [args]")
		fmt.Println("\nCommands:")
		fmt.Println("  run     Start a new sandbox")
		fmt.Println("  exec    Execute a command in a sandbox")
		fmt.Println("  list    List sandboxes")
		os.Exit(1)
	}

	command := flag.Args()[0]

	switch command {
	case "run":
		conn, err := grpc.Dial(*serverAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Fatalf("did not connect: %v", err)
		}
		defer conn.Close()
		client := pb.NewSandboxServiceClient(conn)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		toolList := []string{}
		if *tools != "" {
			toolList = strings.Split(*tools, ",")
		}

		fmt.Printf("🚀 Requesting sandbox [image=%s, runtime=%s, tools=%v]...\n", *image, *runtime, toolList)
		start := time.Now()

		resp, err := client.CreateSandbox(ctx, &pb.CreateSandboxRequest{
			Spec: &pb.SandboxSpec{
				Image:        *image,
				RuntimeClass: *runtime,
				Ttl:          int32(*ttl),
				TenantId:     *tenantID,
				CheckpointId: *checkpoint,
				Tools:        toolList,
			},
		})
		if err != nil {
			log.Fatalf("could not create sandbox: %v", err)
		}

		sandboxID := resp.Sandbox.Id
		fmt.Printf("✅ Created sandbox: %s (Latency: %v)\n", sandboxID, time.Since(start))

		// Start it
		_, err = client.StartSandbox(ctx, &pb.StartSandboxRequest{
			Id:       sandboxID,
			TenantId: *tenantID,
		})
		if err != nil {
			log.Fatalf("could not start sandbox: %v", err)
		}
		fmt.Printf("🏁 Sandbox %s is now running.\n", sandboxID)

	case "exec":
		conn, err := grpc.Dial(*serverAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Fatalf("did not connect: %v", err)
		}
		defer conn.Close()
		client := pb.NewSandboxServiceClient(conn)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		if len(flag.Args()) < 3 {
			log.Fatal("Usage: fabric exec <sandbox-id> <command>")
		}
		id := flag.Args()[1]
		cmd := flag.Args()[2:]

		stream, err := client.ExecCommand(ctx, &pb.ExecRequest{
			Id:       id,
			TenantId: *tenantID,
			Command:  cmd,
		})
		if err != nil {
			log.Fatalf("exec failed: %v", err)
		}

		for {
			output, err := stream.Recv()
			if err != nil {
				break
			}
			fmt.Print(string(output.Data))
		}

	case "list":
		records, err := listSandboxes(*tenantID)
		if err != nil {
			log.Fatalf("could not list sandboxes: %v", err)
		}
		if len(records) == 0 {
			fmt.Println("No sandboxes found.")
			return
		}

		w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "ID\tSTATUS\tTENANT\tNODE\tEXPIRES_AT")
		for _, record := range records {
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n",
				record.ID, record.Status, record.Tenant, record.Node, record.ExpiresAt)
		}
		_ = w.Flush()

	case "workflow":
		if err := runWorkflow(flag.Args()[1:], *restURL, *tenantID); err != nil {
			log.Fatalf("workflow: %v", err)
		}

	default:
		fmt.Printf("Unknown command: %s\n", command)
	}
}

type sandboxRecord struct {
	ID        string
	Status    string
	Tenant    string
	Node      string
	ExpiresAt string
}

func listSandboxes(tenantFilter string) ([]sandboxRecord, error) {
	endpoints := os.Getenv("ETCD_ENDPOINTS")
	if endpoints == "" {
		endpoints = "localhost:2379"
	}

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   strings.Split(endpoints, ","),
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return nil, err
	}
	defer cli.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := cli.Get(ctx, "/fabric/sandboxes/", clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}

	records := make(map[string]*sandboxRecord)
	for _, kv := range resp.Kvs {
		key := strings.TrimPrefix(string(kv.Key), "/fabric/sandboxes/")
		parts := strings.Split(key, "/")
		if len(parts) != 2 {
			continue
		}

		id := parts[0]
		record := records[id]
		if record == nil {
			record = &sandboxRecord{ID: id, ExpiresAt: "-"}
			records[id] = record
		}

		switch parts[1] {
		case "status":
			record.Status = string(kv.Value)
		case "tenant":
			record.Tenant = string(kv.Value)
		case "node":
			record.Node = string(kv.Value)
		case "expires_at":
			if ts, err := time.Parse(time.RFC3339, string(kv.Value)); err == nil {
				record.ExpiresAt = ts.Format(time.RFC3339)
				continue
			}
			if unix, err := parseUnix(string(kv.Value)); err == nil {
				record.ExpiresAt = time.Unix(unix, 0).UTC().Format(time.RFC3339)
			}
		}
	}

	out := make([]sandboxRecord, 0, len(records))
	for _, record := range records {
		if tenantFilter != "" && tenantFilter != "*" && record.Tenant != tenantFilter {
			continue
		}
		if record.Status == "" {
			record.Status = "UNKNOWN"
		}
		if record.Tenant == "" {
			record.Tenant = "-"
		}
		if record.Node == "" {
			record.Node = "-"
		}
		out = append(out, *record)
	}

	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func parseUnix(raw string) (int64, error) {
	return strconv.ParseInt(raw, 10, 64)
}
