package api

import (
	"context"
	"errors"
	"io"

	"github.com/google/uuid"
	pb "github.com/runtime-fabric/fabric/api/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// GRPCServer implements the SandboxService gRPC interface.
// Unary lifecycle operations are handled locally; streaming RPCs are proxied
// to the node agent that owns the sandbox.
type GRPCServer struct {
	pb.UnimplementedSandboxServiceServer
	handler *Handler
}

func NewGRPCServer(handler *Handler) *GRPCServer {
	return &GRPCServer{handler: handler}
}

// ── unary RPCs ──────────────────────────────────────────────────────────────

func (s *GRPCServer) CreateSandbox(ctx context.Context, req *pb.CreateSandboxRequest) (*pb.CreateSandboxResponse, error) {
	if req.Spec == nil {
		return nil, status.Error(codes.InvalidArgument, "spec is required")
	}

	id := req.SandboxId
	if id == "" {
		id = "sb-" + uuid.New().String()[:8]
	}

	err := s.handler.CreateSandbox(
		ctx, id,
		req.Spec.TenantId, req.Spec.Image, req.Spec.RuntimeClass,
		req.Spec.Cpu, req.Spec.Memory, req.Spec.Ttl, req.Spec.CheckpointId,
	)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "create failed: %v", err)
	}

	return &pb.CreateSandboxResponse{
		Sandbox: &pb.Sandbox{
			Id:     id,
			Spec:   req.Spec,
			Status: pb.SandboxStatus_PENDING,
		},
	}, nil
}

func (s *GRPCServer) StartSandbox(ctx context.Context, req *pb.StartSandboxRequest) (*pb.StartSandboxResponse, error) {
	if err := s.handler.StartSandbox(ctx, req.Id, req.TenantId); err != nil {
		return nil, toStatus(err)
	}
	return &pb.StartSandboxResponse{}, nil
}

func (s *GRPCServer) StopSandbox(ctx context.Context, req *pb.StopSandboxRequest) (*pb.StopSandboxResponse, error) {
	if err := s.handler.StopSandbox(ctx, req.Id, req.TenantId); err != nil {
		return nil, toStatus(err)
	}
	return &pb.StopSandboxResponse{}, nil
}

func (s *GRPCServer) DestroySandbox(ctx context.Context, req *pb.DestroySandboxRequest) (*pb.DestroySandboxResponse, error) {
	if err := s.handler.DestroySandbox(ctx, req.Id, req.TenantId); err != nil {
		return nil, toStatus(err)
	}
	return &pb.DestroySandboxResponse{}, nil
}

func (s *GRPCServer) CheckpointSandbox(ctx context.Context, req *pb.CheckpointRequest) (*pb.CheckpointResponse, error) {
	conn, err := s.dialNode(ctx, req.Id, req.TenantId)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return pb.NewSandboxServiceClient(conn).CheckpointSandbox(ctx, req)
}

func (s *GRPCServer) MigrateSandbox(ctx context.Context, req *pb.MigrateRequest) (*pb.MigrateResponse, error) {
	if err := s.handler.MigrateSandbox(ctx, req.Id, req.TenantId, req.TargetNodeId); err != nil {
		return nil, toStatus(err)
	}
	return &pb.MigrateResponse{Success: true}, nil
}

// ── streaming proxies ───────────────────────────────────────────────────────

func (s *GRPCServer) StreamLogs(req *pb.StreamLogsRequest, srv pb.SandboxService_StreamLogsServer) error {
	conn, err := s.dialNode(srv.Context(), req.Id, req.TenantId)
	if err != nil {
		return err
	}
	defer conn.Close()

	upstream, err := pb.NewSandboxServiceClient(conn).StreamLogs(srv.Context(), req)
	if err != nil {
		return status.Errorf(codes.Internal, "upstream StreamLogs failed: %v", err)
	}

	for {
		chunk, err := upstream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err := srv.Send(chunk); err != nil {
			return err
		}
	}
}

func (s *GRPCServer) ExecCommand(req *pb.ExecRequest, srv pb.SandboxService_ExecCommandServer) error {
	conn, err := s.dialNode(srv.Context(), req.Id, req.TenantId)
	if err != nil {
		return err
	}
	defer conn.Close()

	upstream, err := pb.NewSandboxServiceClient(conn).ExecCommand(srv.Context(), req)
	if err != nil {
		return status.Errorf(codes.Internal, "upstream ExecCommand failed: %v", err)
	}

	for {
		out, err := upstream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err := srv.Send(out); err != nil {
			return err
		}
	}
}

// ── helpers ─────────────────────────────────────────────────────────────────

// dialNode resolves the node agent address for the given sandbox and returns
// an open gRPC connection (caller must close it).
func (s *GRPCServer) dialNode(ctx context.Context, sandboxID, tenantID string) (*grpc.ClientConn, error) {
	nodeAddr, err := s.handler.GetNode(ctx, sandboxID, tenantID)
	if err != nil {
		return nil, toStatus(err)
	}
	conn, err := grpc.DialContext(ctx, nodeAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "node %s unreachable: %v", nodeAddr, err)
	}
	return conn, nil
}

func toStatus(err error) error {
	if errors.Is(err, ErrPermissionDenied) {
		return status.Errorf(codes.PermissionDenied, "%v", err)
	}
	return status.Errorf(codes.Internal, "%v", err)
}
