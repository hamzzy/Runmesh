.PHONY: proto build test docker deps clean

# ── variables ──────────────────────────────────────────────────────────────
PROTO_DIR  := api/proto/v1
PROTO_FILE := $(PROTO_DIR)/sandbox.proto

# ── proto generation ───────────────────────────────────────────────────────
# Requires: protoc, protoc-gen-go, protoc-gen-go-grpc
#   go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
#   go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
proto:
	@echo "==> Generating protobuf code..."
	protoc \
		--go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		-I . \
		$(PROTO_FILE)
	@echo "    Generated: $(PROTO_DIR)/sandbox.pb.go"
	@echo "    Generated: $(PROTO_DIR)/sandbox_grpc.pb.go"

# ── dependency management ──────────────────────────────────────────────────
deps:
	@echo "==> Syncing Go modules..."
	go mod tidy
	go mod download
	@echo "==> Syncing Rust dependencies..."
	cargo fetch

# ── build ──────────────────────────────────────────────────────────────────
build: proto
	@echo "==> Building Go services..."
	go build ./control-plane/...
	go build ./scheduler/...
	go build ./cli/...
	@echo "==> Building Rust node-agent..."
	cargo build --release
	@echo "==> Build complete"

build-debug:
	go build ./...
	cargo build

# ── test ───────────────────────────────────────────────────────────────────
test: proto
	@echo "==> Running Go unit tests..."
	go test -count=1 -race ./control-plane/... ./scheduler/...
	@echo "==> Running Rust unit tests..."
	cargo test
	@echo "==> All tests passed"

test-verbose: proto
	go test -count=1 -race -v ./control-plane/... ./scheduler/...
	cargo test -- --nocapture

# ── docker ─────────────────────────────────────────────────────────────────
docker:
	docker build -f deploy/Dockerfile.control-plane \
		-t runtime-fabric/control-plane:latest .
	docker build -f deploy/Dockerfile.node-agent \
		-t runtime-fabric/node-agent:latest .

# ── local dev ──────────────────────────────────────────────────────────────
# Requires: minikube, kubectl
dev-up:
	minikube start --driver=docker --cpus=4 --memory=8g
	kubectl apply -f deploy/minikube/etcd.yaml
	kubectl apply -f deploy/crds/sandbox.yaml
	kubectl apply -f deploy/minikube/runtime-classes.yaml
	kubectl apply -f deploy/minikube/observability.yaml
	kubectl apply -f deploy/minikube/control-plane.yaml
	kubectl apply -f deploy/minikube/scheduler.yaml
	kubectl apply -f deploy/minikube/node-agent-ds.yaml

dev-down:
	kubectl delete -f deploy/minikube/ --ignore-not-found
	kubectl delete -f deploy/crds/ --ignore-not-found

# ── clean ──────────────────────────────────────────────────────────────────
clean:
	rm -f $(PROTO_DIR)/*.pb.go
	cargo clean
	go clean ./...
