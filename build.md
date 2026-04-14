Let me give you a clear, honest gap analysis based on the current code.

## V1 — What's Left

### Blockers (system won't work without these)

**1. Node agent self-registration**
The node registry exists and the scheduler reads from it, but nothing writes to it. The node agent never calls `registry.Register()` or sends heartbeats. The scheduler will always see zero nodes and fail every placement.

Need: a `registrar` in the node agent that on startup calls etcd to register itself with its address + capacity, then sends `KeepAliveOnce` every 10s.

**2. PauseSandbox / ResumeSandbox RPCs are no-ops**
`DispatchPause` and `DispatchResume` in the scheduler client are stubs that return nil. The warm pool manager calls them but nothing actually freezes/unfreezes the sandbox. The proto needs two new RPCs, and the node agent needs to call `containerd.pause_sandbox()` / `resume_sandbox()`.

**3. Proto compilation not automated**
There's no Makefile or script that runs `protoc`. The generated `*.pb.go` files don't exist in the repo, so the Go code doesn't compile at all. Need either a `make proto` target or the generated files committed.

**4. Image not pulled before create**
`create_sandbox` will fail if the image isn't already in the containerd cache. The eager pull on startup only handles `python:3.11`. Need to call `pull_image` if the image isn't cached before calling `ContainersClient.create`.

---

### Missing but non-blocking for a demo

**5. TTL enforcement** — `ttl` field in the spec exists but nothing destroys sandboxes after expiry. Need a background sweeper in the node agent or control plane.

**6. `fabric list` CLI command** — still a stub.

**7. Real Prometheus metrics** — definitions exist but nothing calls `.Inc()` / `.Observe()` during operations. Also the control-plane metrics handler is a custom lightweight stub, not `prometheus/client_golang`.

**8. Node resource tracking after placement** — the scheduler doesn't decrement available CPU/memory after dispatching. Node agents update their etcd registration on heartbeat, but between heartbeats the scheduler can double-schedule. Need optimistic in-process tracking (the `UpdateNodeUsage` stub in engine.go).

**9. eBPF security** — still a stub. Low priority but `init_security_engine()` is called and logs nothing useful.

**10. `go mod tidy` + `go.sum`** — needs to be run once after dependency additions.

---

### V1 Completion Estimate

| Area | Status |
|------|--------|
| Control plane API | ✅ complete |
| Scheduler (placement) | ✅ complete |
| Node agent (containerd) | ✅ complete |
| Warm pool reconcile | ✅ logic complete, ⚠️ pause RPC stub |
| Checkpoint / migrate | ✅ complete |
| Self-healing | ✅ complete |
| OTel tracing | ✅ complete |
| K8s CRD controller | ✅ complete |
| **Node registration/heartbeat** | ❌ missing |
| **PauseSandbox/ResumeSandbox RPCs** | ❌ stub |
| **Proto codegen pipeline** | ❌ missing |
| **Image pull before create** | ❌ missing |
| TTL enforcement | ❌ missing |
| Real metrics | ⚠️ partial |
| CLI list | ❌ stub |

Honest estimate: **3–5 days** of focused work to close the blockers and have a running demo.

---

## V2 — What We Have, What We Need

### Already built (V1 → V2 foundation)

Everything in V1 is the execution substrate V2 sits on top of:
- All sandbox primitives (create/start/stop/exec/logs/checkpoint/migrate/pause/resume)
- Multi-runtime (runc / gVisor / Kata / Wasmtime)
- Warm pool + fast clone path
- Tenant isolation + RBAC
- OTel tracing + Prometheus
- Kubernetes-native (CRDs, admission webhook, controller)

### V2 — New components needed

**Temporal (workflow engine)**
- Deploy Temporal server (Docker/K8s)
- `temporal/activities/` package — thin wrappers over your existing gRPC calls: `CreateSandboxActivity`, `ExecCommandActivity`, `DestroyActivity`, etc.
- `temporal/workflows/` — define DAGs using activities
- This replaces `chain/executor.go` entirely

**Agent orchestrator**
- Loop execution engine: goal → tool calls → validate → next iteration
- Tool registry: inject `fs`, `http`, `browser`, `db` tools into sandboxes
- Max iterations + convergence check
- Wire to Temporal as a long-running Workflow

**State layer**
- Redis — ephemeral agent state (current iteration, intermediate results)
- Postgres — persistent workflow history, audit log
- S3 — snapshot/artifact storage

**Event bus (NATS)**
- Replace direct gRPC dispatch with async events for: task dispatch, lifecycle events, agent tool calls
- Enables fan-out to multiple consumers (observability, billing, webhooks)

**SDK (Python first)**
- `pip install fabric-sdk`
- `Sandbox.create()`, `Sandbox.exec()`, `Workflow.run()`, `Agent.run(goal=...)`

**Agent observability ("Datadog for agent execution")**
- Decision loop tracer — which tools were called, in what order, with what results
- Per-agent span tree in OTel
- Prometheus metrics: `agent_iterations_total`, `tool_call_latency_seconds`, `agent_success_rate`
- This is your real V2 moat — nobody else has this

**Predictive scheduling (enhancement to existing)**
- Job duration model (simple: median of past runs per image)
- Pre-warm trigger: if N requests/min for image X → bump warm pool target
- Cost-aware placement: spot vs on-demand node tagging

---

### V2 Stack Delta (what's new)

```
V1 stack  +  Temporal server
           +  Redis
           +  Postgres
           +  NATS
           +  Agent orchestrator (new service, Python or Go)
           +  SDK (Python)
           +  Agent observability (OTel extensions)
           +  Predictive scheduler (extend engine.go)
```

### Recommendation

Close V1 blockers first — especially node registration and the PauseSandbox RPC, since those are required for warm pool to actually work (which is your key SLO differentiator). Then the Temporal integration is the highest-leverage V2 start: it's an off-the-shelf DAG engine that gives you retries, versioning, and visibility for free, letting you focus on the agent execution layer that's actually the moat.