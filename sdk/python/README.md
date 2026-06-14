# RunMesh Python SDK

A tiny, dependency-free client for the RunMesh durable agent-workflow API.

A **workflow** is a DAG of **steps**. Each step runs a command in its own
isolated sandbox; steps declare dependencies for fan-out/fan-in and a per-step
retry policy. The control plane persists every state transition, so a workflow
survives a control-plane restart and resumes where it left off.

## Install

```bash
pip install -e sdk/python      # from the repo
```

No runtime dependencies — the SDK uses only the Python standard library.

## Quickstart

```python
from runmesh import Client, Workflow, Step

client = Client("http://localhost:8081", tenant="acme")

wf = Workflow(steps=[
    Step("fetch",   image="python:3.11", command=["python", "-c", "print('data')"]),
    Step("process", image="python:3.11", command=["echo", "done"],
         depends_on=["fetch"], max_attempts=3, backoff_seconds=2),
])

# submit + block until terminal, in one call
result = client.run(wf)
print(result.status)                       # SUCCEEDED
print(result.step("process").exit_code)    # 0
```

Or drive the lifecycle yourself:

```python
submitted = client.submit(wf)              # returns immediately (durably recorded)
result = client.wait(submitted.id)         # poll to a terminal state
client.list()                              # all workflow IDs
client.get(submitted.id)                   # current state
```

## API

| Method | Description |
|---|---|
| `Client.submit(workflow)` | Submit; returns once durably recorded. Runs in the background. |
| `Client.get(id)` | Fetch current state. |
| `Client.list()` | List workflow IDs. |
| `Client.wait(id, timeout=300)` | Poll to a terminal state. Raises `WorkflowFailed` on FAILED. |
| `Client.run(workflow)` | `submit` + `wait` in one call. |

`Step` fields: `id`, `image`, `command`, `env`, `depends_on`, `max_attempts`,
`backoff_seconds`, `max_backoff_seconds`.

A `WorkflowResult` exposes `.status`, `.done`, `.succeeded`, `.steps`, and
`.step(id)`.

## Examples

See [`examples/diamond.py`](examples/diamond.py) for a fan-out/fan-in DAG.
