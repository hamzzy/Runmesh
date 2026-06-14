"""RunMesh Python SDK — submit and track durable agent workflows.

A workflow is a DAG of steps; each step runs a command in its own isolated
sandbox. Steps declare dependencies (``depends_on``) for fan-out/fan-in, and a
retry policy. The control plane persists every transition, so a workflow
survives a control-plane restart.

Example
-------
>>> from runmesh import Client, Workflow, Step
>>> client = Client("http://localhost:8081", tenant="acme")
>>> wf = Workflow(steps=[
...     Step("fetch", image="python:3.11", command=["python", "-c", "print('data')"]),
...     Step("process", image="python:3.11", command=["echo", "done"],
...          depends_on=["fetch"], max_attempts=3, backoff_seconds=2),
... ])
>>> submitted = client.submit(wf)
>>> final = client.wait(submitted.id)
>>> print(final.status)        # SUCCEEDED
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Any

__all__ = [
    "Client",
    "Workflow",
    "Step",
    "WorkflowResult",
    "StepResult",
    "RunmeshError",
    "WorkflowFailed",
]


class RunmeshError(Exception):
    """Base class for all SDK errors."""


class WorkflowFailed(RunmeshError):
    """Raised by ``wait`` when a workflow reaches the FAILED state."""

    def __init__(self, result: "WorkflowResult"):
        self.result = result
        super().__init__(f"workflow {result.id} failed (status={result.status})")


@dataclass
class Step:
    """One command in a workflow DAG, run in its own sandbox.

    ``depends_on`` lists the IDs of steps that must succeed first. ``max_attempts``
    > 1 enables retries with exponential backoff starting at ``backoff_seconds``.
    """

    id: str
    image: str
    command: list[str]
    env: dict[str, str] | None = None
    depends_on: list[str] = field(default_factory=list)
    max_attempts: int = 1
    backoff_seconds: float = 0.0
    max_backoff_seconds: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "id": self.id,
            "image": self.image,
            "command": self.command,
        }
        if self.env:
            out["env"] = self.env
        if self.depends_on:
            out["depends_on"] = self.depends_on
        if self.max_attempts:
            out["max_attempts"] = self.max_attempts
        if self.backoff_seconds:
            out["backoff_seconds"] = self.backoff_seconds
        if self.max_backoff_seconds:
            out["max_backoff_seconds"] = self.max_backoff_seconds
        return out


@dataclass
class Workflow:
    """A DAG of steps owned by a tenant."""

    steps: list[Step]
    id: str | None = None
    tenant_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"steps": [s.to_dict() for s in self.steps]}
        if self.id:
            out["id"] = self.id
        if self.tenant_id:
            out["tenant_id"] = self.tenant_id
        return out


@dataclass
class StepResult:
    id: str
    status: str
    attempts: int
    exit_code: int
    error: str = ""

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "StepResult":
        return cls(
            id=d["id"],
            status=d["status"],
            attempts=d.get("attempts", 0),
            exit_code=d.get("exit_code", 0),
            error=d.get("error", ""),
        )


@dataclass
class WorkflowResult:
    id: str
    tenant_id: str
    status: str
    steps: list[StepResult]

    #: Terminal statuses — once reached, a workflow never changes again.
    TERMINAL = frozenset({"SUCCEEDED", "FAILED"})

    @property
    def done(self) -> bool:
        return self.status in self.TERMINAL

    @property
    def succeeded(self) -> bool:
        return self.status == "SUCCEEDED"

    def step(self, step_id: str) -> StepResult | None:
        return next((s for s in self.steps if s.id == step_id), None)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "WorkflowResult":
        return cls(
            id=d["id"],
            tenant_id=d.get("tenant_id", ""),
            status=d["status"],
            steps=[StepResult.from_dict(s) for s in d.get("steps", [])],
        )


class Client:
    """Talks to the RunMesh control plane's workflow REST API.

    Parameters
    ----------
    base_url:
        Control-plane REST URL, e.g. ``http://localhost:8081``.
    tenant:
        Default tenant applied to workflows that don't set their own.
    timeout:
        Per-request socket timeout in seconds.
    """

    def __init__(self, base_url: str = "http://localhost:8081", tenant: str = "default", timeout: float = 30.0):
        self.base_url = base_url.rstrip("/")
        self.tenant = tenant
        self.timeout = timeout

    # ── public API ────────────────────────────────────────────────────────────

    def submit(self, workflow: Workflow) -> WorkflowResult:
        """Submit a workflow for execution. Returns immediately once it's durably
        recorded; the workflow then runs in the background."""
        payload = workflow.to_dict()
        payload.setdefault("tenant_id", self.tenant)
        data = self._request("POST", "/api/v1/workflows", payload)
        return WorkflowResult.from_dict(data)

    def get(self, workflow_id: str) -> WorkflowResult:
        """Fetch the current state of a workflow."""
        data = self._request("GET", f"/api/v1/workflows/{workflow_id}")
        return WorkflowResult.from_dict(data)

    def list(self) -> list[str]:
        """List all known workflow IDs."""
        data = self._request("GET", "/api/v1/workflows")
        return data.get("workflows", [])

    def wait(
        self,
        workflow_id: str,
        timeout: float = 300.0,
        poll_interval: float = 1.0,
        raise_on_failure: bool = True,
    ) -> WorkflowResult:
        """Poll until the workflow reaches a terminal state.

        Raises :class:`WorkflowFailed` if it ends FAILED (unless
        ``raise_on_failure`` is False), or :class:`RunmeshError` on timeout.
        """
        deadline = time.monotonic() + timeout
        while True:
            result = self.get(workflow_id)
            if result.done:
                if not result.succeeded and raise_on_failure:
                    raise WorkflowFailed(result)
                return result
            if time.monotonic() >= deadline:
                raise RunmeshError(f"timed out waiting for workflow {workflow_id} (last status={result.status})")
            time.sleep(poll_interval)

    def run(self, workflow: Workflow, **wait_kwargs: Any) -> WorkflowResult:
        """Convenience: submit a workflow and block until it finishes."""
        submitted = self.submit(workflow)
        return self.wait(submitted.id, **wait_kwargs)

    # ── transport ─────────────────────────────────────────────────────────────

    def _request(self, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        url = self.base_url + path
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(url, data=data, method=method)
        req.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as e:
            detail = e.read().decode(errors="replace").strip()
            raise RunmeshError(f"{method} {path} failed ({e.code}): {detail}") from None
        except urllib.error.URLError as e:
            raise RunmeshError(f"{method} {path} failed: {e.reason}") from None
        return json.loads(raw) if raw else {}
