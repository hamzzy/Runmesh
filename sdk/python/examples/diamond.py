"""Fan-out / fan-in example: a → {b, c} → d.

Run the control plane (REST on :8081) plus a scheduler and at least one node
agent, then:

    python examples/diamond.py
"""

from runmesh import Client, Step, Workflow

client = Client("http://localhost:8081", tenant="acme")

wf = Workflow(
    steps=[
        Step("a", image="python:3.11", command=["python", "-c", "print('root')"]),
        # b and c depend only on a, so they fan out and run in parallel.
        Step("b", image="python:3.11", command=["python", "-c", "print('left')"], depends_on=["a"]),
        Step("c", image="python:3.11", command=["python", "-c", "print('right')"], depends_on=["a"]),
        # d fans in: it waits for both b and c. Retries up to 3x with backoff.
        Step(
            "d",
            image="python:3.11",
            command=["python", "-c", "print('join')"],
            depends_on=["b", "c"],
            max_attempts=3,
            backoff_seconds=2,
        ),
    ]
)

submitted = client.submit(wf)
print(f"submitted {submitted.id}")

final = client.wait(submitted.id, timeout=300)
print(f"status: {final.status}")
for s in final.steps:
    print(f"  {s.id:6} {s.status:9} attempts={s.attempts} exit={s.exit_code}")
