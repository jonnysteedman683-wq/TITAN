# TITAN

TITAN is a decoupled, event-driven multi-agent framework built around persistent Redis Streams event ledgers, low-latency ZeroMQ telemetry, a WebSocket client gateway, constitutional guardrails, and AST-validated sandboxed tool execution.

## Architecture

| Layer | Default | Purpose |
| --- | --- | --- |
| Task and event ledger | Redis Streams + consumer groups | Durable append-only tasks, results, acknowledgements, and recovery |
| Live telemetry | ZeroMQ PUB/SUB | High-frequency heartbeats and agent events without another broker |
| Governance | SOUL.md constitutional loader | Immutable identity, safety boundaries, and operating policy |
| Tool execution | AST static gate + async subprocess | Reject forbidden imports, calls, and dunder access before execution |
| Memory | Short-term history + persistent ledger | Replay exact tool calls and state transitions |

## Repository layout

```text
SOUL.md                 Constitutional identity, boundaries, and policy
pyproject.toml          Package metadata and dependencies
run_cluster.py          Local multi-worker entrypoint
run_supervisor.py       Capability router and dead-letter reaper entrypoint
titan/
  envelopes.py          Canonical EventEnvelope, TaskSpec, and EventType schemas
  bus.py                Redis Streams ledger and ZeroMQ telemetry bridge
  governance.py         SOUL.md loader and AST safety validator
  tools.py              Async ToolRegistry and sandboxed executor
  agent.py              Autonomous Plan -> Act -> Observe worker loop
  orchestrator.py       Capability router, task state, and result supervisor
  reaper.py             XAUTOCLAIM recovery, retry backoff, DLQ, and escalation
  gateway.py            FastAPI HTTP and WebSocket bridge
  run_cluster.py        Package cluster runner
tests/                  Focused unit and async flow tests
```

## Install and test

Python 3.11 or newer is required.

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -e '.[test]'
pytest
```

## Run a local cluster

Start Redis on `127.0.0.1:6379`, then run:

```bash
python -m titan.run_cluster --workers 2
```

The gateway listens on `127.0.0.1:8000` by default. Submit a task with:

```bash
curl -X POST http://127.0.0.1:8000/tasks \
  -H 'Content-Type: application/json' \
  -d '{"goal":"Solve a problem"}'
```

The response contains the task `correlation_id` and Redis stream entry ID. Live agent telemetry is available at `ws://127.0.0.1:8000/ws/telemetry`; send `ping` to receive `pong`.

`LocalEchoLLM` is included only as a deterministic local smoke-test provider. Applications should supply an `LLMProvider` implementation to `run_cluster` or `TitanAgent` for real model-backed decisions.

## Run routed supervision

Run the capability router and dead-letter reaper alongside workers for the code, research, ops, and general streams:

```bash
python run_supervisor.py
```

The router consumes `titan:tasks:incoming`, records state in `titan:task_state:<correlation_id>`, and publishes assignments to capability-specific streams. Configure a gateway or other dispatcher to publish incoming tasks to that stream when using routed supervision.

## Recovery and sandboxing

All authoritative task transitions flow through Redis Streams with `XADD`, `XREADGROUP`, and `XACK`. `DeadLetterReaper` uses `XAUTOCLAIM` to recover stalled entries, stores explicit attempt counts, schedules exponential backoff with jitter in `titan:retry_schedule`, and atomically pops due retries with Lua. Exhausted retries are preserved in `titan:dlq` and escalated through `titan:escalations`.

Workers must be idempotent because recovery provides at-least-once delivery. Set `min_idle_ms` above the worst-case worker step timeout, and use `correlation_id` as an idempotency key for irreversible side effects.

The default Python tool uses an isolated interpreter and rejects common forbidden imports, dangerous calls, and dunder access. The AST gate is a first line of defense, not a complete security boundary. For untrusted third-party code or autonomous self-modification, replace `run_safe_python` with an ephemeral rootless container using no network, a read-only filesystem, and strict CPU and memory limits.
