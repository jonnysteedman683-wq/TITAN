# TITAN

TITAN is a decoupled, event-driven multi-agent framework built around persistent Redis Streams event ledgers, authenticated Redis Pub/Sub telemetry, a WebSocket client gateway, constitutional guardrails, and AST-validated sandboxed tool execution.

## Architecture

| Layer | Default | Purpose |
| --- | --- | --- |
| Task and event ledger | Redis Streams + consumer groups | Durable append-only tasks, results, acknowledgements, and recovery |
| Live telemetry | Authenticated Redis Pub/Sub | Heartbeats and agent events without a separate telemetry socket |
| Governance | SOUL.md constitutional loader | Immutable identity, safety boundaries, and operating policy |
| Tool execution | AST static gate + async subprocess | Reject forbidden imports, calls, and dunder access before execution |
| Memory | Short-term history + persistent ledger | Replay exact tool calls and state transitions |

## Repository layout

```text
SOUL.md                 Constitutional identity, boundaries, and policy
pyproject.toml          Package metadata, dependencies, and console script
.github/workflows/ci.yml GitHub Actions Redis 7.4 test workflow
Dockerfile              Non-root container image
docker-compose.yml      Hardened local Redis, gateway, supervisor, sandbox, and workers
.env.example            Secret and provider placeholders; copy to .env
run_cluster.py          Local multi-worker entrypoint
run_gateway.py          Container gateway entrypoint
run_sandbox.py          Internal Docker sandbox runner entrypoint
run_supervisor.py       Capability router and dead-letter reaper entrypoint
run_worker.py           Container worker entrypoint
deploy/                 Production deployment overrides and guidance
docs/                   Schema, security, and recovery runbooks
scripts/                Backup and restore staging tools
titan/
  envelopes.py          Canonical EventEnvelope, TaskSpec, and EventType schemas
  bus.py                Redis Streams ledger and Redis Pub/Sub telemetry
  checkpoints.py        Durable agent history and tool-intent checkpoints
  retry.py              Shared retry policy and durable retry scheduling
  governance.py         SOUL.md loader and AST safety validator
  identity.py           Unique consumer identities for scaled processes
  scaling.py            Consumer-lag-aware worker scaling controller
  llm.py                Gemini, OpenAI-compatible, and fallback providers
  observability.py      OpenTelemetry traces, metrics, and structured logs
  cli.py                Command-line task, telemetry, status, and DLQ client
  tools.py              Async ToolRegistry and sandboxed executor
  agent.py              Autonomous Plan -> Act -> Observe worker loop
  orchestrator.py       Capability router, task state, and result supervisor
  reaper.py             XAUTOCLAIM recovery, retry backoff, DLQ, and escalation
  gateway.py            Authenticated FastAPI HTTP and WebSocket bridge
  sandbox.py            Authenticated internal Docker sandbox runner API
  run_cluster.py        Package cluster runner
tests/                  Focused unit, security, and async flow tests
```

## Install and test

Python 3.11 or newer is required.

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -e '.[test]'
pytest
```

## Redis integration tests

Install the development extras and point `TEST_REDIS_URL` at an isolated Redis database 15:

```bash
pip install -e '.[dev]'
TEST_REDIS_URL='redis://127.0.0.1:6379/15' pytest -v tests/test_titan_integration.py
```

The fixture refuses any URL that does not identify DB 15 and flushes only that database between tests. Use a disposable Redis instance when running the suite.

## CLI client

Install the package to expose the `titan` console script, then set the gateway token:

```bash
export TITAN_API_TOKEN='replace-with-a-local-token'
titan submit "Write a Python script to validate webhook HMAC signatures"
titan status <correlation_id>
titan watch
titan dlq --count 10
titan replay <entry_id>
```

The CLI defaults to `http://127.0.0.1:8080`; override it with `--url` or `TITAN_GATEWAY_URL`. Telemetry watching uses the Bearer authorization header rather than placing the token in the WebSocket URL.

`TITAN_API_TOKEN` remains a master token with all scopes. For scoped access, set `TITAN_SCOPED_TOKENS` to a JSON object mapping tokens to scope lists. Available scopes are `tasks:submit`, `tasks:read`, `telemetry:read`, `metrics:read`, `dlq:read`, and `dlq:replay`; insufficient scopes receive `403`, and WebSocket query tokens are rejected.

Task submission accepts an `allowed_tools` list to restrict tools for that task. Tools registered with `requires_approval` also require their name in trusted task metadata's `approved_tools` list; external task submission cannot grant that approval.

## Continuous integration

`.github/workflows/ci.yml` runs the full pytest suite on pushes to `main` and pull requests against a Redis 7.4 service container. The integration fixture continues to require and flush only DB 15.

## Observability

The gateway exposes `/health`, `/ready` (requiring `tasks:read`), and `/metrics` (requiring `metrics:read`). Metrics are returned as JSON snapshots from OpenTelemetry instruments, including task/LLM outcomes, latency, consumer lag, retries, and DLQ depth. Spans include the task `correlation_id`, and entrypoints emit structured JSON logs.

DLQ replay writes a durable `task.replayed` event to `titan:audit`. Replay publication and audit publication are idempotent, so a retry after a Redis failure does not duplicate either record.

## Run a local cluster

Start Redis, set a local gateway token, and run:

```bash
export TITAN_API_TOKEN='replace-with-a-local-token'
python -m titan.run_cluster --workers 2
```

The gateway listens on `127.0.0.1:8000` by default. Submit a task with:

```bash
curl -X POST http://127.0.0.1:8000/tasks \
  -H "Authorization: Bearer ${TITAN_API_TOKEN}" \
  -H 'Content-Type: application/json' \
  -d '{"goal":"Solve a problem"}'
```

The response contains the task `correlation_id` and Redis stream entry ID. Live agent telemetry is available at `ws://127.0.0.1:8000/ws/telemetry` with the same Bearer token; send `ping` to receive `pong`.

`LocalEchoLLM` is included only as a deterministic local smoke-test provider. Container workers use `build_llm_provider()` for Gemini or OpenAI-compatible endpoints.

## Run routed supervision

Run the capability router and dead-letter reaper alongside workers for the code, research, ops, and general streams:

```bash
python run_supervisor.py
```

The router consumes `titan:tasks:incoming`, records state in `titan:task_state:<correlation_id>`, and publishes assignments to capability-specific streams.

Routes support explicit `routing_key` values, capability lists, custom classifiers, and deterministic regex fallback. Assignments and task state include `route_version`; explicit capabilities that match no route fall back to `general`.

`TitanOrchestrator.delegate_task` emits a `task.delegated` event to another capability stream. Delegation creates a child `run_id` and records `parent_run_id`, preventing parent and child result IDs from colliding. Consumer names include a hostname and unique suffix so scaled processes do not share a consumer identity.

`ScalingController` reads Redis consumer-group lag and computes bounded worker counts through a resize callback. Use it with your deployment’s worker resize mechanism; it does not require a separate metrics database.

## Production deployment and recovery

Production deployment overrides, schema compatibility rules, security checks, backup tooling, and staged rollout instructions are documented in [deploy/README.md](deploy/README.md), [docs/event-schema.md](docs/event-schema.md), [docs/production-readiness.md](docs/production-readiness.md), and [docs/disaster-recovery.md](docs/disaster-recovery.md).

## Hardened Docker Compose

Copy `.env.example` to `.env` and replace every placeholder with a strong secret. Keep `.env` untracked; it is excluded by `.gitignore` and `.dockerignore`.

```bash
cp .env.example .env
docker compose up --build -d
```

The Compose configuration provides:

- Redis with AOF persistence and `--requirepass`, with no host port published.
- A gateway published only at `127.0.0.1:8080:8080`, with Bearer auth on REST and WebSocket routes.
- An `internal: true` `titan_internal` network and a separate `titan_edge` network for outbound LLM access.
- Redis Pub/Sub telemetry over the authenticated Redis connection; no ZeroMQ listener or host port.

Submit a routed task over loopback:

```bash
curl -X POST http://127.0.0.1:8080/tasks \
  -H "Authorization: Bearer ${TITAN_API_TOKEN}" \
  -H 'Content-Type: application/json' \
  -d '{"goal":"Write a Python script that computes the first 10 Fibonacci numbers"}'
```

## Task status and DLQ operations

All gateway administration routes require the same Bearer token. Poll a task, inspect the DLQ, or replay a replayable entry with:

```bash
curl "http://127.0.0.1:8080/tasks/${CORRELATION_ID}" \
  -H "Authorization: Bearer ${TITAN_API_TOKEN}"

curl "http://127.0.0.1:8080/dlq?count=20" \
  -H "Authorization: Bearer ${TITAN_API_TOKEN}"

curl -X POST "http://127.0.0.1:8080/dlq/replay/<entry_id>" \
  -H "Authorization: Bearer ${TITAN_API_TOKEN}"
```

Replay resets `titan:retries:<correlation_id>`, assigns a fresh run and event ID, clears the attempt counter, republishes the original envelope to the gateway's dispatch stream, and removes the DLQ entry only after a successful publish.

## Recovery and sandboxing

All authoritative task transitions flow through Redis Streams with `XADD`, `XREADGROUP`, and `XACK`. `DeadLetterReaper` uses `XAUTOCLAIM` to recover stalled entries, schedules exponential backoff with jitter in `titan:retry_schedule`, and removes a due retry only after its republish and state update succeed. Exhausted retries are preserved in `titan:dlq` and escalated through `titan:escalations`.

Consumers acknowledge entries only after durable result or state publishing. Assignment, result, and escalation events use deterministic derived IDs with atomic publish-once deduplication; malformed entries are preserved in the DLQ, and DLQ replay assigns a fresh run and event ID. Stream-event deduplication does not make external tool side effects exactly-once.

Workers persist history and tool intent in `titan:checkpoint:<correlation_id>`. A stable `run_id` connects delivery attempts while attempt-specific event IDs prevent retry suppression. Completed steps resume without repeating tools; an interrupted tool intent is escalated for reconciliation instead of being executed blindly again.

Workers must be idempotent because recovery provides at-least-once delivery. Set `min_idle_ms` above the worst-case worker step timeout, and use `correlation_id` as an idempotency key for irreversible side effects.

The default Python tool validates its argument schema and executes code against a strict AST allowlist for imports, builtins, and methods. The Docker backend is the default and runs with no network, a read-only filesystem, dropped capabilities, `no-new-privileges`, Docker's default seccomp profile, an unprivileged user, and CPU, memory, and PID limits. Use a dedicated sandbox runner for untrusted third-party code.

The AST allowlist is defence in depth, not an isolation boundary: CPython has too many indirect paths to builtins for a static check to be complete. Untrusted code must run in the Docker backend.

Set `TITAN_PYTHON_SANDBOX=subprocess` only for local smoke tests outside the Compose deployment. It runs code on the host as the service account, so it also requires `TITAN_ALLOW_UNSAFE_SUBPROCESS_SANDBOX=1`. Compose runs a dedicated `sandbox` service with the Docker socket mounted only in that internal-only service. Workers call it over authenticated HTTP using `TITAN_SANDBOX_RUNNER_URL` and `TITAN_SANDBOX_TOKEN`; they do not receive the Docker socket. Keep the sandbox service off `titan_edge` and do not publish its port. The sandbox service runs as root with the Docker socket mounted, which is equivalent to root on the host; anyone holding `TITAN_SANDBOX_TOKEN` can start containers. For hostile workloads, put it on a rootless Docker daemon or a gVisor (`runsc`) runtime.
