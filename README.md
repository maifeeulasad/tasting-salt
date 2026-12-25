# tasting-salt (`salt`)

A fast, git-native API testing and lightweight workflow orchestration engine built in Rust.

## Features

- **Zero-drift core**: Identical execution semantics across local CLI, CI/CD, and hosted runners.
- **Git-native YAML (`salt/v1`)**: Author both **Collections** (`.api.yaml`) and DAG **Workflows** (`.wf.yaml`).
- **Compiler-style workflow pipeline**: `YAML -> AST -> Validate -> WorkflowIR (topological sort + cycle detection) -> ExecutionPlan -> Executor`.
- **Sandboxed Rhai scripting**: Operation-budgeted expressions (`{{ env.base_url }}/users`) and pre/post/script blocks.
- **Structured assertions**: Status, headers, JSONPath (`$.user.id`), latency bounds, and Rhai expressions.
- **Security by design**: `SecretString` redaction, `SsrfPolicyEnforcer` (`--strict-ssrf`), and pluggable `SecretStore` backends (`EnvSecretStore`, `FileSecretStore` dotenv, `PrefixedSecretStore` for `vault:`/`env:` refs).
- **Event sourcing**: Append-only `RunEvent` stream with deterministic `RunState::fold`.
- **Scheduler**: Interval and standard cron expressions via `ScheduleSpec { interval_secs | cron }`.
- **Studio UI**: Astro + React + Ant Design studio with a draggable SVG **WorkflowCanvas** — parses workflow YAML, auto-lays-out the DAG, edits step/edge properties, and round-trips losslessly back to YAML.

## Quickstart

```bash
# Validate a collection or workflow without sending HTTP requests
cargo run -p salt-cli -- validate examples/hello.api.yaml
cargo run -p salt-cli -- validate examples/signup_e2e.wf.yaml

# Run a collection or workflow
cargo run -p salt-cli -- run examples/hello.api.yaml --verbose
cargo run -p salt-cli -- run examples/signup_e2e.wf.yaml --inputs '{"email":"bob@example.com"}' --junit report.xml --json

# Replay a recorded run offline without network access
cargo run -p salt-cli -- replay examples/hello.api.yaml .salt/local/runs/<run_id>.json

# Start the cloud HTTP + SSE server
cargo run -p salt-server
```

### Docker

Three images are published from `main` on each push to both **GHCR** and
**Docker Hub** (when `DOCKERHUB_TOKEN` is set on the repo), tagged with
`latest`, the commit SHA, and any semver tag:

| Image | Dockerfile | Entrypoint |
| ----- | ---------- | ---------- |
| `ghcr.io/maifeeulasad/tasting-salt/salt` | [deploy/cli.Dockerfile](deploy/cli.Dockerfile) | `salt` CLI |
| `ghcr.io/maifeeulasad/tasting-salt/salt-server` | [deploy/server.Dockerfile](deploy/server.Dockerfile) | Axum HTTP + SSE server |
| `ghcr.io/maifeeulasad/tasting-salt/salt-worker` | [deploy/worker.Dockerfile](deploy/worker.Dockerfile) | Queue consumer |

Run the CLI directly against YAML on your machine:

```bash
docker run --rm -v "$PWD:/work" \
  ghcr.io/maifeeulasad/tasting-salt/salt:latest \
  validate examples/hello.api.yaml

docker run --rm -v "$PWD:/work" \
  ghcr.io/maifeeulasad/tasting-salt/salt:latest \
  run examples/signup_e2e.wf.yaml --json
```

Or spin the full stack (server + Postgres + Redis) with Docker Compose:

```bash
docker compose -f deploy/docker-compose.yml up --build
# server is now on http://localhost:8080
```

The CI workflow (`.github/workflows/docker.yml`) builds all three
images in a matrix, pushes them to GHCR and Docker Hub, and then runs
`salt validate` on every file under `examples/**` using the freshly
published CLI image as a post-publish smoke test.

### Studio UI (Astro + React)

```bash
cd ui
pnpm install
pnpm dev     # local dev server with hot reload
pnpm build   # static build consumed by salt-server and the Tauri desktop shell
```

The Studio exposes a **Canvas** tab backed by `WorkflowCanvas`: drop in workflow
YAML, drag nodes around, click to edit a step's id/type, add or remove steps
and edges, and click **Apply to YAML** to push edits back into the editor
(round-trip preserves every per-step field the visual editor does not display).

## Workspace Crates

See [docs/architecture.md](docs/architecture.md) for the full system design and crate dependency graph.

- `salt-error` — Structured error codes (`TS-1000`–`TS-1899`) and CLI exit codes (`0`–`5`).
- `salt-model` — Pure domain models, workflow AST, `RunEvent`, `RunState::fold`, `SecretString`.
- `salt-expr` — `ScriptEngine` trait and sandboxed `RhaiEngine` with AST caching.
- `salt-core` — `HttpExecutor` (`ReqwestExecutor`, `MockHttpExecutor`, `ReplayHttpExecutor`), `PolicyEnforcer` (SSRF + DNS check), `SecretStore` (`RedactingSecretStore`), `AssertionEvaluator`.
- `salt-workflow` — Pure AST validator, topological IR compiler, and `ExecutionPlan` builder.
- `salt-executor` — DAG `WorkflowExecutor` (Request, Script, Branch, Loop, Parallel, Delay, WaitFor, Assert, Checkpoint + resume, SubWorkflow, Webhook), `WebhookBus`, and `EventSink`s (`RedactingEventSink`).
- `salt-storage` — `Storage` trait (`FsStorage`, `InMemoryStorage`) and PostgreSQL schema migration (`crates/storage/migrations/0001_init.sql`).
- `salt-runner` — Unified Collection + Workflow `Runner` facade and JUnit XML reporter.
- `salt-server` — Axum HTTP + SSE + webhook server (`deploy/docker-compose.yml`).
- `salt-worker` — `RunQueue` trait (`InMemoryRunQueue` with idempotency) and stateless `Worker`.
- `salt-scheduler` — Interval **and cron** schedule dispatcher pushing due `RunJob`s to `RunQueue`.
- `salt-cli` — `salt` CLI binary (`run`, `replay`, `validate`).

## Testing

```bash
cargo test --workspace
```
