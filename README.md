# tasting-salt (`salt`)

A fast, git-native API testing and lightweight workflow orchestration engine built in Rust.

## Features

- **Zero-drift core**: Identical execution semantics across local CLI, CI/CD, and hosted runners.
- **Git-native YAML (`salt/v1`)**: Author both **Collections** (`.api.yaml`) and DAG **Workflows** (`.wf.yaml`).
- **Compiler-style workflow pipeline**: `YAML -> AST -> Validate -> WorkflowIR (topological sort + cycle detection) -> ExecutionPlan -> Executor`.
- **Sandboxed Rhai scripting**: Operation-budgeted expressions (`{{ env.base_url }}/users`) and pre/post/script blocks.
- **Structured assertions**: Status, headers, JSONPath (`$.user.id`), latency bounds, and Rhai expressions.
- **Security by design**: `SecretString` redaction and `SsrfPolicyEnforcer` (`--strict-ssrf`).
- **Event sourcing**: Append-only `RunEvent` stream with deterministic `RunState::fold`.

## Quickstart

```bash
# Validate a collection or workflow without sending HTTP requests
cargo run -p salt-cli -- validate examples/hello.api.yaml
cargo run -p salt-cli -- validate examples/signup_e2e.wf.yaml

# Run a collection or workflow
cargo run -p salt-cli -- run examples/hello.api.yaml --verbose
cargo run -p salt-cli -- run examples/signup_e2e.wf.yaml --inputs '{"email":"bob@example.com"}' --json
```

## Workspace Crates

See [docs/architecture.md](docs/architecture.md) for the full system design and crate dependency graph.

- `salt-error` — Structured error codes (`TS-1000`–`TS-1899`) and CLI exit codes (`0`–`5`).
- `salt-model` — Pure domain models, workflow AST, `RunEvent`, `RunState::fold`, `SecretString`.
- `salt-expr` — `ScriptEngine` trait and sandboxed `RhaiEngine` with AST caching.
- `salt-core` — `HttpExecutor` (`ReqwestExecutor`, `MockHttpExecutor`), `PolicyEnforcer`, `SecretStore`, `AssertionEvaluator`.
- `salt-workflow` — Pure AST validator, topological IR compiler, and `ExecutionPlan` builder.
- `salt-executor` — DAG `WorkflowExecutor` (Request, Script, Branch, Loop, Parallel, Delay, WaitFor, Assert) and `EventSink`s.
- `salt-storage` — `Storage` trait (`FsStorage`, `InMemoryStorage`).
- `salt-runner` — Unified Collection + Workflow `Runner` facade.
- `salt-cli` — `salt` CLI binary.

## Testing

```bash
cargo test --workspace
```
