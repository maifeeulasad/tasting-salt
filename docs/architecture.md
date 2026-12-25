# Tasting Salt (`salt`) — System Architecture

Tasting Salt is a Rust-based API testing and lightweight workflow orchestration engine designed for **zero behavior drift** between local CLI execution, CI/CD pipelines, and cloud/server deployments.

## 1. Core Architectural Principles

1. **Trait-Based OOP & Dependency Injection**:
   All side effects sit behind traits (`HttpExecutor`, `Storage`, `ScriptEngine`, `SecretStore`, `EventSink`, `PolicyEnforcer`, `AssertionEvaluator`). Components accept generics (`<H: HttpExecutor>`) for zero-cost static dispatch or `Arc<dyn Trait>` for runtime composition.
2. **Pure Domain & Compiler Crates**:
   `salt-model` and `salt-workflow` contain **zero I/O** and **zero async runtime (`tokio`)** dependencies. All validation, topological sorting, and IR lowering happen as pure functions before a single HTTP request is sent.
3. **Compiler-Style Workflow Pipeline**:
   ```text
   YAML (apiVersion: salt/v1)
     │ parse
     ▼
   Workflow (AST)
     │ validate (diagnostics, cycle detection, unreachable steps, ref checks)
     ▼
   WorkflowIr (topologically sorted DAG, compiled metadata)
     │ plan
     ▼
   ExecutionPlan (per-run resolved inputs & environment)
     │ execute
     ▼
   WorkflowExecutor ──▶ EventSink (RunEvent stream)
   ```
4. **Event Sourcing & Deterministic Replay**:
   Every execution emits ordered `RunEvent`s (`RunStarted`, `StepStarted`, `StepCompleted`, `StepFailed`, `RunCompleted`). `RunState::fold(&[RunEvent])` reconstructs run state deterministically.
5. **Security by Default**:
   - Sandboxed **Rhai** expressions/scripts with operation and depth budgets (no filesystem/network access).
   - `SecretString` redacts values in `Debug`/`Display` and at `EventSink` boundaries.
   - `PolicyEnforcer` (`SsrfPolicyEnforcer`) blocks loopback, RFC1918, link-local, and cloud metadata IPs in hosted/strict mode.
   - Pluggable `SecretStore` backends: `EnvSecretStore`, `FileSecretStore` (dotenv-style), and `PrefixedSecretStore` that dispatches `env:`/`vault:` refs to registered backends.
6. **Scheduling**:
   `salt-scheduler` accepts both a fixed `interval_secs` tick and standard cron expressions (via the `cron` crate). Invalid expressions are rejected at `add_schedule` time, before any run is enqueued.
7. **Studio UI**:
   `ui/` is an Astro + React + Ant Design app. `SaltStudio` hosts a `WorkflowCanvas` component that parses `salt/v1` Workflow YAML client-side (`yaml` package), lays out the DAG by longest-path layering, and lets users drag nodes, edit step id/type, and add or remove steps and edges. `serializeWorkflow` round-trips edits back to YAML while preserving every per-step field the visual editor does not expose.

## 2. Crate Dependency Graph (Strictly Acyclic)

```mermaid
graph TD
    classDef binary fill:#fde68a,stroke:#a16207,color:#000
    classDef pure fill:#bbf7d0,stroke:#166534,color:#000
    classDef io fill:#bfdbfe,stroke:#1e40af,color:#000

    cli[salt-cli]:::binary
    server[salt-server]:::binary
    worker[salt-worker]:::binary
    scheduler[salt-scheduler]:::binary

    runner[salt-runner]:::io
    executor[salt-executor]:::io
    core[salt-core]:::io
    storage[salt-storage]:::io

    workflow[salt-workflow]:::pure
    expr[salt-expr]:::pure
    model[salt-model]:::pure
    error[salt-error]:::pure

    cli --> runner
    server --> runner
    worker --> runner
    scheduler --> worker

    runner --> executor
    runner --> storage
    executor --> workflow
    executor --> core
    workflow --> expr
    core --> expr
    storage --> model
    expr --> error
    model --> error
```

Legend — **green** = pure (no I/O, no `tokio`); **blue** = I/O-capable library crates; **yellow** = binaries. The strict lower layer (`error → model → expr → {core, workflow}`) stays `tokio`-free, so validation and IR lowering happen before any HTTP call.

Text version of the same graph for environments without a mermaid renderer:

```text
salt-cli (binary: `salt`)
 └── salt-runner (unified Collection + Workflow facade)
      ├── salt-storage (Storage trait: FsStorage, InMemoryStorage, PostgresStorage)
      ├── salt-executor (DAG WorkflowExecutor + EventSink)
      │    ├── salt-workflow (pure AST -> IR -> ExecutionPlan compiler)
      │    ├── salt-core (HttpExecutor, PolicyEnforcer, SecretStore, Assertions)
      │    └── salt-expr (ScriptEngine trait + sandboxed RhaiEngine)
      └── salt-model (pure domain types, RunEvent, RunState::fold, SecretString)
           └── salt-error (SaltError, ErrorCode TS-1000..TS-1800, ExitCode)
```

## 3. Error & Exit Code Contract

| Code Range | Category | CLI Exit Code |
| :--- | :--- | :---: |
| `TS-1000`–`TS-1099` | Config / YAML Parse / Schema | `2` |
| `TS-1100`–`TS-1199` | Workflow Validation / Cycle / IR | `2` |
| `TS-1200`–`TS-1299` | Expression / Rhai Script | `2` |
| `TS-1300`–`TS-1399` | HTTP / Network / Timeout | `3` |
| `TS-1400`–`TS-1499` | Assertion Failure | `1` |
| `TS-1500`–`TS-1599` | Secret Resolution | `4` |
| `TS-1600`–`TS-1699` | Policy / SSRF Violation | `3` |
| `TS-1700`–`TS-1799` | Storage I/O | `5` |
| `TS-1800`–`TS-1899` | Internal / Unexpected | `5` |
