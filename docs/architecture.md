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

## 2. Crate Dependency Graph (Strictly Acyclic)

```text
salt-cli (binary: `salt`)
 └── salt-runner (unified Collection + Workflow facade)
      ├── salt-storage (Storage trait: FsStorage, InMemoryStorage)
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
