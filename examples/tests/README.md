# Example validation suite

These YAML files are small, self-contained workflows that exercise every
`StepKind` variant (`request`, `script`, `branch`, `loop`, `parallel`,
`delay`, `wait_for`, `assert`, `checkpoint`, `sub_workflow`, `webhook`).
They are used as smoke tests by the `examples` GitHub Actions workflow,
which runs `salt validate` on every file under `examples/**/*.{yaml,yml}`
on each push and pull request.

To run the same validation locally:

```bash
cargo run -p salt-cli -- validate examples/tests/branch_parallel.wf.yaml
```

Or lint the whole directory:

```bash
for f in examples/**/*.yaml; do
  cargo run -q -p salt-cli -- validate "$f"
done
```

Each file is designed to validate without any network access — the
runtime HTTP calls would only fire if you add `run` instead of
`validate`, and the public `httpbin.org` endpoints they target are safe
for live execution.
