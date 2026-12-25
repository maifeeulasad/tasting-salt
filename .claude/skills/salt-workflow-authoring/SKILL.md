---
name: salt-workflow-authoring
description: Create, edit, and troubleshoot tasting-salt Collection and Workflow YAML. Use when generating or changing .api.yaml or .wf.yaml files, or fixing errors from salt validate.
---

# Author Salt workflows

Create Salt YAML that matches the repository's actual schema and can be validated locally. Treat validation and execution as different operations: `validate` does not send HTTP requests, while `run` may.

## Workflow

1. Clarify the requested behavior, inputs, target environment, and whether the user wants a Collection or a DAG Workflow. Use `kind: Collection` for a list of related requests; use `kind: Workflow` when steps need dependencies, branching, loops, scripts, or other orchestration.
2. Inspect the closest existing example before drafting:
   - `examples/hello.api.yaml` for a Collection.
   - `examples/signup_e2e.wf.yaml` for a basic request/script/assert Workflow.
   - `examples/data_driven.wf.yaml` for loops and input data.
   - `examples/tests/` for branch, parallel, delay, polling, checkpoint, webhook, and sub-workflow patterns.
3. Confirm field names and supported values against `crates/model/src/workflow.rs`, `crates/model/src/collection.rs`, and `crates/model/src/http.rs` when an example does not cover the requested feature. Do not invent YAML keys or Rhai helpers.
4. Make the smallest focused YAML change. Preserve existing step IDs and references unless the requested behavior requires changing them.
5. Validate the file with:

   ```bash
   cargo run -p salt-cli -- validate path/to/file.wf.yaml
   ```

   Validate `.api.yaml` files the same way. Resolve all reported errors and validate again. Do not use `run` unless the user explicitly requests execution.

## Workflow authoring rules

- Start a Workflow with `api_version: salt/v1`, `kind: Workflow`, `id`, `name`, and `steps`. Use `version: 1` when specifying a version. Add `inputs`, `environments`, `edges`, and `outputs` only as needed.
- Give every step a unique, descriptive `id`. Add explicit `edges` for dependencies; ensure each `from` and `to` refers to a real step. A branch's `then_step`/`else_step` destinations and guarded edges must agree with the intended paths. Check that the graph has no cycles.
- A request step nests its `RequestSpec` under `request`. Keep request IDs unique and use supported HTTP methods, body types, and assertion forms from the model and examples.
- Use templates such as `{{ env.base_url }}` and `{{ inputs.email }}` for environment values and user-provided inputs. Reference earlier results with `steps.<step_id>.response...`; inside loops use `loop_ctx.item`. Follow existing examples for exact expression syntax.
- Rhai scripts and expressions run in a sandbox. Keep scripts limited to the requested computation; do not assume they can perform filesystem or network I/O.
- Keep loops bounded with `max_iterations`, polling bounded with `timeout_ms`, and parallelism/step failure behavior explicit when relevant. Do not add retries or long waits without a user requirement.
- Add assertions that test the requested outcome, using supported forms such as `status`, `header`, `jsonpath`, `latency_ms`, or `expr`. Prefer specific response assertions over an unconditional success assertion.
- Do not put credentials or real secrets in YAML. Use the repository's documented input/environment mechanisms and inspect the current secret-reference behavior before adding one.
- Prefer public, non-mutating endpoints in examples. Never execute a newly authored workflow against a live service without explicit authorization.

## Minimal Workflow shape

Use this only as a starting point; adapt fields to the user's request and verify them with the repository examples.

```yaml
api_version: salt/v1
kind: Workflow
id: example_workflow
name: Example workflow
version: 1
inputs:
  - name: resource_id
    required: true
environments:
  default:
    base_url: https://example.invalid
steps:
  - id: get_resource
    type: request
    request:
      id: req_get_resource
      method: GET
      url: "{{ env.base_url }}/resources/{{ inputs.resource_id }}"
      assertions:
        - status: 200
edges: []
```

Report the file changed and the validation result. Mention any assumptions about the API or behavior that could not be verified from repository examples or schema.
