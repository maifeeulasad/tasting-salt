/**
 * Zero-dependency TypeScript SDK for programmatically authoring Tasting Salt (`salt/v1`)
 * Collections and Workflows with full IDE type safety.
 */

export type HttpMethod = 'GET' | 'POST' | 'PUT' | 'PATCH' | 'DELETE' | 'HEAD' | 'OPTIONS';

export type Assertion =
  | { status: number }
  | { header: string; equals: string }
  | { jsonpath: string; equals?: unknown; matches?: string; exists?: boolean }
  | { latency_ms: { lt?: number; gt?: number } }
  | { expr: string };

export type Body =
  | { type: 'none' }
  | { type: 'json'; value: unknown }
  | { type: 'form'; value: Record<string, string> }
  | { type: 'raw'; value: string };

export type OnError =
  | { policy: 'fail' }
  | { policy: 'continue' }
  | { policy: 'retry'; max: number; backoff_ms?: number }
  | { policy: 'goto'; target: string };

export interface RequestSpec {
  id: string;
  name?: string;
  method: HttpMethod;
  url: string;
  headers?: Record<string, string>;
  query?: Record<string, string>;
  body?: Body;
  timeout_ms?: number;
  pre_script?: string;
  post_script?: string;
  assertions?: Assertion[];
}

export interface WorkflowStep {
  id: string;
  name?: string;
  on_error?: OnError;
  type: 'request' | 'script' | 'branch' | 'loop' | 'parallel' | 'delay' | 'wait_for' | 'assert' | 'checkpoint' | 'webhook';
  [key: string]: unknown;
}

export interface WorkflowEdge {
  from: string;
  to: string;
  guard?: string;
}

/** Fluent builder for `salt/v1` Collections. */
export class CollectionBuilder {
  private readonly spec: {
    api_version: string;
    kind: 'Collection';
    name: string;
    base_url?: string;
    concurrency?: number;
    environments: Record<string, Record<string, unknown>>;
    requests: RequestSpec[];
  };

  constructor(name: string) {
    this.spec = {
      api_version: 'salt/v1',
      kind: 'Collection',
      name,
      environments: {},
      requests: [],
    };
  }

  baseUrl(url: string): this {
    this.spec.base_url = url;
    return this;
  }

  concurrency(limit: number): this {
    this.spec.concurrency = limit;
    return this;
  }

  env(name: string, vars: Record<string, unknown>): this {
    this.spec.environments[name] = vars;
    return this;
  }

  request(req: RequestSpec): this {
    this.spec.requests.push(req);
    return this;
  }

  build() {
    return structuredClone(this.spec);
  }

  toJSON(pretty = true): string {
    return JSON.stringify(this.spec, null, pretty ? 2 : 0);
  }
}

/** Fluent builder for `salt/v1` DAG Workflows. */
export class WorkflowBuilder {
  private readonly spec: {
    api_version: string;
    kind: 'Workflow';
    id: string;
    name: string;
    version: number;
    inputs: Array<{ name: string; required?: boolean; default?: unknown }>;
    environments: Record<string, Record<string, unknown>>;
    steps: WorkflowStep[];
    edges: WorkflowEdge[];
    outputs: Record<string, string>;
  };

  constructor(id: string, name: string, version = 1) {
    this.spec = {
      api_version: 'salt/v1',
      kind: 'Workflow',
      id,
      name,
      version,
      inputs: [],
      environments: {},
      steps: [],
      edges: [],
      outputs: {},
    };
  }

  input(name: string, opts: { required?: boolean; default?: unknown } = {}): this {
    this.spec.inputs.push({ name, ...opts });
    return this;
  }

  env(name: string, vars: Record<string, unknown>): this {
    this.spec.environments[name] = vars;
    return this;
  }

  step(step: WorkflowStep): this {
    this.spec.steps.push(step);
    return this;
  }

  edge(from: string, to: string, guard?: string): this {
    this.spec.edges.push(guard ? { from, to, guard } : { from, to });
    return this;
  }

  output(name: string, expr: string): this {
    this.spec.outputs[name] = expr;
    return this;
  }

  build() {
    return structuredClone(this.spec);
  }

  toJSON(pretty = true): string {
    return JSON.stringify(this.spec, null, pretty ? 2 : 0);
  }
}
