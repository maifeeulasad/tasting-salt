/**
 * Typed client bridging `salt-server` REST/SSE endpoints and Tauri desktop IPC.
 */

export interface TriggerRunResponse {
  run_id: string;
  status: 'pending' | 'running' | 'succeeded' | 'failed' | 'canceled';
}

export interface AssertionOutcome {
  description: string;
  passed: boolean;
  message?: string | null;
}

export interface StepResult {
  step_id: string;
  passed: boolean;
  attempts: number;
  duration_ms: number;
  output: unknown;
  assertions: AssertionOutcome[];
  error?: string | null;
}

export interface RunResult {
  run_id: string;
  target_name: string;
  status: 'pending' | 'running' | 'succeeded' | 'failed' | 'canceled';
  duration_ms: number;
  steps: StepResult[];
  outputs: Record<string, unknown>;
}

interface TauriInternals {
  invoke<T>(cmd: string, args?: Record<string, unknown>): Promise<T>;
}

function getTauri(): TauriInternals | null {
  if (typeof window === 'undefined') return null;
  const w = window as unknown as { __TAURI_INTERNALS__?: TauriInternals };
  return w.__TAURI_INTERNALS__ ?? null;
}

export function isDesktopRuntime(): boolean {
  return getTauri() !== null;
}

export async function validateYaml(yaml: string): Promise<string[]> {
  const tauri = getTauri();
  if (tauri) {
    return tauri.invoke<string[]>('validate_yaml', { yaml });
  }
  // In server mode, a dry-run validation can be done client-side or via workflow endpoint.
  if (!yaml.trim()) {
    throw new Error('YAML cannot be empty');
  }
  return [];
}

export async function triggerRun(
  serverUrl: string,
  workspace: string,
  yaml: string,
  apiKey?: string,
): Promise<TriggerRunResponse | RunResult> {
  const tauri = getTauri();
  if (tauri) {
    return tauri.invoke<RunResult>('run_yaml', { yaml, envName: null, inputs: {} });
  }

  const headers: Record<string, string> = {
    'Content-Type': 'application/json',
  };
  if (apiKey) {
    headers['Authorization'] = `Bearer ${apiKey}`;
  }

  const res = await fetch(`${serverUrl.replace(/\/$/, '')}/api/v1/workspaces/${workspace}/runs`, {
    method: 'POST',
    headers,
    body: JSON.stringify({ yaml }),
  });
  if (!res.ok) {
    const errText = await res.text();
    throw new Error(`HTTP ${res.status}: ${errText}`);
  }
  return res.json() as Promise<TriggerRunResponse>;
}

export async function fetchRunResult(
  serverUrl: string,
  workspace: string,
  runId: string,
  apiKey?: string,
): Promise<RunResult> {
  const headers: Record<string, string> = {};
  if (apiKey) {
    headers['Authorization'] = `Bearer ${apiKey}`;
  }
  const res = await fetch(
    `${serverUrl.replace(/\/$/, '')}/api/v1/workspaces/${workspace}/runs/${runId}`,
    { headers },
  );
  if (!res.ok) {
    throw new Error(`HTTP ${res.status}: ${await res.text()}`);
  }
  return res.json() as Promise<RunResult>;
}

export interface RunEventRecord {
  event: string;
  step_id?: string;
  duration_ms?: number;
  status?: string;
  error?: string;
  timestamp?: string;
}

export function subscribeRunEvents(
  serverUrl: string,
  runId: string,
  onEvent: (ev: RunEventRecord) => void,
): () => void {
  if (typeof EventSource === 'undefined') {
    return () => {};
  }
  const url = `${serverUrl.replace(/\/$/, '')}/api/v1/runs/${runId}/events`;
  const source = new EventSource(url);
  source.onmessage = (msg) => {
    try {
      const parsed = JSON.parse(msg.data) as RunEventRecord;
      onEvent(parsed);
      if (parsed.event === 'run_completed') {
        source.close();
      }
    } catch {
      // ignore malformed SSE chunk
    }
  };
  source.onerror = () => {
    source.close();
  };
  return () => source.close();
}

export async function importOpenapiSpec(
  serverUrl: string,
  workspace: string,
  spec: string,
  apiKey?: string,
): Promise<string> {
  const tauri = getTauri();
  if (tauri) {
    return tauri.invoke<string>('import_openapi', { spec });
  }
  const headers: Record<string, string> = { 'Content-Type': 'application/json' };
  if (apiKey) headers['Authorization'] = `Bearer ${apiKey}`;

  const res = await fetch(
    `${serverUrl.replace(/\/$/, '')}/api/v1/workspaces/${workspace}/collections/import/openapi`,
    { method: 'POST', headers, body: JSON.stringify({ spec }) },
  );
  if (!res.ok) {
    throw new Error(`HTTP ${res.status}: ${await res.text()}`);
  }
  const col = await res.json();
  return JSON.stringify(col, null, 2);
}

export async function exportOpenapiSpec(
  serverUrl: string,
  workspace: string,
  yamlOrName: string,
  json = false,
  apiKey?: string,
): Promise<string> {
  const tauri = getTauri();
  if (tauri) {
    return tauri.invoke<string>('export_openapi', { yaml: yamlOrName, json });
  }
  const headers: Record<string, string> = {};
  if (apiKey) headers['Authorization'] = `Bearer ${apiKey}`;

  const res = await fetch(
    `${serverUrl.replace(/\/$/, '')}/api/v1/workspaces/${workspace}/collections/${encodeURIComponent(yamlOrName)}/export/openapi`,
    { headers },
  );
  if (!res.ok) {
    throw new Error(`HTTP ${res.status}: ${await res.text()}`);
  }
  const val = await res.json();
  return JSON.stringify(val, null, 2);
}
