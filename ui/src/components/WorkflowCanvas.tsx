import React, { useMemo, useState, useRef, useCallback, useEffect } from 'react';
import { Alert, Button, Col, Divider, Input, List, Row, Select, Space, Tag, Typography } from 'antd';
import { DeleteOutlined, PlusOutlined } from '@ant-design/icons';
import { parse as parseYaml, stringify as stringifyYaml } from 'yaml';

const { Text } = Typography;

export interface WorkflowStepLite {
  id: string;
  type: string;
  raw: Record<string, unknown>;
}

export interface WorkflowEdgeLite {
  from: string;
  to: string;
  guard?: string;
}

export interface WorkflowGraph {
  kind: string;
  id?: string;
  name?: string;
  steps: WorkflowStepLite[];
  edges: WorkflowEdgeLite[];
  /** Original parsed document — preserved so round-trip keeps unrelated fields. */
  raw: Record<string, unknown>;
}

const STEP_TYPES = [
  'request',
  'script',
  'branch',
  'loop',
  'parallel',
  'delay',
  'wait_for',
  'assert',
  'subworkflow',
  'checkpoint',
  'webhook',
];

/**
 * Parses salt/v1 Workflow YAML into a lightweight graph usable by the canvas.
 * Returns `null` when the document is not a workflow (e.g. a Collection).
 */
export function parseWorkflowYaml(yaml: string): WorkflowGraph | null {
  const doc = parseYaml(yaml) as Record<string, unknown> | null;
  if (!doc || typeof doc !== 'object') return null;
  const kind = (doc.kind as string | undefined) ?? '';
  if (kind !== 'Workflow') return null;

  const rawSteps = Array.isArray(doc.steps) ? (doc.steps as Record<string, unknown>[]) : [];
  const steps: WorkflowStepLite[] = rawSteps.map((s, idx) => ({
    id: typeof s.id === 'string' ? s.id : `step_${idx}`,
    type: typeof s.type === 'string' ? s.type : 'request',
    raw: s,
  }));

  const rawEdges = Array.isArray(doc.edges) ? (doc.edges as Record<string, unknown>[]) : [];
  const edges: WorkflowEdgeLite[] = rawEdges
    .filter((e) => typeof e.from === 'string' && typeof e.to === 'string')
    .map((e) => ({
      from: e.from as string,
      to: e.to as string,
      guard: typeof e.guard === 'string' ? (e.guard as string) : undefined,
    }));

  return {
    kind,
    id: typeof doc.id === 'string' ? (doc.id as string) : undefined,
    name: typeof doc.name === 'string' ? (doc.name as string) : undefined,
    steps,
    edges,
    raw: doc,
  };
}

/**
 * Serializes a graph back to YAML, preserving unknown top-level fields and
 * per-step fields the editor does not expose.
 */
export function serializeWorkflow(graph: WorkflowGraph): string {
  const out: Record<string, unknown> = { ...graph.raw };
  out.steps = graph.steps.map((s) => ({
    ...s.raw,
    id: s.id,
    type: s.type,
  }));
  out.edges = graph.edges.map((e) => {
    const base: Record<string, unknown> = { from: e.from, to: e.to };
    if (e.guard !== undefined && e.guard !== '') base.guard = e.guard;
    return base;
  });
  return stringifyYaml(out);
}

/** Mermaid flowchart shape per step type. Mirrors Rust `salt_workflow::to_mermaid`. */
function mermaidShape(type: string): [string, string] {
  switch (type.toLowerCase()) {
    case 'request': return ['[', ']'];
    case 'script': return ['[/', '/]'];
    case 'branch': return ['{', '}'];
    case 'loop': return ['[[', ']]'];
    case 'parallel': return ['[(', ')]'];
    case 'delay': return ['((', '))'];
    case 'wait_for':
    case 'waitfor': return ['[\\', '\\]'];
    case 'assert': return ['{{', '}}'];
    case 'checkpoint': return ['>', ']'];
    case 'sub_workflow':
    case 'subworkflow': return ['[[', ']]'];
    case 'webhook': return ['[/', '\\]'];
    default: return ['[', ']'];
  }
}

function mermaidClass(type: string): string {
  const t = type.toLowerCase();
  if (t === 'request' || t === 'wait_for' || t === 'waitfor' || t === 'webhook') return 'request';
  if (t === 'script' || t === 'assert') return 'script';
  if (t === 'branch' || t === 'loop' || t === 'parallel') return 'control';
  return 'io';
}

function escapeMermaidLabel(s: string): string {
  return s.replace(/"/g, '&quot;').replace(/\n/g, ' ');
}

function mermaidNodeId(raw: string): string {
  let out = 's';
  for (const c of raw) {
    out += /[A-Za-z0-9_]/.test(c) ? c : '_';
  }
  return out;
}

/**
 * Converts a parsed workflow graph into a Mermaid `flowchart TD` document.
 * Mirrors Rust `salt_workflow::to_mermaid`. Unlike the earlier draft, this
 * version folds branch then_step/else_step into `hasIncoming` so branch-only
 * targets stay out of the `__start__` arrows — matching the `salt-workflow`
 * crate's new IR behavior (branches synthesized as predecessors).
 */
export function workflowToMermaid(graph: WorkflowGraph): string {
  const lines: string[] = ['flowchart TD'];
  if (graph.name) lines.push(`    %% workflow: ${graph.name}`);
  lines.push('    __start__([start])');
  lines.push('    __end__([end])');

  for (const step of graph.steps) {
    const [open, close] = mermaidShape(step.type);
    const label = `${step.id}\\n${step.type}`;
    lines.push(`    ${mermaidNodeId(step.id)}${open}"${escapeMermaidLabel(label)}"${close}`);
  }

  for (const edge of graph.edges) {
    const arrow = edge.guard && edge.guard.trim()
      ? `-- "${escapeMermaidLabel(edge.guard)}" -->`
      : '-->';
    lines.push(`    ${mermaidNodeId(edge.from)} ${arrow} ${mermaidNodeId(edge.to)}`);
  }

  // Synthesize branch then/else edges + fold into has_incoming so branch-only
  // targets (no explicit `edges:` entry) do not get `__start__` arrows.
  const hasIncoming = new Set(graph.edges.map((e) => e.to));
  const hasOutgoing = new Set(graph.edges.map((e) => e.from));
  for (const step of graph.steps) {
    if (step.type.toLowerCase() !== 'branch') continue;
    const rawThen = (step.raw as Record<string, unknown>).then_step;
    const rawElse = (step.raw as Record<string, unknown>).else_step;
    hasOutgoing.add(step.id);
    if (typeof rawThen === 'string') {
      if (!graph.edges.some((e) => e.from === step.id && e.to === rawThen)) {
        lines.push(`    ${mermaidNodeId(step.id)} -- "then" --> ${mermaidNodeId(rawThen)}`);
      }
      hasIncoming.add(rawThen);
    }
    if (typeof rawElse === 'string') {
      if (!graph.edges.some((e) => e.from === step.id && e.to === rawElse)) {
        lines.push(`    ${mermaidNodeId(step.id)} -- "else" --> ${mermaidNodeId(rawElse)}`);
      }
      hasIncoming.add(rawElse);
    }
  }

  for (const s of graph.steps) {
    if (!hasIncoming.has(s.id)) lines.push(`    __start__ --> ${mermaidNodeId(s.id)}`);
    if (!hasOutgoing.has(s.id)) lines.push(`    ${mermaidNodeId(s.id)} --> __end__`);
  }

  lines.push('');
  lines.push('    classDef request fill:#bfdbfe,stroke:#1e40af,color:#000');
  lines.push('    classDef script fill:#fde68a,stroke:#a16207,color:#000');
  lines.push('    classDef control fill:#fecaca,stroke:#991b1b,color:#000');
  lines.push('    classDef io fill:#bbf7d0,stroke:#166534,color:#000');
  for (const step of graph.steps) {
    lines.push(`    class ${mermaidNodeId(step.id)} ${mermaidClass(step.type)}`);
  }

  return lines.join('\n');
}

interface Position {
  x: number;
  y: number;
}

/**
 * Longest-path layering: each node sits at `max(predecessor_layer) + 1`.
 * Returns a Map<stepId, layerIndex>. Cycles fall back to layer 0 for the stuck node.
 */
function computeLayers(graph: WorkflowGraph): Map<string, number> {
  const predecessors = new Map<string, string[]>();
  graph.steps.forEach((s) => predecessors.set(s.id, []));
  graph.edges.forEach((e) => {
    predecessors.get(e.to)?.push(e.from);
  });

  const layer = new Map<string, number>();
  const stack = [...graph.steps];
  let guard = graph.steps.length * graph.steps.length + 1;
  while (stack.length && guard-- > 0) {
    const step = stack.shift()!;
    const preds = predecessors.get(step.id) ?? [];
    if (preds.length === 0) {
      layer.set(step.id, 0);
      continue;
    }
    const predLayers = preds.map((p) => layer.get(p));
    if (predLayers.some((l) => l === undefined)) {
      stack.push(step);
      continue;
    }
    layer.set(step.id, Math.max(...(predLayers as number[])) + 1);
  }
  graph.steps.forEach((s) => {
    if (!layer.has(s.id)) layer.set(s.id, 0);
  });
  return layer;
}

export function autoLayout(graph: WorkflowGraph, nodeWidth = 170, nodeHeight = 64, hgap = 80, vgap = 40): Map<string, Position> {
  const layers = computeLayers(graph);
  const byLayer = new Map<number, string[]>();
  for (const [id, l] of layers) {
    if (!byLayer.has(l)) byLayer.set(l, []);
    byLayer.get(l)!.push(id);
  }
  const positions = new Map<string, Position>();
  for (const [l, ids] of byLayer) {
    ids.forEach((id, idx) => {
      positions.set(id, {
        x: 20 + l * (nodeWidth + hgap),
        y: 20 + idx * (nodeHeight + vgap),
      });
    });
  }
  return positions;
}

const STEP_COLORS: Record<string, string> = {
  request: '#1677ff',
  script: '#722ed1',
  branch: '#faad14',
  loop: '#13c2c2',
  parallel: '#52c41a',
  delay: '#8c8c8c',
  waitfor: '#eb2f96',
  wait_for: '#eb2f96',
  assert: '#f5222d',
  subworkflow: '#2f54eb',
  sub_workflow: '#2f54eb',
  checkpoint: '#fa541c',
  webhook: '#a0d911',
};

function colorForType(type: string): string {
  return STEP_COLORS[type.toLowerCase()] ?? '#595959';
}

interface Props {
  yaml: string;
  onSelectStep?: (stepId: string | null) => void;
  selectedStepId?: string | null;
  /** When provided, enables property-editor round-trip: Apply replaces parent YAML. */
  onYamlChange?: (yaml: string) => void;
}

const NODE_W = 170;
const NODE_H = 64;

export default function WorkflowCanvas({ yaml, onSelectStep, selectedStepId, onYamlChange }: Props): React.ReactElement {
  const parsed = useMemo(() => {
    try {
      return parseWorkflowYaml(yaml);
    } catch {
      return null;
    }
  }, [yaml]);

  const [workingGraph, setWorkingGraph] = useState<WorkflowGraph | null>(parsed);
  useEffect(() => {
    setWorkingGraph(parsed);
  }, [parsed]);

  const initialPositions = useMemo(
    () => (workingGraph ? autoLayout(workingGraph, NODE_W, NODE_H) : new Map<string, Position>()),
    // Recompute layout when step set changes; moving a node preserves layout within the same step set.
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [workingGraph?.steps.map((s) => s.id).join('|'), workingGraph?.edges.map((e) => `${e.from}->${e.to}`).join('|')],
  );
  const [positions, setPositions] = useState<Map<string, Position>>(initialPositions);
  useEffect(() => {
    setPositions(initialPositions);
  }, [initialPositions]);

  const svgRef = useRef<SVGSVGElement | null>(null);
  const dragState = useRef<{ id: string; offsetX: number; offsetY: number } | null>(null);

  const onPointerDown = useCallback(
    (ev: React.PointerEvent, stepId: string) => {
      if (!svgRef.current) return;
      const pt = svgRef.current.createSVGPoint();
      pt.x = ev.clientX;
      pt.y = ev.clientY;
      const ctm = svgRef.current.getScreenCTM();
      if (!ctm) return;
      const local = pt.matrixTransform(ctm.inverse());
      const pos = positions.get(stepId) ?? { x: 0, y: 0 };
      dragState.current = { id: stepId, offsetX: local.x - pos.x, offsetY: local.y - pos.y };
      (ev.target as Element).setPointerCapture(ev.pointerId);
      onSelectStep?.(stepId);
    },
    [positions, onSelectStep],
  );

  const onPointerMove = useCallback((ev: React.PointerEvent) => {
    if (!dragState.current || !svgRef.current) return;
    const pt = svgRef.current.createSVGPoint();
    pt.x = ev.clientX;
    pt.y = ev.clientY;
    const ctm = svgRef.current.getScreenCTM();
    if (!ctm) return;
    const local = pt.matrixTransform(ctm.inverse());
    const { id, offsetX, offsetY } = dragState.current;
    setPositions((prev) => {
      const next = new Map(prev);
      next.set(id, { x: local.x - offsetX, y: local.y - offsetY });
      return next;
    });
  }, []);

  const onPointerUp = useCallback(() => {
    dragState.current = null;
  }, []);

  const resetLayout = () => {
    if (workingGraph) setPositions(autoLayout(workingGraph, NODE_W, NODE_H));
  };

  const applyEdits = () => {
    if (workingGraph && onYamlChange) {
      onYamlChange(serializeWorkflow(workingGraph));
    }
  };

  const uniqueStepId = (base: string): string => {
    if (!workingGraph) return base;
    const existing = new Set(workingGraph.steps.map((s) => s.id));
    if (!existing.has(base)) return base;
    let i = 2;
    while (existing.has(`${base}_${i}`)) i += 1;
    return `${base}_${i}`;
  };

  const addStep = (type: string) => {
    setWorkingGraph((prev) => {
      if (!prev) return prev;
      const id = uniqueStepId(type);
      const newStep: WorkflowStepLite = { id, type, raw: { id, type } };
      return { ...prev, steps: [...prev.steps, newStep] };
    });
  };

  const deleteStep = (stepId: string) => {
    setWorkingGraph((prev) => {
      if (!prev) return prev;
      const steps = prev.steps.filter((s) => s.id !== stepId);
      const edges = prev.edges.filter((e) => e.from !== stepId && e.to !== stepId);
      return { ...prev, steps, edges };
    });
    if (selectedStepId === stepId) onSelectStep?.(null);
  };

  const addEdge = (from: string, to: string) => {
    if (!from || !to || from === to) return;
    setWorkingGraph((prev) => {
      if (!prev) return prev;
      if (prev.edges.some((e) => e.from === from && e.to === to)) return prev;
      return { ...prev, edges: [...prev.edges, { from, to }] };
    });
  };

  const deleteEdge = (idx: number) => {
    setWorkingGraph((prev) => {
      if (!prev) return prev;
      const edges = prev.edges.filter((_, i) => i !== idx);
      return { ...prev, edges };
    });
  };

  const updateSelectedStep = (patch: Partial<Pick<WorkflowStepLite, 'id' | 'type'>>) => {
    setWorkingGraph((prev) => {
      if (!prev || !selectedStepId) return prev;
      const steps = prev.steps.map((s) => (s.id === selectedStepId ? { ...s, ...patch } : s));
      let edges = prev.edges;
      if (patch.id && patch.id !== selectedStepId) {
        edges = prev.edges.map((e) => ({
          from: e.from === selectedStepId ? patch.id! : e.from,
          to: e.to === selectedStepId ? patch.id! : e.to,
          guard: e.guard,
        }));
      }
      return { ...prev, steps, edges };
    });
    if (patch.id && patch.id !== selectedStepId) {
      onSelectStep?.(patch.id);
    }
  };

  if (!workingGraph) {
    return (
      <Alert
        type="info"
        showIcon
        message="Not a Workflow"
        description="Switch to the Workflow preset (or paste workflow YAML) to see the visual graph. Collections are a flat list of requests and do not have a DAG view."
      />
    );
  }

  if (workingGraph.steps.length === 0) {
    return <Alert type="warning" showIcon message="Workflow has no steps yet." />;
  }

  const maxX = Math.max(...Array.from(positions.values()).map((p) => p.x + NODE_W), 400);
  const maxY = Math.max(...Array.from(positions.values()).map((p) => p.y + NODE_H), 300);

  const selected = workingGraph.steps.find((s) => s.id === selectedStepId) ?? null;
  const dirty = parsed
    ? JSON.stringify(parsed.steps.map((s) => [s.id, s.type])) !==
        JSON.stringify(workingGraph.steps.map((s) => [s.id, s.type])) ||
      JSON.stringify(parsed.edges) !== JSON.stringify(workingGraph.edges)
    : false;

  return (
    <Space direction="vertical" style={{ width: '100%' }} size="small">
      <Space wrap>
        <Button size="small" onClick={resetLayout}>Auto-layout</Button>
        <Select
          size="small"
          placeholder="+ Add step"
          style={{ width: 150 }}
          value={undefined}
          onChange={(val: string) => val && addStep(val)}
          options={STEP_TYPES.map((t) => ({ value: t, label: `+ ${t}` }))}
        />
        {onYamlChange && (
          <Button size="small" type="primary" disabled={!dirty} onClick={applyEdits}>
            Apply to YAML
          </Button>
        )}
        <Text type="secondary">
          {workingGraph.steps.length} step(s), {workingGraph.edges.length} edge(s). Drag nodes to reposition; click to select.
        </Text>
      </Space>

      <Row gutter={12}>
        <Col xs={24} md={16}>
          <div style={{ border: '1px solid #303030', borderRadius: 4, overflow: 'auto', background: '#141414' }}>
            <svg
              ref={svgRef}
              width={maxX + 40}
              height={maxY + 40}
              onPointerMove={onPointerMove}
              onPointerUp={onPointerUp}
              style={{ display: 'block', userSelect: 'none' }}
            >
              <defs>
                <marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="8" markerHeight="8" orient="auto">
                  <path d="M0,0 L10,5 L0,10 z" fill="#8c8c8c" />
                </marker>
              </defs>

              {workingGraph.edges.map((edge, idx) => {
                const from = positions.get(edge.from);
                const to = positions.get(edge.to);
                if (!from || !to) return null;
                const x1 = from.x + NODE_W;
                const y1 = from.y + NODE_H / 2;
                const x2 = to.x;
                const y2 = to.y + NODE_H / 2;
                const midX = (x1 + x2) / 2;
                const path = `M ${x1} ${y1} C ${midX} ${y1}, ${midX} ${y2}, ${x2} ${y2}`;
                return (
                  <g key={`edge-${idx}`}>
                    <path d={path} fill="none" stroke="#8c8c8c" strokeWidth={1.5} markerEnd="url(#arrow)" />
                    {edge.guard && (
                      <text x={midX} y={(y1 + y2) / 2 - 6} fill="#faad14" fontSize={10} textAnchor="middle">
                        {edge.guard.length > 24 ? `${edge.guard.slice(0, 22)}…` : edge.guard}
                      </text>
                    )}
                  </g>
                );
              })}

              {workingGraph.steps.map((step) => {
                const pos = positions.get(step.id) ?? { x: 0, y: 0 };
                const color = colorForType(step.type);
                const isSelected = step.id === selectedStepId;
                return (
                  <g
                    key={step.id}
                    transform={`translate(${pos.x}, ${pos.y})`}
                    onPointerDown={(ev) => onPointerDown(ev, step.id)}
                    style={{ cursor: 'grab' }}
                  >
                    <rect
                      width={NODE_W}
                      height={NODE_H}
                      rx={8}
                      ry={8}
                      fill="#1f1f1f"
                      stroke={isSelected ? '#1677ff' : color}
                      strokeWidth={isSelected ? 3 : 1.5}
                    />
                    <rect width={6} height={NODE_H} rx={2} ry={2} fill={color} />
                    <text x={16} y={22} fill="#fff" fontSize={13} fontWeight={600}>
                      {step.id.length > 22 ? `${step.id.slice(0, 20)}…` : step.id}
                    </text>
                    <text x={16} y={42} fill="#bfbfbf" fontSize={11}>
                      {step.type}
                    </text>
                  </g>
                );
              })}
            </svg>
          </div>
        </Col>

        <Col xs={24} md={8}>
          <Space direction="vertical" style={{ width: '100%' }} size="small">
            {selected && (
              <div style={{ border: '1px solid #303030', borderRadius: 4, padding: 12, background: '#1f1f1f' }}>
                <Space direction="vertical" style={{ width: '100%' }} size="small">
                  <Space style={{ justifyContent: 'space-between', width: '100%' }}>
                    <Tag color="blue">Selected: {selected.id}</Tag>
                    <Button
                      size="small"
                      danger
                      icon={<DeleteOutlined />}
                      onClick={() => deleteStep(selected.id)}
                    />
                  </Space>
                  <div>
                    <Text type="secondary" style={{ fontSize: 12 }}>Step ID</Text>
                    <Input
                      size="small"
                      value={selected.id}
                      onChange={(e) => updateSelectedStep({ id: e.target.value })}
                    />
                  </div>
                  <div>
                    <Text type="secondary" style={{ fontSize: 12 }}>Type</Text>
                    <Select
                      size="small"
                      style={{ width: '100%' }}
                      value={selected.type}
                      onChange={(val) => updateSelectedStep({ type: val })}
                      options={STEP_TYPES.map((t) => ({ value: t, label: t }))}
                    />
                  </div>
                  <Text type="secondary" style={{ fontSize: 11 }}>
                    Edits stay local until you click <b>Apply to YAML</b>. All step fields the editor does not show are preserved on round-trip.
                  </Text>
                </Space>
              </div>
            )}

            <EdgePanel
              steps={workingGraph.steps}
              edges={workingGraph.edges}
              onAdd={addEdge}
              onDelete={deleteEdge}
            />
          </Space>
        </Col>
      </Row>
    </Space>
  );
}

interface EdgePanelProps {
  steps: WorkflowStepLite[];
  edges: WorkflowEdgeLite[];
  onAdd: (from: string, to: string) => void;
  onDelete: (idx: number) => void;
}

function EdgePanel({ steps, edges, onAdd, onDelete }: EdgePanelProps): React.ReactElement {
  const [from, setFrom] = useState<string | undefined>();
  const [to, setTo] = useState<string | undefined>();
  const options = steps.map((s) => ({ value: s.id, label: s.id }));

  const handleAdd = () => {
    if (from && to) {
      onAdd(from, to);
      setFrom(undefined);
      setTo(undefined);
    }
  };

  return (
    <div style={{ border: '1px solid #303030', borderRadius: 4, padding: 12, background: '#1f1f1f' }}>
      <Text strong>Edges</Text>
      <Divider style={{ margin: '8px 0' }} />
      <Space direction="vertical" style={{ width: '100%' }} size="small">
        <Space.Compact style={{ width: '100%' }}>
          <Select
            size="small"
            placeholder="from"
            style={{ width: '42%' }}
            value={from}
            options={options}
            onChange={setFrom}
          />
          <Select
            size="small"
            placeholder="to"
            style={{ width: '42%' }}
            value={to}
            options={options}
            onChange={setTo}
          />
          <Button
            size="small"
            icon={<PlusOutlined />}
            onClick={handleAdd}
            disabled={!from || !to || from === to}
          />
        </Space.Compact>

        {edges.length === 0 ? (
          <Text type="secondary" style={{ fontSize: 11 }}>No edges yet.</Text>
        ) : (
          <List
            size="small"
            dataSource={edges}
            renderItem={(edge, idx) => (
              <List.Item
                style={{ padding: '4px 0' }}
                actions={[
                  <Button
                    key="del"
                    size="small"
                    type="text"
                    danger
                    icon={<DeleteOutlined />}
                    onClick={() => onDelete(idx)}
                  />,
                ]}
              >
                <Text style={{ fontSize: 12 }}>
                  {edge.from} → {edge.to}
                  {edge.guard ? ` [if ${edge.guard}]` : ''}
                </Text>
              </List.Item>
            )}
          />
        )}
      </Space>
    </div>
  );
}
