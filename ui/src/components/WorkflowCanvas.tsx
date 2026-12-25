import React, { useMemo, useState, useRef, useCallback, useEffect } from 'react';
import { Alert, Button, Space, Tag, Typography } from 'antd';
import { parse as parseYaml } from 'yaml';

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
}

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
  };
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
      // Not all parents assigned yet; defer.
      stack.push(step);
      continue;
    }
    layer.set(step.id, Math.max(...(predLayers as number[])) + 1);
  }
  // Any unresolved (cycles) pin at 0.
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
}

const NODE_W = 170;
const NODE_H = 64;

export default function WorkflowCanvas({ yaml, onSelectStep, selectedStepId }: Props): React.ReactElement {
  const graph = useMemo(() => {
    try {
      return parseWorkflowYaml(yaml);
    } catch {
      return null;
    }
  }, [yaml]);

  const initialPositions = useMemo(() => (graph ? autoLayout(graph, NODE_W, NODE_H) : new Map<string, Position>()), [graph]);
  const [positions, setPositions] = useState<Map<string, Position>>(initialPositions);
  // Reset layout when the parsed graph identity changes (new YAML).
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

  const resetLayout = () => setPositions(autoLayout(graph!, NODE_W, NODE_H));

  if (!graph) {
    return (
      <Alert
        type="info"
        showIcon
        message="Not a Workflow"
        description="Switch to the Workflow preset (or paste workflow YAML) to see the visual graph. Collections are a flat list of requests and do not have a DAG view."
      />
    );
  }

  if (graph.steps.length === 0) {
    return <Alert type="warning" showIcon message="Workflow has no steps yet." />;
  }

  // Compute SVG bounds.
  const maxX = Math.max(...Array.from(positions.values()).map((p) => p.x + NODE_W), 400);
  const maxY = Math.max(...Array.from(positions.values()).map((p) => p.y + NODE_H), 300);

  return (
    <Space direction="vertical" style={{ width: '100%' }} size="small">
      <Space>
        <Button size="small" onClick={resetLayout}>Auto-layout</Button>
        <Text type="secondary">
          {graph.steps.length} step(s), {graph.edges.length} edge(s). Drag nodes to reposition.
        </Text>
      </Space>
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

          {/* edges */}
          {graph.edges.map((edge, idx) => {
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

          {/* nodes */}
          {graph.steps.map((step) => {
            const pos = positions.get(step.id) ?? { x: 0, y: 0 };
            const color = colorForType(step.type);
            const selected = step.id === selectedStepId;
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
                  stroke={selected ? '#1677ff' : color}
                  strokeWidth={selected ? 3 : 1.5}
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

      {selectedStepId && (
        <Tag color="blue">Selected: {selectedStepId}</Tag>
      )}
    </Space>
  );
}
