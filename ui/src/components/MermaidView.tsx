import React, { useEffect, useMemo, useRef, useState } from 'react';
import { Alert, Button, Space, Typography } from 'antd';
import mermaid from 'mermaid';
import { parseWorkflowYaml, workflowToMermaid } from './WorkflowCanvas';

const { Text } = Typography;

mermaid.initialize({
  startOnLoad: false,
  theme: 'dark',
  securityLevel: 'strict',
  flowchart: { curve: 'basis', useMaxWidth: true },
});

interface Props {
  yaml: string;
}

/**
 * Renders a workflow YAML as a Mermaid flowchart SVG, client-side.
 *
 * No server round-trip required: the YAML is parsed by `yaml`, lowered to a
 * mermaid document by `workflowToMermaid`, and rendered to SVG by the
 * `mermaid` package.
 */
export default function MermaidView({ yaml }: Props): React.ReactElement {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [showSource, setShowSource] = useState(false);

  const graph = useMemo(() => {
    try {
      return parseWorkflowYaml(yaml);
    } catch {
      return null;
    }
  }, [yaml]);

  const source = useMemo(() => (graph ? workflowToMermaid(graph) : ''), [graph]);

  useEffect(() => {
    let cancelled = false;
    setError(null);
    if (!source || !containerRef.current) {
      if (containerRef.current) containerRef.current.innerHTML = '';
      return;
    }
    const id = `mermaid-${Date.now()}-${Math.floor(Math.random() * 1_000_000)}`;
    mermaid
      .render(id, source)
      .then(({ svg }) => {
        if (!cancelled && containerRef.current) {
          containerRef.current.innerHTML = svg;
        }
      })
      .catch((err: unknown) => {
        if (!cancelled) {
          setError(err instanceof Error ? err.message : String(err));
          if (containerRef.current) containerRef.current.innerHTML = '';
        }
      });
    return () => {
      cancelled = true;
    };
  }, [source]);

  if (!graph) {
    return (
      <Alert
        type="info"
        showIcon
        message="Not a Workflow"
        description="The Mermaid flowchart view only applies to workflow (kind: Workflow) documents. Switch to the Workflow preset or paste workflow YAML."
      />
    );
  }

  return (
    <Space direction="vertical" size="small" style={{ width: '100%' }}>
      <Space>
        <Button size="small" onClick={() => setShowSource((v) => !v)}>
          {showSource ? 'Hide source' : 'Show source'}
        </Button>
        <Text type="secondary" style={{ fontSize: 12 }}>
          Rendered client-side from the parsed workflow — no server round-trip required.
        </Text>
      </Space>

      {error && <Alert type="error" showIcon message="Mermaid render error" description={error} />}

      <div
        ref={containerRef}
        style={{
          border: '1px solid #303030',
          borderRadius: 4,
          padding: 12,
          background: '#141414',
          overflow: 'auto',
          minHeight: 160,
        }}
      />

      {showSource && (
        <pre style={{ margin: 0, whiteSpace: 'pre-wrap', fontSize: 12, background: '#1f1f1f', padding: 12, borderRadius: 4 }}>
          {source}
        </pre>
      )}
    </Space>
  );
}
