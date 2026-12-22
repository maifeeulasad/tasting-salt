import React, { useState } from 'react';
import {
  Alert,
  Button,
  Card,
  Col,
  ConfigProvider,
  Input,
  Layout,
  Row,
  Space,
  Table,
  Tabs,
  Tag,
  Typography,
  theme,
} from 'antd';
import {
  CheckCircleOutlined,
  PlayCircleOutlined,
  ApartmentOutlined,
  ThunderboltOutlined,
} from '@ant-design/icons';
import {
  fetchRunResult,
  isDesktopRuntime,
  renderMermaid,
  triggerRun,
  validateYaml,
  type RunResult,
  type StepResult,
} from '../api/client';

const { Header, Content } = Layout;
const { Title, Text } = Typography;

const DEFAULT_YAML = `api_version: salt/v1
kind: Collection
name: Hello HTTPBin
environments:
  default:
    base_url: https://httpbin.org
requests:
  - id: get_uuid
    method: GET
    url: "{{ env.base_url }}/uuid"
    assertions:
      - status: 200
      - jsonpath: $.uuid
        exists: true
`;

export default function SaltStudio(): React.ReactElement {
  const [serverUrl, setServerUrl] = useState('http://localhost:8080');
  const [workspace, setWorkspace] = useState('default');
  const [apiKey, setApiKey] = useState('');
  const [yaml, setYaml] = useState(DEFAULT_YAML);
  const [loading, setLoading] = useState(false);
  const [statusMsg, setStatusMsg] = useState<{ type: 'success' | 'error' | 'info'; text: string } | null>(null);
  const [runResult, setRunResult] = useState<RunResult | null>(null);
  const [mermaidText, setMermaidText] = useState<string>('');

  const desktop = isDesktopRuntime();

  const handleValidate = async () => {
    setLoading(true);
    setStatusMsg(null);
    try {
      const warnings = await validateYaml(yaml);
      setStatusMsg({
        type: 'success',
        text: warnings.length > 0 ? `Valid with warnings: ${warnings.join('; ')}` : 'YAML is valid.',
      });
    } catch (err) {
      setStatusMsg({ type: 'error', text: err instanceof Error ? err.message : String(err) });
    } finally {
      setLoading(false);
    }
  };

  const handleRun = async () => {
    setLoading(true);
    setStatusMsg(null);
    try {
      const res = await triggerRun(serverUrl, workspace, yaml, apiKey || undefined);
      if ('steps' in res) {
        setRunResult(res);
        setStatusMsg({ type: res.status === 'succeeded' ? 'success' : 'error', text: `Run ${res.run_id}: ${res.status}` });
      } else {
        const full = await fetchRunResult(serverUrl, workspace, res.run_id, apiKey || undefined);
        setRunResult(full);
        setStatusMsg({ type: full.status === 'succeeded' ? 'success' : 'error', text: `Run ${full.run_id}: ${full.status}` });
      }
    } catch (err) {
      setStatusMsg({ type: 'error', text: err instanceof Error ? err.message : String(err) });
    } finally {
      setLoading(false);
    }
  };

  const handleMermaid = async () => {
    try {
      const diagram = await renderMermaid(yaml);
      setMermaidText(diagram);
    } catch (err) {
      setStatusMsg({ type: 'error', text: err instanceof Error ? err.message : String(err) });
    }
  };

  const columns = [
    { title: 'Step ID', dataIndex: 'step_id', key: 'step_id' },
    {
      title: 'Status',
      dataIndex: 'passed',
      key: 'passed',
      render: (passed: boolean) =>
        passed ? <Tag color="green">PASS</Tag> : <Tag color="red">FAIL</Tag>,
    },
    { title: 'Attempts', dataIndex: 'attempts', key: 'attempts' },
    {
      title: 'Duration',
      dataIndex: 'duration_ms',
      key: 'duration_ms',
      render: (ms: number) => `${ms} ms`,
    },
    {
      title: 'Error',
      dataIndex: 'error',
      key: 'error',
      render: (err: string | null | undefined) => err ?? '—',
    },
  ];

  return (
    <ConfigProvider theme={{ algorithm: theme.darkAlgorithm }}>
      <Layout style={{ minHeight: '100vh' }}>
        <Header style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', padding: '0 24px' }}>
          <Space>
            <ThunderboltOutlined style={{ fontSize: 20, color: '#1677ff' }} />
            <Title level={4} style={{ margin: 0, color: '#fff' }}>
              Tasting Salt Studio
            </Title>
            <Tag color={desktop ? 'purple' : 'blue'}>{desktop ? 'Tauri Desktop' : 'Web / Server'}</Tag>
          </Space>
          <Space>
            <Button icon={<CheckCircleOutlined />} onClick={handleValidate} loading={loading}>
              Validate
            </Button>
            <Button icon={<ApartmentOutlined />} onClick={handleMermaid}>
              Mermaid
            </Button>
            <Button type="primary" icon={<PlayCircleOutlined />} onClick={handleRun} loading={loading}>
              Run
            </Button>
          </Space>
        </Header>

        <Content style={{ padding: 24 }}>
          <Space direction="vertical" size="middle" style={{ width: '100%' }}>
            {!desktop && (
              <Card size="small">
                <Row gutter={12}>
                  <Col xs={24} md={10}>
                    <Text type="secondary">Server URL</Text>
                    <Input value={serverUrl} onChange={(e) => setServerUrl(e.target.value)} />
                  </Col>
                  <Col xs={24} md={6}>
                    <Text type="secondary">Workspace</Text>
                    <Input value={workspace} onChange={(e) => setWorkspace(e.target.value)} />
                  </Col>
                  <Col xs={24} md={8}>
                    <Text type="secondary">API Key (optional)</Text>
                    <Input.Password value={apiKey} onChange={(e) => setApiKey(e.target.value)} />
                  </Col>
                </Row>
              </Card>
            )}

            {statusMsg && <Alert type={statusMsg.type} message={statusMsg.text} showIcon />}

            <Row gutter={16}>
              <Col xs={24} lg={12}>
                <Card title="Collection / Workflow YAML (salt/v1)" size="small">
                  <Input.TextArea
                    rows={18}
                    value={yaml}
                    onChange={(e) => setYaml(e.target.value)}
                    style={{ fontFamily: 'monospace' }}
                  />
                </Card>
              </Col>
              <Col xs={24} lg={12}>
                <Card size="small">
                  <Tabs
                    items={[
                      {
                        key: 'results',
                        label: 'Run Results',
                        children: runResult ? (
                          <Space direction="vertical" style={{ width: '100%' }}>
                            <Text>
                              Run ID: <Text code>{runResult.run_id}</Text> ({runResult.duration_ms} ms)
                            </Text>
                            <Table<StepResult>
                              dataSource={runResult.steps}
                              columns={columns}
                              rowKey="step_id"
                              size="small"
                              pagination={false}
                            />
                          </Space>
                        ) : (
                          <Text type="secondary">Click Run to execute the collection or workflow.</Text>
                        ),
                      },
                      {
                        key: 'mermaid',
                        label: 'Mermaid Flowchart',
                        children: (
                          <pre style={{ margin: 0, whiteSpace: 'pre-wrap' }}>
                            {mermaidText || 'Click Mermaid to render the workflow graph.'}
                          </pre>
                        ),
                      },
                    ]}
                  />
                </Card>
              </Col>
            </Row>
          </Space>
        </Content>
      </Layout>
    </ConfigProvider>
  );
}
