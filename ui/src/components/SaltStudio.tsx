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
  Select,
  Space,
  Table,
  Tabs,
  Tag,
  Timeline,
  Typography,
  theme,
} from 'antd';
import {
  ApiOutlined,
  CheckCircleOutlined,
  PlayCircleOutlined,
  ThunderboltOutlined,
  NodeIndexOutlined,
} from '@ant-design/icons';
import WorkflowCanvas from './WorkflowCanvas';
import MermaidView from './MermaidView';
import OpenApiModal from './OpenApiModal';
import {
  fetchRunResult,
  isDesktopRuntime,
  subscribeRunEvents,
  triggerRun,
  validateYaml,
  type RunEventRecord,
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

const WORKFLOW_YAML = `api_version: salt/v1
kind: Workflow
id: signup_e2e
name: E2E Signup Workflow
version: 1
inputs:
  - name: email
    default: alice@example.com
environments:
  default:
    base_url: https://httpbin.org
steps:
  - id: create_user
    type: request
    request:
      id: req_create
      method: POST
      url: "{{ env.base_url }}/post"
      body:
        type: json
        value:
          email: "{{ inputs.email }}"
      assertions:
        - status: 200
  - id: verify
    type: assert
    assertions:
      - expr: steps.create_user.response.status == 200
edges:
  - from: create_user
    to: verify
`;

export default function SaltStudio(): React.ReactElement {
  const [serverUrl, setServerUrl] = useState('http://localhost:8080');
  const [workspace, setWorkspace] = useState('default');
  const [apiKey, setApiKey] = useState('');
  const [yaml, setYaml] = useState(DEFAULT_YAML);
  const [loading, setLoading] = useState(false);
  const [statusMsg, setStatusMsg] = useState<{ type: 'success' | 'error' | 'info'; text: string } | null>(null);
  const [runResult, setRunResult] = useState<RunResult | null>(null);
  const [events, setEvents] = useState<RunEventRecord[]>([]);
  const [openApiVisible, setOpenApiVisible] = useState(false);
  const [selectedStepId, setSelectedStepId] = useState<string | null>(null);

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
    setEvents([]);
    try {
      const res = await triggerRun(serverUrl, workspace, yaml, apiKey || undefined);
      if ('steps' in res) {
        setRunResult(res);
        setStatusMsg({ type: res.status === 'succeeded' ? 'success' : 'error', text: `Run ${res.run_id}: ${res.status}` });
      } else {
        subscribeRunEvents(serverUrl, res.run_id, (ev) => {
          setEvents((prev) => [...prev, ev]);
        });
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
            <Button icon={<ApiOutlined />} onClick={() => setOpenApiVisible(true)}>
              OpenAPI
            </Button>
            <Button icon={<CheckCircleOutlined />} onClick={handleValidate} loading={loading}>
              Validate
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
                <Card
                  title="Collection / Workflow YAML (salt/v1)"
                  size="small"
                  extra={
                    <Select
                      size="small"
                      defaultValue="collection"
                      style={{ width: 170 }}
                      onChange={(val) => setYaml(val === 'workflow' ? WORKFLOW_YAML : DEFAULT_YAML)}
                      options={[
                        { value: 'collection', label: 'Preset: Collection' },
                        { value: 'workflow', label: 'Preset: Workflow' },
                      ]}
                    />
                  }
                >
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
                        key: 'events',
                        label: `SSE Events (${events.length})`,
                        children: events.length > 0 ? (
                          <Timeline
                            items={events.map((ev, idx) => ({
                              key: idx,
                              color: ev.event === 'step_failed' ? 'red' : 'blue',
                              children: (
                                <Text>
                                  <Text strong>{ev.event}</Text>
                                  {ev.step_id ? ` — ${ev.step_id}` : ''}
                                  {ev.duration_ms !== undefined ? ` (${ev.duration_ms} ms)` : ''}
                                  {ev.error ? `: ${ev.error}` : ''}
                                </Text>
                              ),
                            }))}
                          />
                        ) : (
                          <Text type="secondary">Live SSE events will stream here during a server run.</Text>
                        ),
                      },
                      {
                        key: 'canvas',
                        label: (
                          <span>
                            <NodeIndexOutlined /> Canvas
                          </span>
                        ),
                        children: (
                          <WorkflowCanvas
                            yaml={yaml}
                            selectedStepId={selectedStepId}
                            onSelectStep={setSelectedStepId}
                            onYamlChange={setYaml}
                          />
                        ),
                      },
                      {
                        key: 'mermaid',
                        label: 'Mermaid Flowchart',
                        children: <MermaidView yaml={yaml} />,
                      },
                    ]}
                  />
                </Card>
              </Col>
            </Row>
          </Space>
        </Content>
        <OpenApiModal
          open={openApiVisible}
          onClose={() => setOpenApiVisible(false)}
          serverUrl={serverUrl}
          workspace={workspace}
          apiKey={apiKey || undefined}
          currentYaml={yaml}
          onImportedYaml={(imported) => {
            setYaml(imported);
            setStatusMsg({ type: 'success', text: 'Imported OpenAPI specification into editor.' });
          }}
        />
      </Layout>
    </ConfigProvider>
  );
}
