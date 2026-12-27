import React, { useState } from 'react';
import { Alert, Button, Input, Modal, Space, Tabs, Typography } from 'antd';
import { ApiOutlined } from '@ant-design/icons';
import { exportOpenapiSpec, importOpenapiSpec, isDesktopRuntime } from '../api/client';

const { Text } = Typography;

export interface OpenApiModalProps {
  open: boolean;
  onClose: () => void;
  serverUrl: string;
  workspace: string;
  apiKey?: string;
  currentYaml: string;
  onImportedYaml: (yaml: string) => void;
}

const SAMPLE_OPENAPI = `openapi: 3.0.3
info:
  title: Sample API
servers:
  - url: https://httpbin.org
paths:
  /uuid:
    get:
      operationId: getUuid
      responses:
        "200":
          description: OK
`;

export default function OpenApiModal({
  open,
  onClose,
  serverUrl,
  workspace,
  apiKey,
  currentYaml,
  onImportedYaml,
}: OpenApiModalProps): React.ReactElement {
  const [specInput, setSpecInput] = useState(SAMPLE_OPENAPI);
  const [collectionName, setCollectionName] = useState('Hello HTTPBin');
  const [exportedOutput, setExportedOutput] = useState('');
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const desktop = isDesktopRuntime();

  const handleImport = async () => {
    setLoading(true);
    setError(null);
    try {
      const yaml = await importOpenapiSpec(serverUrl, workspace, specInput, apiKey);
      onImportedYaml(yaml);
      onClose();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setLoading(false);
    }
  };

  const handleExport = async () => {
    setLoading(true);
    setError(null);
    try {
      const target = desktop ? currentYaml : collectionName;
      const out = await exportOpenapiSpec(serverUrl, workspace, target, true, apiKey);
      setExportedOutput(out);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setLoading(false);
    }
  };

  return (
    <Modal
      open={open}
      onCancel={onClose}
      footer={null}
      width={720}
      title={
        <Space>
          <ApiOutlined />
          <span>OpenAPI 3.x Import / Export</span>
        </Space>
      }
    >
      <Space direction="vertical" style={{ width: '100%' }} size="middle">
        {error && <Alert type="error" message={error} showIcon />}
        <Tabs
          items={[
            {
              key: 'import',
              label: 'Import OpenAPI -> Collection',
              children: (
                <Space direction="vertical" style={{ width: '100%' }}>
                  <Text type="secondary">
                    Paste an OpenAPI 3.0 / 3.1 YAML or JSON specification:
                  </Text>
                  <Input.TextArea
                    rows={12}
                    value={specInput}
                    onChange={(e) => setSpecInput(e.target.value)}
                    style={{ fontFamily: 'monospace' }}
                  />
                  <Button type="primary" onClick={handleImport} loading={loading}>
                    Import into Editor
                  </Button>
                </Space>
              ),
            },
            {
              key: 'export',
              label: 'Export Collection -> OpenAPI 3.0.3',
              children: (
                <Space direction="vertical" style={{ width: '100%' }}>
                  {!desktop && (
                    <Input
                      addonBefore="Saved Collection Name"
                      value={collectionName}
                      onChange={(e) => setCollectionName(e.target.value)}
                    />
                  )}
                  <Button type="primary" onClick={handleExport} loading={loading}>
                    Export OpenAPI JSON
                  </Button>
                  {exportedOutput && (
                    <Input.TextArea
                      rows={12}
                      readOnly
                      value={exportedOutput}
                      style={{ fontFamily: 'monospace' }}
                    />
                  )}
                </Space>
              ),
            },
          ]}
        />
      </Space>
    </Modal>
  );
}
