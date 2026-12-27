import test from 'node:test';
import assert from 'node:assert/strict';
import { CollectionBuilder, WorkflowBuilder } from '../dist/index.js';

test('CollectionBuilder emits valid salt/v1 JSON', () => {
  const json = new CollectionBuilder('SDK Smoke')
    .baseUrl('https://httpbin.org')
    .concurrency(2)
    .request({
      id: 'ping',
      method: 'GET',
      url: '{{ env.base_url }}/get',
      assertions: [{ status: 200 }],
    })
    .toJSON();

  const parsed = JSON.parse(json);
  assert.equal(parsed.api_version, 'salt/v1');
  assert.equal(parsed.kind, 'Collection');
  assert.equal(parsed.concurrency, 2);
  assert.equal(parsed.requests.length, 1);
});

test('WorkflowBuilder emits valid salt/v1 DAG JSON', () => {
  const wf = new WorkflowBuilder('sdk_wf', 'SDK Workflow')
    .input('user_id', { default: 1 })
    .step({
      id: 'fetch',
      type: 'request',
      request: {
        id: 'r1',
        method: 'GET',
        url: 'https://httpbin.org/get',
        assertions: [{ status: 200 }],
      },
    })
    .step({ id: 'wait', type: 'delay', duration_ms: 10 })
    .edge('fetch', 'wait')
    .output('status', 'steps.fetch.response.status')
    .build();

  assert.equal(wf.kind, 'Workflow');
  assert.equal(wf.steps.length, 2);
  assert.equal(wf.edges.length, 1);
  assert.equal(wf.outputs.status, 'steps.fetch.response.status');
});
