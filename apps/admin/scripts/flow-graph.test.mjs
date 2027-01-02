import assert from 'node:assert/strict';
import test from 'node:test';
import { buildFlowGraph } from '../src/components/live/flow-graph.ts';

function makeRun(overrides) {
  return {
    activity: null,
    applicationId: 'app-1',
    applicationName: 'Alpha',
    cancelRequested: false,
    credentialRef: null,
    failureCode: null,
    finishedAt: null,
    heldReason: null,
    heldUntil: null,
    model: 'gpt-5',
    outcome: null,
    profileId: null,
    providerScopeIds: [],
    queuedAt: '2026-01-01T00:00:00Z',
    runId: 'run-1',
    startedAt: null,
    state: 'queued',
    usage: null,
    workerId: null,
    ...overrides,
  };
}

function makeWorker(instanceId, slots = 4) {
  return {
    admissionMode: 'fixed',
    admissionSampleAgeSeconds: null,
    boxMaxRunMs: null,
    boxNamedNetwork: false,
    draining: false,
    expiresAt: '2026-01-01T01:00:00Z',
    instanceId,
    lastHeartbeatAgeSeconds: 1,
    name: instanceId,
    publishedSlots: slots,
    registrationAgeSeconds: 10,
    runsHeld: 0,
    slots,
  };
}

function makeScope(id) {
  return {
    cooldownUntil: null,
    credentials: [{ kind: 'api_key', name: id }],
    id,
    maxConcurrent: 4,
    permitsInUse: 1,
  };
}

test('groups applications by applicationId when two applications share a name', () => {
  const graph = buildFlowGraph({
    runs: [
      makeRun({
        runId: 'r1',
        applicationId: 'app-a',
        applicationName: 'Shared',
        state: 'queued',
      }),
      makeRun({
        runId: 'r2',
        applicationId: 'app-a',
        applicationName: 'Shared',
        state: 'finished',
        outcome: 'succeeded',
        finishedAt: '2026-01-01T00:01:00Z',
      }),
      makeRun({
        runId: 'r3',
        applicationId: 'app-b',
        applicationName: 'Shared',
        state: 'queued',
      }),
      makeRun({
        runId: 'r4',
        applicationId: 'app-b',
        applicationName: 'Shared',
        state: 'held',
      }),
    ],
    workers: [],
    providerScopes: [],
  });

  assert.deepEqual(graph.apps, [
    { id: 'app-b', name: 'Shared', activeCount: 2 },
    { id: 'app-a', name: 'Shared', activeCount: 1 },
  ]);
});

test('parks in-slot runs with a null workerId instead of queuing them', () => {
  const graph = buildFlowGraph({
    runs: [
      makeRun({
        runId: 'r-queued',
        state: 'queued',
        queuedAt: '2026-01-01T00:00:01Z',
      }),
      makeRun({
        runId: 'r-held',
        state: 'held',
        heldReason: 'box_capacity_full',
        queuedAt: '2026-01-01T00:00:02Z',
      }),
      makeRun({
        runId: 'r-attention',
        state: 'needs_attention',
        workerId: null,
      }),
      makeRun({
        runId: 'r-mcp-wait',
        state: 'waiting',
        workerId: null,
        activity: { kind: 'tool', name: 'mcp_crm_sync' },
      }),
    ],
    workers: [makeWorker('w1')],
    providerScopes: [],
  });

  assert.deepEqual(graph.runsById.get('r-queued')?.placement, {
    kind: 'queue',
  });
  assert.deepEqual(graph.runsById.get('r-held')?.placement, { kind: 'queue' });
  assert.deepEqual(graph.runsById.get('r-attention')?.placement, {
    kind: 'parked',
  });
  assert.deepEqual(graph.runsById.get('r-mcp-wait')?.placement, {
    kind: 'parked',
  });
  assert.deepEqual(
    graph.queue.map(({ run }) => run.runId),
    ['r-queued', 'r-held'],
  );
  assert.deepEqual(
    graph.parked.map(({ run }) => run.runId),
    ['r-attention', 'r-mcp-wait'],
  );
  assert.equal(graph.counts.waiting, 1);
  assert.equal(graph.counts.held, 1);
  assert.equal(graph.counts.parked, 2);
  assert.equal(graph.activeToolEdges.size, 0);
});

test('parks an in-slot run whose workerId is not in the worker list', () => {
  const graph = buildFlowGraph({
    runs: [
      makeRun({
        runId: 'r-orphan',
        state: 'running',
        workerId: 'w-gone',
        providerScopeIds: ['scope-1'],
        activity: { kind: 'model_call', name: null },
      }),
    ],
    workers: [makeWorker('w-live')],
    providerScopes: [makeScope('scope-1')],
  });

  assert.deepEqual(graph.runsById.get('r-orphan')?.placement, {
    kind: 'parked',
  });
  assert.equal(graph.queue.length, 0);
  assert.equal(graph.parked.length, 1);
  assert.equal(graph.counts.parked, 1);
  assert.equal(graph.activeModelEdges.size, 0);
});

test('classifies running subagent and workflow runs without lighting model or tool edges', () => {
  const graph = buildFlowGraph({
    runs: [
      makeRun({
        runId: 'r-sub',
        state: 'running',
        workerId: 'w1',
        providerScopeIds: ['scope-1'],
        activity: { kind: 'subagent', name: null },
      }),
      makeRun({
        runId: 'r-wf',
        state: 'running',
        workerId: 'w1',
        providerScopeIds: ['scope-1'],
        activity: { kind: 'workflow', name: null },
      }),
    ],
    workers: [makeWorker('w1')],
    providerScopes: [makeScope('scope-1')],
  });

  assert.deepEqual(graph.runsById.get('r-sub')?.activity, { kind: 'subagent' });
  assert.deepEqual(graph.runsById.get('r-wf')?.activity, { kind: 'workflow' });
  assert.equal(graph.activeModelEdges.size, 0);
  assert.equal(graph.activeToolEdges.size, 0);
});

test('treats a running tool with an unknown name as a tool that lights neither model nor tool edges', () => {
  const graph = buildFlowGraph({
    runs: [
      makeRun({
        runId: 'r-custom-tool',
        state: 'running',
        workerId: 'w1',
        providerScopeIds: ['scope-1'],
        activity: { kind: 'tool', name: 'custom_local_tool' },
      }),
    ],
    workers: [makeWorker('w1')],
    providerScopes: [makeScope('scope-1')],
  });

  assert.deepEqual(graph.runsById.get('r-custom-tool')?.activity, {
    kind: 'tool',
    group: null,
  });
  assert.equal(graph.activeModelEdges.size, 0);
  assert.equal(graph.activeToolEdges.size, 0);
});

test('counts model calls only for running runs with model_call or null activity', () => {
  const graph = buildFlowGraph({
    runs: [
      makeRun({
        runId: 'r-model',
        state: 'running',
        workerId: 'w1',
        providerScopeIds: ['scope-1'],
        activity: { kind: 'model_call', name: null },
      }),
      makeRun({
        runId: 'r-starting',
        state: 'running',
        workerId: 'w1',
        providerScopeIds: ['scope-1'],
        activity: null,
      }),
      makeRun({
        runId: 'r-wait-null',
        state: 'waiting',
        workerId: 'w1',
        providerScopeIds: ['scope-1'],
        activity: null,
      }),
      makeRun({
        runId: 'r-wait-model',
        state: 'waiting',
        workerId: 'w1',
        providerScopeIds: ['scope-1'],
        activity: { kind: 'model_call', name: null },
      }),
    ],
    workers: [makeWorker('w1')],
    providerScopes: [makeScope('scope-1')],
  });

  assert.deepEqual(graph.runsById.get('r-model')?.activity, { kind: 'model' });
  assert.deepEqual(graph.runsById.get('r-starting')?.activity, {
    kind: 'model',
  });
  assert.deepEqual(graph.runsById.get('r-wait-null')?.activity, {
    kind: 'none',
  });
  assert.deepEqual(graph.runsById.get('r-wait-model')?.activity, {
    kind: 'none',
  });
  assert.equal(graph.activeModelEdges.get('w1')?.get('scope-1'), 2);
});

test('lights active tool edges for sandbox, web, mcp and box activities', () => {
  const graph = buildFlowGraph({
    runs: [
      makeRun({
        runId: 'r-bash',
        state: 'running',
        workerId: 'w1',
        activity: { kind: 'tool', name: 'bash' },
      }),
      makeRun({
        runId: 'r-box',
        state: 'waiting',
        workerId: 'w1',
        activity: { kind: 'box', name: null },
      }),
      makeRun({
        runId: 'r-web',
        state: 'running',
        workerId: 'w1',
        activity: { kind: 'tool', name: 'web_fetch' },
      }),
      makeRun({
        runId: 'r-mcp',
        state: 'running',
        workerId: 'w1',
        activity: { kind: 'tool', name: 'mcp_github_list' },
      }),
    ],
    workers: [makeWorker('w1')],
    providerScopes: [],
  });

  assert.equal(graph.activeToolEdges.get('w1')?.get('sandbox'), 2);
  assert.equal(graph.activeToolEdges.get('w1')?.get('web'), 1);
  assert.equal(graph.activeToolEdges.get('w1')?.get('mcp'), 1);
});

test('lights a model edge for every matching scope in providerScopeIds', () => {
  const graph = buildFlowGraph({
    runs: [
      makeRun({
        runId: 'r-multi-scope',
        state: 'running',
        workerId: 'w1',
        providerScopeIds: ['scope-own', 'scope-unlisted', 'scope-shared'],
        activity: { kind: 'model_call', name: null },
      }),
    ],
    workers: [makeWorker('w1')],
    providerScopes: [makeScope('scope-own'), makeScope('scope-shared')],
  });

  assert.equal(graph.activeModelEdges.get('w1')?.get('scope-own'), 1);
  assert.equal(graph.activeModelEdges.get('w1')?.get('scope-shared'), 1);
  assert.equal(graph.activeModelEdges.get('w1')?.has('scope-unlisted'), false);
});

test('counts succeeded, failed and cancelled runs separately across all finished runs', () => {
  const runs = [
    makeRun({ runId: 'r-q', state: 'queued' }),
    makeRun({ runId: 'r-h', state: 'held' }),
    makeRun({ runId: 'r-p', state: 'preparing_box' }),
  ];
  for (let i = 0; i < 20; i += 1) {
    runs.push(
      makeRun({
        runId: `ok-${String(i)}`,
        state: 'finished',
        outcome: 'succeeded',
        finishedAt: `2026-01-01T00:00:${String(i).padStart(2, '0')}Z`,
      }),
    );
  }
  for (let i = 0; i < 6; i += 1) {
    runs.push(
      makeRun({
        runId: `fail-${String(i)}`,
        state: 'finished',
        outcome: 'failed',
        finishedAt: `2026-01-01T00:01:${String(i).padStart(2, '0')}Z`,
      }),
    );
  }
  for (let i = 0; i < 5; i += 1) {
    runs.push(
      makeRun({
        runId: `cancel-${String(i)}`,
        state: 'finished',
        outcome: 'cancelled',
        finishedAt: `2026-01-01T00:02:${String(i).padStart(2, '0')}Z`,
      }),
    );
  }

  const graph = buildFlowGraph({
    runs,
    workers: [],
    providerScopes: [],
  });

  assert.deepEqual(graph.counts, {
    waiting: 1,
    held: 2,
    parked: 0,
    succeeded: 20,
    failed: 6,
    cancelled: 5,
  });
  assert.equal(graph.results.length, 31);
});
