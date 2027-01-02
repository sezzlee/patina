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

function makeScope(id, overrides = {}) {
  return {
    cooldownUntil: null,
    credentials: [{ kind: 'api_key', name: id }],
    id,
    maxConcurrent: 4,
    permitsInUse: 1,
    ...overrides,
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
    { id: 'app-b', name: 'Shared', activeCount: 2, slot: 0 },
    { id: 'app-a', name: 'Shared', activeCount: 1, slot: 1 },
  ]);
  assert.equal(graph.moreApps, 0);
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
  assert.deepEqual(graph.runsById.get('r-held')?.placement, {
    kind: 'held',
    reason: 'box_capacity_full',
  });
  assert.deepEqual(graph.runsById.get('r-attention')?.placement, {
    kind: 'parked',
  });
  assert.deepEqual(graph.runsById.get('r-mcp-wait')?.placement, {
    kind: 'parked',
  });
  assert.deepEqual(
    graph.queue.map(({ run }) => run.runId),
    ['r-queued'],
  );
  assert.deepEqual(
    graph.parked.map(({ run }) => run.runId),
    ['r-attention', 'r-mcp-wait'],
  );
  assert.equal(graph.counts.waiting, 1);
  assert.equal(graph.counts.held, 1);
  assert.equal(graph.counts.parked, 2);
  assert.deepEqual(graph.targets, [
    { kind: 'tool', id: 'tool:sandbox', group: 'sandbox', count: 0 },
    { kind: 'tool', id: 'tool:web', group: 'web', count: 0 },
    { kind: 'tool', id: 'tool:mcp', group: 'mcp', count: 0 },
  ]);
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
    providerScopes: [makeScope('scope-1', { permitsInUse: 0 })],
  });

  assert.deepEqual(graph.runsById.get('r-orphan')?.placement, {
    kind: 'parked',
  });
  assert.deepEqual(graph.runsById.get('r-orphan')?.target, { kind: 'none' });
  assert.equal(graph.queue.length, 0);
  assert.equal(graph.parked.length, 1);
  assert.equal(graph.counts.parked, 1);
  assert.equal(graph.targets.filter(({ kind }) => kind === 'model').length, 0);
});

test('groups held and preparing_box runs by heldReason, attaches affected scopes only for provider holds', () => {
  const scopeCool = makeScope('scope-cool', {
    cooldownUntil: '2026-01-01T00:05:00Z',
  });
  const scopeFull = makeScope('scope-full', { permitsInUse: 4 });
  const graph = buildFlowGraph({
    runs: [
      makeRun({
        runId: 'r-queued',
        state: 'queued',
        queuedAt: '2026-01-01T00:00:01Z',
      }),
      makeRun({
        runId: 'r-null',
        state: 'held',
        heldReason: null,
        providerScopeIds: ['scope-cool'],
        queuedAt: '2026-01-01T00:00:02Z',
      }),
      makeRun({
        runId: 'r-cool-1',
        state: 'held',
        heldReason: 'provider_scope_cooling_down',
        providerScopeIds: ['scope-cool', 'scope-unlisted'],
        queuedAt: '2026-01-01T00:00:03Z',
      }),
      makeRun({
        runId: 'r-box-1',
        state: 'preparing_box',
        heldReason: 'box_preparation_in_progress',
        providerScopeIds: ['scope-full'],
        queuedAt: '2026-01-01T00:00:04Z',
      }),
      makeRun({
        runId: 'r-box-2',
        state: 'held',
        heldReason: 'box_preparation_in_progress',
        queuedAt: '2026-01-01T00:00:05Z',
      }),
      makeRun({
        runId: 'r-full-1',
        state: 'held',
        heldReason: 'provider_scope_full',
        providerScopeIds: ['scope-full', 'scope-full'],
        queuedAt: '2026-01-01T00:00:06Z',
      }),
    ],
    workers: [],
    providerScopes: [scopeCool, scopeFull],
  });

  assert.deepEqual(
    graph.queue.map(({ run }) => run.runId),
    ['r-queued'],
  );
  assert.deepEqual(
    graph.heldGroups.map(({ reason, runs, scopes }) => ({
      reason,
      runIds: runs.map(({ run }) => run.runId),
      scopeIds: scopes.map(({ id }) => id),
    })),
    [
      {
        reason: 'box_preparation_in_progress',
        runIds: ['r-box-1', 'r-box-2'],
        scopeIds: [],
      },
      {
        reason: 'provider_scope_cooling_down',
        runIds: ['r-cool-1'],
        scopeIds: ['scope-cool'],
      },
      {
        reason: 'provider_scope_full',
        runIds: ['r-full-1'],
        scopeIds: ['scope-full'],
      },
      { reason: null, runIds: ['r-null'], scopeIds: [] },
    ],
  );
  assert.equal(graph.counts.waiting, 1);
  assert.equal(graph.counts.held, 5);
});

test('classifies running subagent and workflow runs without targeting a model or tool', () => {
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
    providerScopes: [makeScope('scope-1', { permitsInUse: 0 })],
  });

  assert.deepEqual(graph.runsById.get('r-sub')?.activity, { kind: 'subagent' });
  assert.deepEqual(graph.runsById.get('r-wf')?.activity, { kind: 'workflow' });
  assert.deepEqual(graph.runsById.get('r-sub')?.target, { kind: 'none' });
  assert.deepEqual(graph.runsById.get('r-wf')?.target, { kind: 'none' });
  assert.deepEqual(graph.targets, [
    { kind: 'tool', id: 'tool:sandbox', group: 'sandbox', count: 0 },
    { kind: 'tool', id: 'tool:web', group: 'web', count: 0 },
    { kind: 'tool', id: 'tool:mcp', group: 'mcp', count: 0 },
  ]);
});

test('always emits three fixed tool boxes first, counts box in workspace, drops unknown tool targets, and shares model nodes', () => {
  const graph = buildFlowGraph({
    runs: [
      makeRun({
        runId: 'r-1',
        state: 'running',
        workerId: 'w1',
        startedAt: '2026-01-01T00:00:01Z',
        model: 'claude-opus-4-6',
        activity: { kind: 'model_call', name: null },
      }),
      makeRun({
        runId: 'r-2',
        state: 'running',
        workerId: 'w1',
        startedAt: '2026-01-01T00:00:02Z',
        model: 'claude-opus-4-6',
        activity: null,
      }),
      makeRun({
        runId: 'r-3',
        state: 'running',
        workerId: 'w1',
        startedAt: '2026-01-01T00:00:03Z',
        model: null,
        activity: { kind: 'model_call', name: null },
      }),
      makeRun({
        runId: 'r-4',
        state: 'running',
        workerId: 'w1',
        startedAt: '2026-01-01T00:00:04Z',
        activity: { kind: 'tool', name: 'bash' },
      }),
      makeRun({
        runId: 'r-5',
        state: 'running',
        workerId: 'w1',
        startedAt: '2026-01-01T00:00:05Z',
        activity: { kind: 'tool', name: 'web_fetch' },
      }),
      makeRun({
        runId: 'r-6',
        state: 'running',
        workerId: 'w1',
        startedAt: '2026-01-01T00:00:06Z',
        activity: { kind: 'tool', name: 'mcp_github_list' },
      }),
      makeRun({
        runId: 'r-7',
        state: 'running',
        workerId: 'w1',
        startedAt: '2026-01-01T00:00:07Z',
        activity: { kind: 'tool', name: 'custom_local_tool' },
      }),
      makeRun({
        runId: 'r-8',
        state: 'waiting',
        workerId: 'w1',
        startedAt: '2026-01-01T00:00:08Z',
        activity: { kind: 'box', name: null },
      }),
      makeRun({
        runId: 'r-9',
        state: 'waiting',
        workerId: 'w1',
        startedAt: '2026-01-01T00:00:09Z',
        model: 'gpt-5',
        activity: null,
      }),
    ],
    workers: [makeWorker('w1', 10)],
    providerScopes: [],
  });

  assert.deepEqual(graph.targets, [
    { kind: 'tool', id: 'tool:sandbox', group: 'sandbox', count: 2 },
    { kind: 'tool', id: 'tool:web', group: 'web', count: 1 },
    { kind: 'tool', id: 'tool:mcp', group: 'mcp', count: 1 },
    {
      kind: 'model',
      id: 'model:named:claude-opus-4-6',
      model: 'claude-opus-4-6',
      count: 2,
      scopes: [],
      slot: 0,
      idle: false,
    },
    {
      kind: 'model',
      id: 'model:unknown',
      model: null,
      count: 1,
      scopes: [],
      slot: 1,
      idle: false,
    },
  ]);
  assert.deepEqual(graph.runsById.get('r-7')?.activity, {
    kind: 'tool',
    group: null,
  });
  assert.deepEqual(graph.runsById.get('r-7')?.target, { kind: 'none' });
  assert.deepEqual(graph.runsById.get('r-8')?.target, {
    kind: 'tool',
    nodeId: 'tool:sandbox',
    group: 'sandbox',
  });
  assert.deepEqual(graph.runsById.get('r-9')?.target, { kind: 'none' });
});

test('attaches unique listed provider scopes to the model node in first-seen order', () => {
  const scopeOwn = makeScope('scope-own');
  const scopeShared = makeScope('scope-shared');
  const graph = buildFlowGraph({
    runs: [
      makeRun({
        runId: 'r-multi-scope',
        state: 'running',
        workerId: 'w1',
        model: 'claude-opus-4-6',
        providerScopeIds: [
          'scope-own',
          'scope-unlisted',
          'scope-shared',
          'scope-own',
        ],
        activity: { kind: 'model_call', name: null },
      }),
    ],
    workers: [makeWorker('w1')],
    providerScopes: [scopeOwn, scopeShared],
  });

  const modelNode = graph.targets.find(
    (target) => target.id === 'model:named:claude-opus-4-6',
  );
  assert.deepEqual(modelNode, {
    kind: 'model',
    id: 'model:named:claude-opus-4-6',
    model: 'claude-opus-4-6',
    count: 1,
    scopes: [scopeOwn, scopeShared],
    slot: 0,
    idle: false,
  });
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
