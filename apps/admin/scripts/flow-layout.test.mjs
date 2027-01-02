import assert from 'node:assert/strict';
import test from 'node:test';
import { buildFlowGraph } from '../src/components/live/flow-graph.ts';
import { layoutFlow } from '../src/components/live/flow-layout.ts';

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
    model: 'claude-opus-4-6',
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

function makeWorker(instanceId, overrides = {}) {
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
    publishedSlots: 4,
    registrationAgeSeconds: 10,
    runsHeld: 0,
    slots: 4,
    ...overrides,
  };
}

function makeScope(id, overrides = {}) {
  return {
    cooldownUntil: null,
    credentials: [{ kind: 'api_key', name: id }],
    id,
    maxConcurrent: 5,
    permitsInUse: 0,
    ...overrides,
  };
}

function boxesOverlap(a, b) {
  return !(
    a.x + a.w <= b.x ||
    b.x + b.w <= a.x ||
    a.y + a.h <= b.y ||
    b.y + b.h <= a.y
  );
}

function allNodeBoxes(layout) {
  const boxes = [
    ...layout.apps.map(({ app, box }) => ({ name: `app:${app.id}`, box })),
    { name: 'queue', box: layout.queue },
    ...layout.held.map(({ group, box }) => ({
      name: `held:${group.reason ?? 'null'}`,
      box,
    })),
    ...(layout.parked === undefined
      ? []
      : [{ name: 'parked', box: layout.parked }]),
    ...layout.workers.map(({ worker, box }) => ({
      name: `worker:${worker.instanceId}`,
      box,
    })),
    ...layout.runRows.map(({ entry, box }) => ({
      name: `run:${entry.run.runId}`,
      box,
    })),
    ...layout.targets.map(({ target, box }) => ({
      name: `target:${target.id}`,
      box,
    })),
    ...layout.accounts.map(({ scope, box }) => ({
      name: `account:${scope.id}`,
      box,
    })),
    { name: 'results', box: layout.results },
  ];
  return boxes;
}

test('lays out a busy board with no overlapping boxes and all elements inside height', () => {
  const runs = [
    // Queued runs across 5 applications (triggers moreApps)
    ...Array.from({ length: 12 }, (_, i) =>
      makeRun({
        runId: `q-${String(i)}`,
        applicationId: `app-${String((i % 5) + 1)}`,
        applicationName: `Application ${String((i % 5) + 1)}`,
        state: 'queued',
        queuedAt: `2026-01-01T00:00:${String(i).padStart(2, '0')}Z`,
      }),
    ),
    // Held runs grouped by 3 reasons including null and preparing_box
    makeRun({
      runId: 'h-1',
      state: 'held',
      heldReason: 'provider_scope_cooling_down',
    }),
    makeRun({
      runId: 'h-2',
      state: 'held',
      heldReason: 'provider_scope_cooling_down',
    }),
    makeRun({
      runId: 'h-3',
      state: 'preparing_box',
      heldReason: 'box_preparation_in_progress',
    }),
    makeRun({
      runId: 'h-4',
      state: 'held',
      heldReason: null,
    }),
    // Parked runs
    makeRun({
      runId: 'p-1',
      state: 'needs_attention',
      workerId: null,
    }),
    makeRun({
      runId: 'p-2',
      state: 'waiting_approval',
      workerId: 'w-missing',
    }),
    // Worker 1 (draining) with 3 runs
    makeRun({
      runId: 'w1-r1',
      applicationId: 'app-1',
      applicationName: 'Application 1',
      state: 'running',
      workerId: 'w1',
      startedAt: '2026-01-01T00:00:01Z',
      model: 'claude-opus-4-6',
      providerScopeIds: ['scope-1', 'scope-shared'],
      activity: { kind: 'model_call', name: null },
    }),
    makeRun({
      runId: 'w1-r2',
      applicationId: 'app-2',
      applicationName: 'Application 2',
      state: 'running',
      workerId: 'w1',
      startedAt: '2026-01-01T00:00:02Z',
      activity: { kind: 'tool', name: 'bash' },
    }),
    makeRun({
      runId: 'w1-r3',
      applicationId: 'app-3',
      applicationName: 'Application 3',
      state: 'running',
      workerId: 'w1',
      startedAt: '2026-01-01T00:00:03Z',
      activity: { kind: 'subagent', name: null },
    }),
    // Worker 2 has 0 runs (stays visible)
    // Worker 3 with 5 runs (unknown model, tools, box, waiting_approval, needs_attention)
    makeRun({
      runId: 'w3-r1',
      applicationId: 'app-1',
      applicationName: 'Application 1',
      state: 'running',
      workerId: 'w3',
      startedAt: '2026-01-01T00:00:04Z',
      model: null,
      providerScopeIds: ['scope-2'],
      activity: { kind: 'model_call', name: null },
    }),
    makeRun({
      runId: 'w3-r2',
      applicationId: 'app-2',
      applicationName: 'Application 2',
      state: 'running',
      workerId: 'w3',
      startedAt: '2026-01-01T00:00:05Z',
      activity: { kind: 'tool', name: 'web_fetch' },
    }),
    makeRun({
      runId: 'w3-r3',
      applicationId: 'app-4',
      applicationName: 'Application 4',
      state: 'running',
      workerId: 'w3',
      startedAt: '2026-01-01T00:00:06Z',
      activity: { kind: 'tool', name: 'custom_local_tool' },
    }),
    makeRun({
      runId: 'w3-r4',
      applicationId: 'app-5',
      applicationName: 'Application 5',
      state: 'waiting',
      workerId: 'w3',
      startedAt: '2026-01-01T00:00:07Z',
      activity: { kind: 'box', name: null },
    }),
    makeRun({
      runId: 'w3-r5',
      applicationId: 'app-1',
      applicationName: 'Application 1',
      state: 'waiting_approval',
      workerId: 'w3',
      startedAt: '2026-01-01T00:00:08Z',
    }),
    // Finished runs
    ...Array.from({ length: 15 }, (_, i) =>
      makeRun({
        runId: `fin-${String(i)}`,
        state: 'finished',
        outcome:
          i % 3 === 0 ? 'succeeded' : i % 3 === 1 ? 'failed' : 'cancelled',
        finishedAt: `2026-01-01T00:01:${String(i).padStart(2, '0')}Z`,
      }),
    ),
  ];

  const workers = [
    makeWorker('w1', { draining: true, slots: 4 }),
    makeWorker('w2', { slots: 4 }),
    makeWorker('w3', { slots: 6 }),
  ];

  const providerScopes = [
    makeScope('scope-1', { permitsInUse: 2 }),
    makeScope('scope-shared', { permitsInUse: 1 }),
    makeScope('scope-2', { permitsInUse: 1 }),
    makeScope('scope-cooling', {
      permitsInUse: 0,
      cooldownUntil: '2026-01-01T00:10:00Z',
    }),
    makeScope('scope-idle-1', { permitsInUse: 0, cooldownUntil: null }),
    makeScope('scope-idle-2', { permitsInUse: 0, cooldownUntil: null }),
  ];

  const graph = buildFlowGraph({ runs, workers, providerScopes });
  const layout = layoutFlow(graph);

  assert.ok(Number.isFinite(layout.width) && layout.width > 0);
  assert.ok(Number.isFinite(layout.height) && layout.height > 0);
  assert.equal(layout.workers.length, 3);
  assert.equal(layout.held.length, 3);
  assert.notEqual(layout.parked, undefined);
  assert.equal(layout.moreApps, 1);
  assert.notEqual(layout.idleAccountsY, undefined);
  assert.notEqual(layout.workersToResultsPath, undefined);

  const boxes = allNodeBoxes(layout);
  for (const { name, box } of boxes) {
    assert.ok(
      Number.isFinite(box.x) &&
        Number.isFinite(box.y) &&
        Number.isFinite(box.w) &&
        Number.isFinite(box.h),
      `${name} has non-finite coordinates`,
    );
    assert.ok(box.w > 0 && box.h > 0, `${name} has non-positive size`);
    assert.ok(
      box.x >= 0 && box.x + box.w <= layout.width,
      `${name} exceeds width`,
    );
    assert.ok(
      box.y >= 0 && box.y + box.h <= layout.height,
      `${name} exceeds height`,
    );
  }

  for (let i = 0; i < boxes.length; i += 1) {
    for (let j = i + 1; j < boxes.length; j += 1) {
      assert.equal(
        boxesOverlap(boxes[i].box, boxes[j].box),
        false,
        `${boxes[i].name} overlaps ${boxes[j].name}`,
      );
    }
  }

  for (const { entry, at } of layout.drawnRuns) {
    assert.ok(
      Number.isFinite(at.x) &&
        Number.isFinite(at.y) &&
        at.x >= 0 &&
        at.x <= layout.width &&
        at.y >= 0 &&
        at.y <= layout.height,
      `dot for ${entry.run.runId} falls outside canvas`,
    );
  }

  const betweenBottom = Math.max(
    ...layout.workers.map(({ box }) => box.y + box.h),
    ...layout.runRows.map(({ box }) => box.y + box.h),
    ...layout.targets.map(({ box }) => box.y + box.h),
  );
  assert.ok(
    layout.results.y + 26 > betweenBottom,
    'workers-to-results route crosses intermediate columns',
  );
});

test('lays out an empty board without NaN and omits the workers-to-results line', () => {
  const graph = buildFlowGraph({
    runs: [],
    workers: [],
    providerScopes: [],
  });
  const layout = layoutFlow(graph);

  assert.ok(Number.isFinite(layout.width) && layout.width > 0);
  assert.ok(Number.isFinite(layout.height) && layout.height > 0);
  assert.equal(layout.held.length, 0);
  assert.equal(layout.parked, undefined);
  assert.equal(layout.workers.length, 0);
  assert.equal(layout.runRows.length, 0);
  assert.equal(layout.targets.length, 0);
  assert.equal(layout.accounts.length, 0);
  assert.equal(layout.idleAccountsY, undefined);
  assert.equal(layout.workersToResultsPath, undefined);
  assert.equal(layout.drawnRuns.length, 0);

  for (const { name, box } of allNodeBoxes(layout)) {
    assert.ok(
      Number.isFinite(box.x) &&
        Number.isFinite(box.y) &&
        Number.isFinite(box.w) &&
        Number.isFinite(box.h),
      `${name} has non-finite coordinates`,
    );
    assert.ok(box.y + box.h <= layout.height, `${name} exceeds height`);
  }
});
