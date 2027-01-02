import assert from 'node:assert/strict';
import test from 'node:test';
import { buildFlowGraph } from '../src/components/live/flow-graph.ts';
import {
  FLOW_COLUMNS,
  layoutFlow,
  MAX_FINISHED,
} from '../src/components/live/flow-layout.ts';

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
  return [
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
    { name: 'results', box: layout.results },
  ];
}

test('lays out a busy board with no overlapping boxes, tools above models, fixed top results and clear bracket route', () => {
  const runs = [
    ...Array.from({ length: 14 }, (_, i) =>
      makeRun({
        runId: `q-${String(i)}`,
        applicationId: `app-${String((i % 5) + 1)}`,
        applicationName: `Application ${String((i % 5) + 1)}`,
        state: 'queued',
        queuedAt: `2026-01-01T00:00:${String(i).padStart(2, '0')}Z`,
      }),
    ),
    makeRun({
      runId: 'h-1',
      state: 'held',
      heldReason: 'provider_scope_cooling_down',
      providerScopeIds: ['scope-cooling'],
    }),
    makeRun({
      runId: 'h-2',
      state: 'held',
      heldReason: 'provider_scope_cooling_down',
      providerScopeIds: ['scope-cooling'],
    }),
    makeRun({
      runId: 'h-3',
      state: 'preparing_box',
      heldReason: 'box_preparation_in_progress',
    }),
    makeRun({
      runId: 'h-4',
      state: 'held',
      heldReason: 'no_compatible_worker',
    }),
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
    ...Array.from({ length: MAX_FINISHED + 3 }, (_, i) =>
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
  ];

  const graph = buildFlowGraph({ runs, workers, providerScopes });
  const layout = layoutFlow(graph);

  assert.ok(Number.isFinite(layout.width) && layout.width > 0);
  assert.ok(Number.isFinite(layout.height) && layout.height > 0);
  assert.equal(layout.workers.length, 3);
  assert.equal(layout.held.length, 3);
  assert.notEqual(layout.parked, undefined);
  assert.equal(layout.moreApps, 1);
  assert.notEqual(layout.workersToResults, undefined);

  assert.ok(
    Math.floor((layout.queue.w - 24) / 7.2) >=
      'No compatible job processor'.length,
    'queue column cuts "No compatible job processor"',
  );

  // Unknown tool must produce no active edge.
  assert.equal(
    layout.activeEdges.some(({ runId }) => runId === 'w3-r3'),
    false,
  );

  // Three fixed tool boxes come first, models follow below them.
  assert.deepEqual(
    layout.targets.slice(0, 3).map(({ target }) => target.id),
    ['tool:sandbox', 'tool:web', 'tool:mcp'],
  );
  const lastToolBottom = layout.targets[2].box.y + layout.targets[2].box.h;
  for (const { target, box } of layout.targets.slice(3)) {
    assert.equal(target.kind, 'model');
    assert.ok(box.y > lastToolBottom, 'model box sits above tool boxes');
  }

  // Results box sits at the top of the last column and contains all MAX_FINISHED dots.
  assert.equal(layout.results.x, FLOW_COLUMNS.results.x);
  assert.equal(layout.results.y, 36);
  const finishedDots = layout.drawnRuns.filter(
    ({ entry }) => entry.placement.kind === 'results',
  );
  assert.equal(finishedDots.length, MAX_FINISHED);
  for (const { at } of finishedDots) {
    assert.ok(
      at.x >= layout.results.x &&
        at.x <= layout.results.x + layout.results.w &&
        at.y >= layout.results.y &&
        at.y <= layout.results.y + layout.results.h,
      'finished dot overflows results box',
    );
  }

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
    layout.results.y + layout.results.h,
  );
  assert.ok(
    layout.workersToResults.routeY > betweenBottom,
    'workers-to-results route crosses a box',
  );
  assert.ok(
    layout.workersToResults.routeY < layout.height,
    'workers-to-results route falls outside canvas height',
  );
});

test('lays out an empty board with fixed tools and results, no NaN, and omits the workers-to-results line', () => {
  const emptyGraph = buildFlowGraph({
    runs: [],
    workers: [],
    providerScopes: [],
  });
  const emptyLayout = layoutFlow(emptyGraph);

  const fullResultsGraph = buildFlowGraph({
    runs: Array.from({ length: MAX_FINISHED }, (_, i) =>
      makeRun({
        runId: `fin-${String(i)}`,
        state: 'finished',
        outcome: 'succeeded',
        finishedAt: `2026-01-01T00:00:${String(i).padStart(2, '0')}Z`,
      }),
    ),
    workers: [],
    providerScopes: [],
  });
  const fullResultsLayout = layoutFlow(fullResultsGraph);

  assert.ok(Number.isFinite(emptyLayout.width) && emptyLayout.width > 0);
  assert.ok(Number.isFinite(emptyLayout.height) && emptyLayout.height > 0);
  assert.equal(emptyLayout.held.length, 0);
  assert.equal(emptyLayout.parked, undefined);
  assert.equal(emptyLayout.workers.length, 0);
  assert.equal(emptyLayout.runRows.length, 0);
  assert.deepEqual(
    emptyLayout.targets.map(({ target }) => target.id),
    ['tool:sandbox', 'tool:web', 'tool:mcp'],
  );
  assert.equal(emptyLayout.workersToResults, undefined);
  assert.equal(emptyLayout.drawnRuns.length, 0);
  assert.deepEqual(emptyLayout.results, fullResultsLayout.results);

  for (const { name, box } of allNodeBoxes(emptyLayout)) {
    assert.ok(
      Number.isFinite(box.x) &&
        Number.isFinite(box.y) &&
        Number.isFinite(box.w) &&
        Number.isFinite(box.h),
      `${name} has non-finite coordinates`,
    );
    assert.ok(box.y + box.h <= emptyLayout.height, `${name} exceeds height`);
  }
});

function edgeEndPoint(d) {
  const parts = d.trim().split(/\s+/);
  return {
    x: Number(parts[parts.length - 2]),
    y: Number(parts[parts.length - 1]),
  };
}

test('spreads multiple lines entering one model across its left edge in run row order', () => {
  const workers = [makeWorker('w1'), makeWorker('w2')];
  const runs = [
    makeRun({
      runId: 'r-top',
      state: 'running',
      workerId: 'w1',
      startedAt: '2026-01-01T00:00:01Z',
      model: 'claude-opus-4-6',
      activity: { kind: 'model_call', name: null },
    }),
    makeRun({
      runId: 'r-mid',
      state: 'running',
      workerId: 'w1',
      startedAt: '2026-01-01T00:00:02Z',
      model: 'claude-opus-4-6',
      activity: { kind: 'model_call', name: null },
    }),
    makeRun({
      runId: 'r-bot',
      state: 'running',
      workerId: 'w2',
      startedAt: '2026-01-01T00:00:03Z',
      model: 'claude-opus-4-6',
      activity: { kind: 'model_call', name: null },
    }),
    makeRun({
      runId: 'r-single',
      state: 'running',
      workerId: 'w2',
      startedAt: '2026-01-01T00:00:04Z',
      model: 'gpt-5',
      activity: { kind: 'model_call', name: null },
    }),
  ];

  const layout = layoutFlow(
    buildFlowGraph({ runs, workers, providerScopes: [] }),
  );
  const sharedModel = layout.targets.find(
    ({ target }) => target.id === 'model:named:claude-opus-4-6',
  );
  assert.notEqual(sharedModel, undefined);

  const rowOrder = ['r-top', 'r-mid', 'r-bot'];
  const rowYs = rowOrder.map(
    (id) => layout.runRows.find(({ entry }) => entry.run.runId === id)?.box.y,
  );
  assert.ok(rowYs[0] < rowYs[1] && rowYs[1] < rowYs[2]);

  const endPoints = rowOrder.map((id) => {
    const edge = layout.activeEdges.find(({ runId }) => runId === id);
    assert.notEqual(edge, undefined);
    return edgeEndPoint(edge.d);
  });

  for (const pt of endPoints) {
    assert.equal(pt.x, sharedModel.box.x);
    assert.ok(
      pt.y > sharedModel.box.y && pt.y < sharedModel.box.y + sharedModel.box.h,
      'entry point falls outside model box height',
    );
  }
  assert.ok(
    endPoints[0].y < endPoints[1].y && endPoints[1].y < endPoints[2].y,
    'entry points are not strictly ordered by run row vertical order',
  );

  // Single line keeps the default entry point.
  const singleModel = layout.targets.find(
    ({ target }) => target.id === 'model:named:gpt-5',
  );
  const singleEdge = layout.activeEdges.find(
    ({ runId }) => runId === 'r-single',
  );
  assert.notEqual(singleModel, undefined);
  assert.notEqual(singleEdge, undefined);
  assert.deepEqual(edgeEndPoint(singleEdge.d), {
    x: singleModel.box.x,
    y: singleModel.box.y + Math.min(singleModel.box.h / 2, 26),
  });
});
