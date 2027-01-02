import assert from 'node:assert/strict';
import test from 'node:test';
import { buildFlowGraph } from '../src/components/live/flow-graph.ts';
import { layoutFlow } from '../src/components/live/flow-layout.ts';
import {
  advanceFlowMemory,
  MIN_STEP_MS,
  RETENTION_MS,
  settleFlowHeight,
} from '../src/components/live/flow-memory.ts';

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
    publishedSlots: 6,
    registrationAgeSeconds: 10,
    runsHeld: 0,
    slots: 6,
    ...overrides,
  };
}

function makeScope(id, overrides = {}) {
  return {
    cooldownUntil: null,
    credentials: [{ kind: 'api_key', name: id }],
    id,
    maxConcurrent: 5,
    permitsInUse: 1,
    ...overrides,
  };
}

function stepBoard(prev, board, nowMs, options) {
  const mem = advanceFlowMemory(prev, board, nowMs, options);
  const graph = buildFlowGraph(mem.graphInput);
  const rawLayout = layoutFlow(graph, mem.reserved);
  const settled = settleFlowHeight(mem, rawLayout, nowMs);
  return {
    memory: settled.memory,
    graph,
    layout: settled.layout,
    nextChangeAtMs: settled.nextChangeAtMs,
  };
}

function boxIndex(layout) {
  const map = new Map();
  for (const { app, box } of layout.apps) map.set(`app:${app.id}`, box);
  map.set('queue', layout.queue);
  for (const { group, box } of layout.held) {
    map.set(`held:${group.reason ?? 'null'}`, box);
  }
  if (layout.parked !== undefined) map.set('parked', layout.parked);
  for (const { worker, box } of layout.workers) {
    map.set(`worker:${worker.instanceId}`, box);
  }
  for (const { entry, box } of layout.runRows) {
    map.set(`run:${entry.run.runId}`, box);
  }
  for (const { target, box } of layout.targets) {
    map.set(`target:${target.id}`, box);
  }
  map.set('results', layout.results);
  return map;
}

test('holds a step shorter than 1500 ms, jumps straight to the latest state, and removes gone runs at once', () => {
  const workers = [makeWorker('w1')];
  const s0 = stepBoard(
    undefined,
    {
      runs: [
        makeRun({
          runId: 'r1',
          state: 'running',
          workerId: 'w1',
          model: 'claude-opus-4-6',
          activity: { kind: 'model_call', name: null },
        }),
      ],
      workers,
      providerScopes: [],
    },
    0,
  );
  assert.deepEqual(s0.graph.runsById.get('r1')?.target, {
    kind: 'model',
    nodeId: 'model:named:claude-opus-4-6',
    model: 'claude-opus-4-6',
  });
  assert.equal(s0.nextChangeAtMs, undefined);

  // Intermediate step at 400 ms is held.
  const s1 = stepBoard(
    s0.memory,
    {
      runs: [
        makeRun({
          runId: 'r1',
          state: 'running',
          workerId: 'w1',
          model: 'claude-opus-4-6',
          activity: { kind: 'tool', name: 'bash' },
        }),
      ],
      workers,
      providerScopes: [],
    },
    400,
  );
  assert.equal(s1.graph.runsById.get('r1')?.target.kind, 'model');
  assert.equal(
    s1.graph.targets.find(({ id }) => id === 'tool:sandbox')?.count,
    0,
  );
  assert.equal(
    s1.graph.targets.find(({ id }) => id === 'model:named:claude-opus-4-6')
      ?.count,
    1,
  );
  assert.equal(s1.nextChangeAtMs, MIN_STEP_MS);

  // Another change at 900 ms updates latest; at 1499 ms still shows model_call.
  const latestBoard = {
    runs: [
      makeRun({
        runId: 'r1',
        state: 'running',
        workerId: 'w1',
        model: 'claude-opus-4-6',
        activity: { kind: 'tool', name: 'web_fetch' },
      }),
    ],
    workers,
    providerScopes: [],
  };
  const s2 = stepBoard(s1.memory, latestBoard, 900);
  const s3 = stepBoard(s2.memory, latestBoard, MIN_STEP_MS - 1);
  assert.equal(s3.graph.runsById.get('r1')?.target.kind, 'model');
  assert.equal(s3.nextChangeAtMs, MIN_STEP_MS);

  // At 1500 ms it jumps straight to web_fetch, skipping bash.
  const s4 = stepBoard(s3.memory, latestBoard, MIN_STEP_MS);
  assert.deepEqual(s4.graph.runsById.get('r1')?.target, {
    kind: 'tool',
    nodeId: 'tool:web',
    group: 'web',
  });
  assert.equal(
    s4.graph.targets.find(({ id }) => id === 'tool:sandbox')?.count,
    0,
  );
  assert.equal(s4.graph.targets.find(({ id }) => id === 'tool:web')?.count, 1);

  // Leaving the board removes the run immediately, without waiting 1500 ms.
  const s5 = stepBoard(
    s4.memory,
    { runs: [], workers, providerScopes: [] },
    MIN_STEP_MS + 200,
  );
  assert.equal(s5.graph.runsById.has('r1'), false);
  assert.equal(s5.graph.targets.find(({ id }) => id === 'tool:web')?.count, 0);
});

test('keeps a run in its row when one above it finishes and gives the freed row to the next run', () => {
  const workers = [makeWorker('w1')];
  const r1 = makeRun({
    runId: 'r1',
    state: 'running',
    workerId: 'w1',
    startedAt: '2026-01-01T00:00:01Z',
  });
  const r2 = makeRun({
    runId: 'r2',
    state: 'running',
    workerId: 'w1',
    startedAt: '2026-01-01T00:00:02Z',
  });
  const r3 = makeRun({
    runId: 'r3',
    state: 'running',
    workerId: 'w1',
    startedAt: '2026-01-01T00:00:03Z',
  });

  const s0 = stepBoard(
    undefined,
    { runs: [r1, r2, r3], workers, providerScopes: [] },
    0,
  );
  const rowOf = (step, id) =>
    step.layout.runRows.find(({ entry }) => entry.run.runId === id);

  assert.equal(rowOf(s0, 'r1')?.row, 0);
  assert.equal(rowOf(s0, 'r2')?.row, 1);
  assert.equal(rowOf(s0, 'r3')?.row, 2);
  const r2Y = rowOf(s0, 'r2')?.box.y;
  const r3Y = rowOf(s0, 'r3')?.box.y;

  // r1 finishes and leaves the worker; r2 and r3 keep their rows and y coordinates.
  const s1 = stepBoard(
    s0.memory,
    {
      runs: [
        { ...r1, state: 'finished', outcome: 'succeeded', workerId: null },
        r2,
        r3,
      ],
      workers,
      providerScopes: [],
    },
    2_000,
  );
  assert.equal(rowOf(s1, 'r2')?.row, 1);
  assert.equal(rowOf(s1, 'r3')?.row, 2);
  assert.equal(rowOf(s1, 'r2')?.box.y, r2Y);
  assert.equal(rowOf(s1, 'r3')?.box.y, r3Y);

  // Next run takes the lowest free row (0); rows above or below stay put.
  const r4 = makeRun({
    runId: 'r4',
    state: 'running',
    workerId: 'w1',
    startedAt: '2026-01-01T00:00:04Z',
  });
  const s2 = stepBoard(
    s1.memory,
    { runs: [r2, r3, r4], workers, providerScopes: [] },
    2_500,
  );
  assert.equal(rowOf(s2, 'r4')?.row, 0);
  assert.equal(rowOf(s2, 'r2')?.row, 1);
  assert.equal(rowOf(s2, 'r3')?.row, 2);
  assert.equal(rowOf(s2, 'r2')?.box.y, r2Y);
  assert.equal(rowOf(s2, 'r3')?.box.y, r3Y);
});

test('keeps an unused model dimmed in place for 30 seconds with remembered scopes, then frees its slot', () => {
  const workers = [makeWorker('w1')];
  const scopeA = makeScope('scope-a');
  const scopeB = makeScope('scope-b');
  const scopeC = makeScope('scope-c');
  const providerScopes = [scopeA, scopeB, scopeC];

  const r1 = makeRun({
    runId: 'r1',
    state: 'running',
    workerId: 'w1',
    startedAt: '2026-01-01T00:00:01Z',
    model: 'model-a',
    providerScopeIds: ['scope-b', 'scope-a'],
    activity: { kind: 'model_call', name: null },
  });
  const r2 = makeRun({
    runId: 'r2',
    state: 'running',
    workerId: 'w1',
    startedAt: '2026-01-01T00:00:02Z',
    model: 'model-b',
    providerScopeIds: ['scope-c'],
    activity: { kind: 'model_call', name: null },
  });

  const s0 = stepBoard(
    undefined,
    { runs: [r1, r2], workers, providerScopes },
    0,
  );
  const modelTarget = (step, id) =>
    step.layout.targets.find(({ target }) => target.id === id);

  assert.equal(modelTarget(s0, 'model:named:model-a')?.target.slot, 0);
  assert.equal(modelTarget(s0, 'model:named:model-b')?.target.slot, 1);
  const modelAY = modelTarget(s0, 'model:named:model-a')?.box.y;
  const modelBY = modelTarget(s0, 'model:named:model-b')?.box.y;

  // At 2000 ms, r1 switches to a tool so model-a becomes unused.
  const unusedBoard = {
    runs: [{ ...r1, activity: { kind: 'tool', name: 'bash' } }, r2],
    workers,
    providerScopes,
  };
  const s1 = stepBoard(s0.memory, unusedBoard, 2_000);
  const idleA = modelTarget(s1, 'model:named:model-a');
  assert.notEqual(idleA, undefined);
  assert.equal(idleA?.target.kind, 'model');
  assert.equal(idleA?.target.idle, true);
  assert.equal(idleA?.target.count, 0);
  assert.equal(idleA?.box.y, modelAY);
  assert.deepEqual(
    idleA?.target.scopes.map(({ id }) => id),
    ['scope-b', 'scope-a'],
  );
  assert.equal(s1.nextChangeAtMs, 2_000 + RETENTION_MS);

  // Just before 30 s, model-a is still shown dimmed at slot 0.
  const s2 = stepBoard(s1.memory, unusedBoard, 2_000 + RETENTION_MS - 1);
  assert.notEqual(modelTarget(s2, 'model:named:model-a'), undefined);

  // At 30 s, model-a leaves while model-b keeps its slot and y position.
  const s3 = stepBoard(s2.memory, unusedBoard, 2_000 + RETENTION_MS);
  assert.equal(modelTarget(s3, 'model:named:model-a'), undefined);
  assert.equal(modelTarget(s3, 'model:named:model-b')?.target.slot, 1);
  assert.equal(modelTarget(s3, 'model:named:model-b')?.box.y, modelBY);

  // A new model takes the freed slot 0 while model-b remains at slot 1.
  const r3 = makeRun({
    runId: 'r3',
    state: 'running',
    workerId: 'w1',
    startedAt: '2026-01-01T00:00:03Z',
    model: 'model-c',
    providerScopeIds: ['scope-a'],
    activity: { kind: 'model_call', name: null },
  });
  const s4 = stepBoard(
    s3.memory,
    { runs: [r2, r3], workers, providerScopes },
    2_000 + RETENTION_MS + 1_000,
  );
  assert.equal(modelTarget(s4, 'model:named:model-c')?.target.slot, 0);
  assert.equal(modelTarget(s4, 'model:named:model-c')?.box.y, modelAY);
  assert.equal(modelTarget(s4, 'model:named:model-b')?.box.y, modelBY);
});

test('keeps application slots while present and held groups in first-seen order', () => {
  const s0 = stepBoard(
    undefined,
    {
      runs: [
        makeRun({
          runId: 'a1-1',
          applicationId: 'app-1',
          applicationName: 'App A',
          state: 'queued',
        }),
        makeRun({
          runId: 'a1-2',
          applicationId: 'app-1',
          applicationName: 'App A',
          state: 'queued',
        }),
        makeRun({
          runId: 'a2-1',
          applicationId: 'app-2',
          applicationName: 'App B',
          state: 'queued',
        }),
        makeRun({
          runId: 'a3-1',
          applicationId: 'app-3',
          applicationName: 'App C',
          state: 'queued',
        }),
        makeRun({
          runId: 'a4-1',
          applicationId: 'app-4',
          applicationName: 'App D',
          state: 'queued',
        }),
        makeRun({
          runId: 'h-box',
          applicationId: 'app-5',
          applicationName: 'App E',
          state: 'held',
          heldReason: 'box_capacity_full',
        }),
      ],
      workers: [],
      providerScopes: [],
    },
    0,
  );
  assert.deepEqual(
    s0.graph.apps.map(({ id, slot }) => [id, slot]),
    [
      ['app-1', 0],
      ['app-2', 1],
      ['app-3', 2],
      ['app-4', 3],
    ],
  );
  assert.equal(s0.graph.moreApps, 1);

  // app-2 only has a finished run now, so it still keeps slot 1.
  // A larger held group appears, but box_capacity_full keeps first place.
  const s1 = stepBoard(
    s0.memory,
    {
      runs: [
        makeRun({
          runId: 'a1-1',
          applicationId: 'app-1',
          applicationName: 'App A',
          state: 'queued',
        }),
        makeRun({
          runId: 'a2-1',
          applicationId: 'app-2',
          applicationName: 'App B',
          state: 'finished',
          outcome: 'succeeded',
        }),
        makeRun({
          runId: 'a3-1',
          applicationId: 'app-3',
          applicationName: 'App C',
          state: 'queued',
        }),
        makeRun({
          runId: 'a4-1',
          applicationId: 'app-4',
          applicationName: 'App D',
          state: 'queued',
        }),
        makeRun({
          runId: 'h-box',
          applicationId: 'app-5',
          applicationName: 'App E',
          state: 'held',
          heldReason: 'box_capacity_full',
        }),
        makeRun({
          runId: 'h-cool-1',
          applicationId: 'app-5',
          applicationName: 'App E',
          state: 'held',
          heldReason: 'provider_scope_cooling_down',
        }),
        makeRun({
          runId: 'h-cool-2',
          applicationId: 'app-5',
          applicationName: 'App E',
          state: 'held',
          heldReason: 'provider_scope_cooling_down',
        }),
        makeRun({
          runId: 'a6-1',
          applicationId: 'app-6',
          applicationName: 'App F',
          state: 'queued',
        }),
        makeRun({
          runId: 'a6-2',
          applicationId: 'app-6',
          applicationName: 'App F',
          state: 'queued',
        }),
        makeRun({
          runId: 'a6-3',
          applicationId: 'app-6',
          applicationName: 'App F',
          state: 'queued',
        }),
        makeRun({
          runId: 'a6-4',
          applicationId: 'app-6',
          applicationName: 'App F',
          state: 'queued',
        }),
      ],
      workers: [],
      providerScopes: [],
    },
    2_000,
  );
  assert.deepEqual(
    s1.graph.apps.map(({ id, slot }) => [id, slot]),
    [
      ['app-1', 0],
      ['app-2', 1],
      ['app-3', 2],
      ['app-4', 3],
    ],
  );
  assert.deepEqual(
    s1.graph.heldGroups.map(({ reason }) => reason),
    ['box_capacity_full', 'provider_scope_cooling_down'],
  );

  // When app-2 leaves completely, undrawn app-6 (4 active > app-5's 3 active) takes slot 1.
  const s2 = stepBoard(
    s1.memory,
    {
      runs: [
        makeRun({
          runId: 'a1-1',
          applicationId: 'app-1',
          applicationName: 'App A',
          state: 'queued',
        }),
        makeRun({
          runId: 'a3-1',
          applicationId: 'app-3',
          applicationName: 'App C',
          state: 'queued',
        }),
        makeRun({
          runId: 'a4-1',
          applicationId: 'app-4',
          applicationName: 'App D',
          state: 'queued',
        }),
        makeRun({
          runId: 'h-box',
          applicationId: 'app-5',
          applicationName: 'App E',
          state: 'held',
          heldReason: 'box_capacity_full',
        }),
        makeRun({
          runId: 'h-cool-1',
          applicationId: 'app-5',
          applicationName: 'App E',
          state: 'held',
          heldReason: 'provider_scope_cooling_down',
        }),
        makeRun({
          runId: 'h-cool-2',
          applicationId: 'app-5',
          applicationName: 'App E',
          state: 'held',
          heldReason: 'provider_scope_cooling_down',
        }),
        makeRun({
          runId: 'a6-1',
          applicationId: 'app-6',
          applicationName: 'App F',
          state: 'queued',
        }),
        makeRun({
          runId: 'a6-2',
          applicationId: 'app-6',
          applicationName: 'App F',
          state: 'queued',
        }),
        makeRun({
          runId: 'a6-3',
          applicationId: 'app-6',
          applicationName: 'App F',
          state: 'queued',
        }),
        makeRun({
          runId: 'a6-4',
          applicationId: 'app-6',
          applicationName: 'App F',
          state: 'queued',
        }),
      ],
      workers: [],
      providerScopes: [],
    },
    4_000,
  );
  assert.deepEqual(
    s2.graph.apps.map(({ id, slot }) => [id, slot]),
    [
      ['app-1', 0],
      ['app-6', 1],
      ['app-3', 2],
      ['app-4', 3],
    ],
  );
});

test('reserved space for worker rows, queue dots and map height grows immediately and shrinks only after 30 seconds', () => {
  const workers = [makeWorker('w1'), makeWorker('w2')];
  const busyBoard = {
    runs: [
      ...Array.from({ length: 15 }, (_, i) =>
        makeRun({
          runId: `q-${String(i)}`,
          state: 'queued',
          queuedAt: `2026-01-01T00:00:${String(i).padStart(2, '0')}Z`,
        }),
      ),
      ...Array.from({ length: 5 }, (_, i) =>
        makeRun({
          runId: `r-${String(i)}`,
          state: 'running',
          workerId: 'w1',
          startedAt: `2026-01-01T00:00:${String(i).padStart(2, '0')}Z`,
          activity: { kind: 'tool', name: 'bash' },
        }),
      ),
      makeRun({
        runId: 'h-1',
        state: 'held',
        heldReason: 'box_capacity_full',
      }),
      makeRun({
        runId: 'h-2',
        state: 'held',
        heldReason: 'no_compatible_worker',
      }),
    ],
    workers,
    providerScopes: [],
  };

  const s0 = stepBoard(undefined, busyBoard, 0);
  assert.equal(s0.graph.workers[0]?.reservedRows, 5);
  const tallQueueH = s0.layout.queue.h;
  const tallHeight = s0.layout.height;
  const tallW2Y = s0.layout.workers[1]?.box.y;

  // Shrink board at 2000 ms: no queued runs, no held runs, only 1 worker run.
  const quietBoard = {
    runs: [
      makeRun({
        runId: 'r-0',
        state: 'running',
        workerId: 'w1',
        startedAt: '2026-01-01T00:00:00Z',
        activity: { kind: 'tool', name: 'bash' },
      }),
    ],
    workers,
    providerScopes: [],
  };
  const s1 = stepBoard(s0.memory, quietBoard, 2_000);
  assert.equal(s1.graph.workers[0]?.reservedRows, 5);
  assert.equal(s1.layout.queue.h, tallQueueH);
  assert.equal(s1.layout.height, tallHeight);
  assert.equal(s1.layout.workers[1]?.box.y, tallW2Y);
  assert.equal(s1.nextChangeAtMs, 2_000 + RETENTION_MS);

  // Just before 30 s, reserved space is still held.
  const s2 = stepBoard(s1.memory, quietBoard, 2_000 + RETENTION_MS - 1);
  assert.equal(s2.graph.workers[0]?.reservedRows, 5);
  assert.equal(s2.layout.queue.h, tallQueueH);
  assert.equal(s2.layout.height, tallHeight);
  assert.equal(s2.layout.workers[1]?.box.y, tallW2Y);

  // At 30 s, worker rows, queue height and map height all shrink.
  const s3 = stepBoard(s2.memory, quietBoard, 2_000 + RETENTION_MS);
  assert.equal(s3.graph.workers[0]?.reservedRows, 1);
  assert.ok(s3.layout.queue.h < tallQueueH);
  assert.ok(s3.layout.height < tallHeight);
  assert.ok((s3.layout.workers[1]?.box.y ?? Infinity) < (tallW2Y ?? 0));
  assert.equal(s3.nextChangeAtMs, undefined);
});

test('replaces memory immediately on reconnect with nothing delayed', () => {
  const workers = [makeWorker('w1')];
  const s0 = stepBoard(
    undefined,
    {
      runs: [
        makeRun({
          runId: 'r1',
          state: 'running',
          workerId: 'w1',
          model: 'model-old',
          activity: { kind: 'model_call', name: null },
        }),
        makeRun({
          runId: 'r2',
          state: 'running',
          workerId: 'w1',
          model: 'model-old',
          activity: { kind: 'model_call', name: null },
        }),
        makeRun({
          runId: 'r3',
          state: 'running',
          workerId: 'w1',
          model: 'model-old',
          activity: { kind: 'model_call', name: null },
        }),
      ],
      workers,
      providerScopes: [],
    },
    0,
  );

  // Reconnect only 500 ms later with a completely different state.
  const s1 = stepBoard(
    s0.memory,
    {
      runs: [
        makeRun({
          runId: 'r1',
          state: 'running',
          workerId: 'w1',
          model: 'model-new',
          activity: { kind: 'tool', name: 'web_fetch' },
        }),
      ],
      workers,
      providerScopes: [],
    },
    500,
    { reset: true },
  );

  assert.deepEqual(s1.graph.runsById.get('r1')?.target, {
    kind: 'tool',
    nodeId: 'tool:web',
    group: 'web',
  });
  assert.equal(
    s1.graph.targets.some(({ id }) => id === 'model:named:model-old'),
    false,
  );
  assert.equal(s1.graph.workers[0]?.reservedRows, 1);
  assert.equal(s1.nextChangeAtMs, undefined);
});

test('keeps every shared box at the same coordinates and map height unchanged when only run activities change', () => {
  const workers = [makeWorker('w1'), makeWorker('w2')];
  const providerScopes = [makeScope('scope-1'), makeScope('scope-2')];

  const baseRuns = [
    makeRun({
      runId: 'q-1',
      applicationId: 'app-1',
      applicationName: 'Alpha',
      state: 'queued',
    }),
    makeRun({
      runId: 'h-1',
      applicationId: 'app-2',
      applicationName: 'Beta',
      state: 'held',
      heldReason: 'provider_scope_cooling_down',
      providerScopeIds: ['scope-1'],
    }),
    makeRun({
      runId: 'r-1',
      applicationId: 'app-1',
      applicationName: 'Alpha',
      state: 'running',
      workerId: 'w1',
      startedAt: '2026-01-01T00:00:01Z',
      model: 'claude-opus-4-6',
      providerScopeIds: ['scope-1'],
      activity: { kind: 'model_call', name: null },
    }),
    makeRun({
      runId: 'r-2',
      applicationId: 'app-2',
      applicationName: 'Beta',
      state: 'running',
      workerId: 'w1',
      startedAt: '2026-01-01T00:00:02Z',
      model: 'gpt-5',
      providerScopeIds: ['scope-2'],
      activity: { kind: 'tool', name: 'bash' },
    }),
    makeRun({
      runId: 'r-3',
      applicationId: 'app-3',
      applicationName: 'Gamma',
      state: 'running',
      workerId: 'w2',
      startedAt: '2026-01-01T00:00:03Z',
      model: 'gpt-5',
      providerScopeIds: ['scope-2'],
      activity: { kind: 'model_call', name: null },
    }),
    makeRun({
      runId: 'r-4',
      applicationId: 'app-1',
      applicationName: 'Alpha',
      state: 'running',
      workerId: 'w2',
      startedAt: '2026-01-01T00:00:04Z',
      model: 'claude-opus-4-6',
      providerScopeIds: ['scope-1'],
      activity: { kind: 'tool', name: 'mcp_crm_search' },
    }),
  ];

  const first = stepBoard(
    undefined,
    { runs: baseRuns, workers, providerScopes },
    0,
  );

  // At 2000 ms (after dwell), swap activities across every active run.
  const swappedRuns = baseRuns.map((run) => {
    switch (run.runId) {
      case 'r-1':
        return { ...run, activity: { kind: 'tool', name: 'web_fetch' } };
      case 'r-2':
        return { ...run, activity: { kind: 'model_call', name: null } };
      case 'r-3':
        return { ...run, activity: { kind: 'box', name: null } };
      case 'r-4':
        return { ...run, activity: { kind: 'model_call', name: null } };
      default:
        return run;
    }
  });

  const second = stepBoard(
    first.memory,
    { runs: swappedRuns, workers, providerScopes },
    2_000,
  );

  // Confirm activities actually changed in the second layout.
  assert.notDeepEqual(
    first.graph.runsById.get('r-1')?.target,
    second.graph.runsById.get('r-1')?.target,
  );
  assert.notDeepEqual(
    first.graph.runsById.get('r-2')?.target,
    second.graph.runsById.get('r-2')?.target,
  );

  const firstBoxes = boxIndex(first.layout);
  const secondBoxes = boxIndex(second.layout);
  let sharedCount = 0;
  for (const [key, boxA] of firstBoxes.entries()) {
    const boxB = secondBoxes.get(key);
    if (boxB === undefined) continue;
    sharedCount += 1;
    assert.deepEqual(
      boxB,
      boxA,
      `box ${key} moved when only activities changed`,
    );
  }
  assert.ok(sharedCount > 0);
  assert.equal(second.layout.height, first.layout.height);
});
