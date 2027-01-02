import type {
  LiveBoardRun,
  LiveHeldReason,
  LiveProviderScope,
  LiveWorker,
} from '@sezzlee/patina-contracts/admin';
import {
  activityOf,
  compareAppPriority,
  compareHeldReason,
  compareRunStarted,
  MAX_APPS,
  placementOf,
  targetOf,
  type FlowGraphInput,
  type FlowGraphMemoryHints,
  type RememberedModelHint,
} from './flow-graph.ts';
import {
  queueDotRowsNeeded,
  type FlowLayout,
  type FlowLayoutReserved,
} from './flow-layout.ts';

export const MIN_STEP_MS = 1_500;
export const RETENTION_MS = 30_000;

export type FlowBoardInput = {
  readonly runs: Iterable<LiveBoardRun>;
  readonly workers: readonly LiveWorker[];
  readonly providerScopes: readonly LiveProviderScope[];
};

export type AdvanceFlowMemoryOptions = {
  readonly reset?: boolean;
};

type PendingShrink = {
  readonly size: number;
  readonly sinceMs: number;
};

type ReservedSpace = {
  readonly value: number;
  readonly steps: readonly PendingShrink[];
};

type RememberedRun = {
  readonly shown: LiveBoardRun;
  readonly shownKey: string;
  readonly shownAtMs: number;
  readonly latest: LiveBoardRun;
  readonly latestKey: string;
};

type RememberedModel = {
  readonly id: string;
  readonly model: string | null;
  readonly slot: number;
  readonly scopeIds: readonly string[];
  readonly unusedSinceMs: number | null;
};

export type FlowMemory = {
  readonly runs: ReadonlyMap<string, RememberedRun>;
  readonly appSlots: readonly (string | null)[];
  readonly heldOrder: readonly (LiveHeldReason | null)[];
  readonly workerRows: ReadonlyMap<string, ReadonlyMap<string, number>>;
  readonly workerRowSpace: ReadonlyMap<string, ReservedSpace>;
  readonly models: ReadonlyMap<string, RememberedModel>;
  readonly queueDotRows: ReservedSpace;
  readonly mapHeight: ReservedSpace | undefined;
};

export type FlowMemoryStep = {
  readonly memory: FlowMemory;
  readonly graphInput: FlowGraphInput;
  readonly reserved: FlowLayoutReserved;
  readonly nextChangeAtMs: number | undefined;
};

export type SettledFlowLayout = {
  readonly memory: FlowMemory;
  readonly layout: FlowLayout;
  readonly nextChangeAtMs: number | undefined;
};

function runStepKey(run: LiveBoardRun): string {
  return [
    run.state,
    run.heldReason ?? '',
    run.workerId ?? '',
    run.activity?.kind ?? '',
    run.activity?.name ?? '',
    run.model ?? '',
    run.outcome ?? '',
    run.failureCode ?? '',
  ].join('\0');
}

function minDue(
  current: number | undefined,
  candidate: number | undefined,
): number | undefined {
  if (candidate === undefined) return current;
  if (current === undefined) return candidate;
  return Math.min(current, candidate);
}

function advanceReserved(
  prev: ReservedSpace | undefined,
  needed: number,
  nowMs: number,
): ReservedSpace {
  if (prev === undefined || needed >= prev.value) {
    return { value: needed, steps: [] };
  }

  // Each pending step records the largest size needed since `sinceMs`, so a
  // brief jump only raises smaller candidates instead of resetting older ones.
  const updated: PendingShrink[] = [];
  for (const step of prev.steps) {
    const size = Math.max(step.size, needed);
    const last = updated[updated.length - 1];
    if (last !== undefined && last.size === size) continue;
    updated.push({ size, sinceMs: step.sinceMs });
  }
  const last = updated[updated.length - 1];
  if (last === undefined || needed < last.size) {
    updated.push({ size: needed, sinceMs: nowMs });
  }

  let value = prev.value;
  let start = 0;
  while (start < updated.length) {
    const step = updated[start];
    if (step === undefined || nowMs - step.sinceMs < RETENTION_MS) break;
    value = step.size;
    start += 1;
  }

  return {
    value,
    steps: start === 0 ? updated : updated.slice(start),
  };
}

function nextReservedDueMs(
  space: ReservedSpace | undefined,
): number | undefined {
  const first = space?.steps[0];
  return first === undefined ? undefined : first.sinceMs + RETENTION_MS;
}

export function advanceFlowMemory(
  prev: FlowMemory | undefined,
  board: FlowBoardInput,
  nowMs: number,
  options?: AdvanceFlowMemoryOptions,
): FlowMemoryStep {
  const base = options?.reset === true ? undefined : prev;
  let nextChangeAtMs: number | undefined;

  const nextRuns = new Map<string, RememberedRun>();
  const shownRuns: LiveBoardRun[] = [];

  for (const run of board.runs) {
    const incomingKey = runStepKey(run);
    const prevRun = base?.runs.get(run.runId);
    if (prevRun === undefined) {
      const entry: RememberedRun = {
        shown: run,
        shownKey: incomingKey,
        shownAtMs: nowMs,
        latest: run,
        latestKey: incomingKey,
      };
      nextRuns.set(run.runId, entry);
      shownRuns.push(entry.shown);
      continue;
    }

    if (incomingKey === prevRun.shownKey) {
      const entry: RememberedRun = {
        shown: run,
        shownKey: incomingKey,
        shownAtMs: prevRun.shownAtMs,
        latest: run,
        latestKey: incomingKey,
      };
      nextRuns.set(run.runId, entry);
      shownRuns.push(entry.shown);
      continue;
    }

    if (nowMs - prevRun.shownAtMs >= MIN_STEP_MS) {
      const entry: RememberedRun = {
        shown: run,
        shownKey: incomingKey,
        shownAtMs: nowMs,
        latest: run,
        latestKey: incomingKey,
      };
      nextRuns.set(run.runId, entry);
      shownRuns.push(entry.shown);
      continue;
    }

    const entry: RememberedRun = {
      shown: prevRun.shown,
      shownKey: prevRun.shownKey,
      shownAtMs: prevRun.shownAtMs,
      latest: run,
      latestKey: incomingKey,
    };
    nextRuns.set(run.runId, entry);
    shownRuns.push(entry.shown);
    nextChangeAtMs = minDue(nextChangeAtMs, prevRun.shownAtMs + MIN_STEP_MS);
  }

  const workerIds = new Set(board.workers.map(({ instanceId }) => instanceId));
  const scopeIds = new Set(board.providerScopes.map(({ id }) => id));

  const appsById = new Map<
    string,
    { id: string; name: string; activeCount: number }
  >();
  const heldCounts = new Map<LiveHeldReason | null, number>();
  const shownByWorker = new Map<string, LiveBoardRun[]>();
  let shownQueueCount = 0;

  for (const run of shownRuns) {
    let app = appsById.get(run.applicationId);
    if (app === undefined) {
      app = {
        id: run.applicationId,
        name: run.applicationName,
        activeCount: 0,
      };
      appsById.set(run.applicationId, app);
    }
    if (run.state !== 'finished') {
      app.activeCount += 1;
    }

    const placement = placementOf(run, workerIds);
    switch (placement.kind) {
      case 'queue':
        shownQueueCount += 1;
        break;
      case 'held':
        heldCounts.set(
          placement.reason,
          (heldCounts.get(placement.reason) ?? 0) + 1,
        );
        break;
      case 'worker': {
        let list = shownByWorker.get(placement.workerId);
        if (list === undefined) {
          list = [];
          shownByWorker.set(placement.workerId, list);
        }
        list.push(run);
        break;
      }
      case 'parked':
      case 'results':
        break;
      default: {
        const _exhaustive: never = placement;
        return _exhaustive;
      }
    }
  }

  const nextAppSlots: (string | null)[] = Array.from(
    { length: MAX_APPS },
    () => null,
  );
  const drawnAppIds = new Set<string>();
  if (base !== undefined) {
    for (let slot = 0; slot < MAX_APPS; slot += 1) {
      const appId = base.appSlots[slot];
      if (appId !== null && appId !== undefined && appsById.has(appId)) {
        nextAppSlots[slot] = appId;
        drawnAppIds.add(appId);
      }
    }
  }
  const undrawnApps = [...appsById.values()]
    .filter((app) => !drawnAppIds.has(app.id))
    .sort(compareAppPriority);
  let undrawnIndex = 0;
  for (let slot = 0; slot < MAX_APPS; slot += 1) {
    if (nextAppSlots[slot] !== null) continue;
    const candidate = undrawnApps[undrawnIndex];
    if (candidate === undefined) break;
    nextAppSlots[slot] = candidate.id;
    drawnAppIds.add(candidate.id);
    undrawnIndex += 1;
  }

  const nextHeldOrder: (LiveHeldReason | null)[] = [];
  const seenHeld = new Set<LiveHeldReason | null>();
  if (base !== undefined) {
    for (const reason of base.heldOrder) {
      if (heldCounts.has(reason) && !seenHeld.has(reason)) {
        nextHeldOrder.push(reason);
        seenHeld.add(reason);
      }
    }
  }
  const newHeldReasons = [...heldCounts.entries()]
    .filter(([reason]) => !seenHeld.has(reason))
    .map(([reason, count]) => ({ reason, count }))
    .sort(compareHeldReason);
  for (const { reason } of newHeldReasons) {
    nextHeldOrder.push(reason);
  }

  const nextWorkerRows = new Map<string, Map<string, number>>();
  const nextWorkerRowSpace = new Map<string, ReservedSpace>();
  const reservedWorkerRows = new Map<string, number>();

  const activeModels = new Map<
    string,
    {
      readonly model: string | null;
      readonly scopeIds: string[];
      readonly seenScopes: Set<string>;
    }
  >();

  for (const worker of board.workers) {
    const workerRuns = shownByWorker.get(worker.instanceId) ?? [];
    workerRuns.sort(compareRunStarted);
    const prevRows = base?.workerRows.get(worker.instanceId);
    const rows = new Map<string, number>();
    const occupied = new Set<number>();

    for (const run of workerRuns) {
      const existing = prevRows?.get(run.runId);
      if (existing !== undefined) {
        rows.set(run.runId, existing);
        occupied.add(existing);
      }
    }
    let nextFreeRow = 0;
    for (const run of workerRuns) {
      if (rows.has(run.runId)) continue;
      while (occupied.has(nextFreeRow)) nextFreeRow += 1;
      rows.set(run.runId, nextFreeRow);
      occupied.add(nextFreeRow);
      nextFreeRow += 1;
    }

    nextWorkerRows.set(worker.instanceId, rows);

    const neededRows = rows.size === 0 ? 0 : Math.max(...rows.values()) + 1;
    const space = advanceReserved(
      base?.workerRowSpace.get(worker.instanceId),
      neededRows,
      nowMs,
    );
    nextWorkerRowSpace.set(worker.instanceId, space);
    reservedWorkerRows.set(worker.instanceId, space.value);
    nextChangeAtMs = minDue(nextChangeAtMs, nextReservedDueMs(space));

    const orderedRuns = [...workerRuns].sort(
      (a, b) => (rows.get(a.runId) ?? 0) - (rows.get(b.runId) ?? 0),
    );
    for (const run of orderedRuns) {
      const target = targetOf(
        run,
        { kind: 'worker', workerId: worker.instanceId },
        activityOf(run),
      );
      if (target.kind !== 'model') continue;
      let info = activeModels.get(target.nodeId);
      if (info === undefined) {
        info = {
          model: target.model,
          scopeIds: [],
          seenScopes: new Set<string>(),
        };
        activeModels.set(target.nodeId, info);
      }
      for (const scopeId of run.providerScopeIds) {
        if (!scopeIds.has(scopeId) || info.seenScopes.has(scopeId)) continue;
        info.seenScopes.add(scopeId);
        info.scopeIds.push(scopeId);
      }
    }
  }

  const nextModels = new Map<string, RememberedModel>();
  const occupiedModelSlots = new Set<number>();
  if (base !== undefined) {
    for (const [id, prevModel] of base.models.entries()) {
      const active = activeModels.get(id);
      if (active !== undefined) {
        const mergedScopeIds = [...prevModel.scopeIds];
        const seen = new Set(mergedScopeIds);
        for (const scopeId of active.scopeIds) {
          if (!seen.has(scopeId)) {
            seen.add(scopeId);
            mergedScopeIds.push(scopeId);
          }
        }
        nextModels.set(id, {
          id,
          model: prevModel.model,
          slot: prevModel.slot,
          scopeIds: mergedScopeIds,
          unusedSinceMs: null,
        });
        occupiedModelSlots.add(prevModel.slot);
      } else {
        const unusedSinceMs = prevModel.unusedSinceMs ?? nowMs;
        if (nowMs - unusedSinceMs >= RETENTION_MS) {
          continue;
        }
        nextModels.set(id, {
          ...prevModel,
          unusedSinceMs,
        });
        occupiedModelSlots.add(prevModel.slot);
        nextChangeAtMs = minDue(nextChangeAtMs, unusedSinceMs + RETENTION_MS);
      }
    }
  }

  let nextFreeModelSlot = 0;
  for (const [id, active] of activeModels.entries()) {
    if (nextModels.has(id)) continue;
    while (occupiedModelSlots.has(nextFreeModelSlot)) nextFreeModelSlot += 1;
    nextModels.set(id, {
      id,
      model: active.model,
      slot: nextFreeModelSlot,
      scopeIds: active.scopeIds,
      unusedSinceMs: null,
    });
    occupiedModelSlots.add(nextFreeModelSlot);
    nextFreeModelSlot += 1;
  }

  const modelHints: RememberedModelHint[] = [...nextModels.values()]
    .sort((a, b) => a.slot - b.slot)
    .map(({ id, model, slot, scopeIds: modelScopeIds }) => ({
      id,
      model,
      slot,
      scopeIds: modelScopeIds,
    }));

  const queueDotRows = advanceReserved(
    base?.queueDotRows,
    queueDotRowsNeeded(shownQueueCount),
    nowMs,
  );
  nextChangeAtMs = minDue(nextChangeAtMs, nextReservedDueMs(queueDotRows));

  const hints: FlowGraphMemoryHints = {
    appSlots: nextAppSlots,
    heldOrder: nextHeldOrder,
    workerRows: nextWorkerRows,
    reservedWorkerRows,
    models: modelHints,
  };

  const graphInput: FlowGraphInput = {
    runs: shownRuns,
    workers: board.workers,
    providerScopes: board.providerScopes,
    memory: hints,
  };

  const reserved: FlowLayoutReserved = {
    queueDotRows: queueDotRows.value,
  };

  const memory: FlowMemory = {
    runs: nextRuns,
    appSlots: nextAppSlots,
    heldOrder: nextHeldOrder,
    workerRows: nextWorkerRows,
    workerRowSpace: nextWorkerRowSpace,
    models: nextModels,
    queueDotRows,
    mapHeight: base?.mapHeight,
  };

  return {
    memory,
    graphInput,
    reserved,
    nextChangeAtMs,
  };
}

export function settleFlowHeight(
  step: FlowMemoryStep,
  layout: FlowLayout,
  nowMs: number,
): SettledFlowLayout {
  const mapHeight = advanceReserved(
    step.memory.mapHeight,
    layout.neededHeight,
    nowMs,
  );
  const nextChangeAtMs = minDue(
    step.nextChangeAtMs,
    nextReservedDueMs(mapHeight),
  );
  const finalHeight = Math.max(layout.contentHeight, mapHeight.value);
  const settledLayout: FlowLayout =
    finalHeight !== layout.height ? { ...layout, height: finalHeight } : layout;

  return {
    memory: {
      ...step.memory,
      mapHeight,
    },
    layout: settledLayout,
    nextChangeAtMs,
  };
}
