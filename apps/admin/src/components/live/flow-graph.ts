import type {
  LiveBoardRun,
  LiveHeldReason,
  LiveProviderScope,
  LiveWorker,
} from '@sezzlee/patina-contracts/admin';

export const MAX_APPS = 4;

const TOOL_GROUPS = ['sandbox', 'web', 'mcp'] as const;

export type ToolGroup = (typeof TOOL_GROUPS)[number];

const SANDBOX_TOOLS: ReadonlySet<string> = new Set([
  'read',
  'grep',
  'glob',
  'write',
  'edit',
  'bash',
  'job_status',
  'job_wait',
  'job_stop',
]);

export type RunPlacement =
  | { readonly kind: 'queue' }
  | { readonly kind: 'held'; readonly reason: LiveHeldReason | null }
  | { readonly kind: 'worker'; readonly workerId: string }
  | { readonly kind: 'parked' }
  | { readonly kind: 'results' };

export type RunActivity =
  | { readonly kind: 'model' }
  | { readonly kind: 'tool'; readonly group: ToolGroup | null }
  | { readonly kind: 'subagent' }
  | { readonly kind: 'workflow' }
  | { readonly kind: 'none' };

export type RunTarget =
  | {
      readonly kind: 'model';
      readonly nodeId: string;
      readonly model: string | null;
    }
  | {
      readonly kind: 'tool';
      readonly nodeId: string;
      readonly group: ToolGroup;
    }
  | { readonly kind: 'none' };

export type FlowRun = {
  readonly run: LiveBoardRun;
  readonly placement: RunPlacement;
  readonly activity: RunActivity;
  readonly target: RunTarget;
};

export type FlowApp = {
  readonly id: string;
  readonly name: string;
  readonly activeCount: number;
  readonly slot: number;
};

export type HeldGroup = {
  readonly reason: LiveHeldReason | null;
  readonly runs: readonly FlowRun[];
  readonly scopes: readonly LiveProviderScope[];
};

export type FlowWorkerRow = {
  readonly entry: FlowRun;
  readonly row: number;
};

export type FlowWorker = {
  readonly worker: LiveWorker;
  readonly rows: readonly FlowWorkerRow[];
  readonly reservedRows: number;
};

export type ToolTargetNode = {
  readonly kind: 'tool';
  readonly id: string;
  readonly group: ToolGroup;
  readonly count: number;
};

export type ModelTargetNode = {
  readonly kind: 'model';
  readonly id: string;
  readonly model: string | null;
  readonly count: number;
  readonly scopes: readonly LiveProviderScope[];
  readonly slot: number;
  readonly idle: boolean;
};

export type TargetNode = ToolTargetNode | ModelTargetNode;

export type FlowCounts = {
  readonly waiting: number;
  readonly held: number;
  readonly parked: number;
  readonly succeeded: number;
  readonly failed: number;
  readonly cancelled: number;
};

export type RememberedModelHint = {
  readonly id: string;
  readonly model: string | null;
  readonly slot: number;
  readonly scopeIds: readonly string[];
};

export type FlowGraphMemoryHints = {
  readonly appSlots: readonly (string | null)[];
  readonly heldOrder: readonly (LiveHeldReason | null)[];
  readonly workerRows: ReadonlyMap<string, ReadonlyMap<string, number>>;
  readonly reservedWorkerRows: ReadonlyMap<string, number>;
  readonly models: readonly RememberedModelHint[];
};

export type FlowGraphInput = {
  readonly runs: Iterable<LiveBoardRun>;
  readonly workers: readonly LiveWorker[];
  readonly providerScopes: readonly LiveProviderScope[];
  readonly memory?: FlowGraphMemoryHints;
};

export type FlowGraph = {
  readonly apps: readonly FlowApp[];
  readonly moreApps: number;
  readonly queue: readonly FlowRun[];
  readonly heldGroups: readonly HeldGroup[];
  readonly parked: readonly FlowRun[];
  readonly workers: readonly FlowWorker[];
  readonly targets: readonly TargetNode[];
  readonly results: readonly FlowRun[];
  readonly runsById: ReadonlyMap<string, FlowRun>;
  readonly counts: FlowCounts;
};

function modelNodeId(model: string | null): string {
  return model === null ? 'model:unknown' : `model:named:${model}`;
}

function toolNodeId(group: ToolGroup): string {
  return `tool:${group}`;
}

// Application gateway tools and external MCP tools share the `mcp_` prefix in
// the worker, so the map can only tell them apart as "connected tools".
function toolOf(run: LiveBoardRun): ToolGroup | undefined {
  const activity = run.activity;
  if (activity === null) return undefined;
  if (activity.kind === 'box') return 'sandbox';
  if (activity.kind !== 'tool' || activity.name === null) return undefined;
  if (activity.name.startsWith('mcp_')) return 'mcp';
  if (activity.name.startsWith('web_')) return 'web';
  if (SANDBOX_TOOLS.has(activity.name)) return 'sandbox';
  return undefined;
}

export function activityOf(run: LiveBoardRun): RunActivity {
  switch (run.state) {
    case 'queued':
    case 'held':
    case 'preparing_box':
    case 'waiting_input':
    case 'waiting_approval':
    case 'needs_attention':
    case 'finished':
      return { kind: 'none' };
    case 'running':
    case 'waiting': {
      const activity = run.activity;
      if (activity === null) {
        return run.state === 'running' ? { kind: 'model' } : { kind: 'none' };
      }
      switch (activity.kind) {
        case 'model_call':
          return run.state === 'running' ? { kind: 'model' } : { kind: 'none' };
        case 'box':
          return { kind: 'tool', group: 'sandbox' };
        case 'tool':
          return { kind: 'tool', group: toolOf(run) ?? null };
        case 'subagent':
          return { kind: 'subagent' };
        case 'workflow':
          return { kind: 'workflow' };
        case 'input':
          return { kind: 'none' };
        default: {
          const _exhaustive: never = activity.kind;
          return _exhaustive;
        }
      }
    }
    default: {
      const _exhaustive: never = run.state;
      return _exhaustive;
    }
  }
}

export function placementOf(
  run: LiveBoardRun,
  workerIds: ReadonlySet<string>,
): RunPlacement {
  switch (run.state) {
    case 'queued':
      return { kind: 'queue' };
    case 'held':
    case 'preparing_box':
      return { kind: 'held', reason: run.heldReason };
    case 'running':
    case 'waiting_input':
    case 'waiting_approval':
    case 'waiting':
    case 'needs_attention':
      return run.workerId !== null && workerIds.has(run.workerId)
        ? { kind: 'worker', workerId: run.workerId }
        : { kind: 'parked' };
    case 'finished':
      return { kind: 'results' };
    default: {
      const _exhaustive: never = run.state;
      return _exhaustive;
    }
  }
}

export function targetOf(
  run: LiveBoardRun,
  placement: RunPlacement,
  activity: RunActivity,
): RunTarget {
  if (placement.kind !== 'worker') return { kind: 'none' };
  switch (activity.kind) {
    case 'model': {
      const model =
        run.model !== null && run.model.length > 0 ? run.model : null;
      return { kind: 'model', nodeId: modelNodeId(model), model };
    }
    case 'tool': {
      if (activity.group === null) return { kind: 'none' };
      return {
        kind: 'tool',
        nodeId: toolNodeId(activity.group),
        group: activity.group,
      };
    }
    case 'subagent':
    case 'workflow':
    case 'none':
      return { kind: 'none' };
    default: {
      const _exhaustive: never = activity;
      return _exhaustive;
    }
  }
}

function compareQueued(a: FlowRun, b: FlowRun): number {
  return (
    a.run.queuedAt.localeCompare(b.run.queuedAt) ||
    a.run.runId.localeCompare(b.run.runId)
  );
}

export function compareRunStarted(a: LiveBoardRun, b: LiveBoardRun): number {
  return (
    (a.startedAt ?? a.queuedAt).localeCompare(b.startedAt ?? b.queuedAt) ||
    a.runId.localeCompare(b.runId)
  );
}

function compareStarted(a: FlowRun, b: FlowRun): number {
  return compareRunStarted(a.run, b.run);
}

function compareFinished(a: FlowRun, b: FlowRun): number {
  return (
    (b.run.finishedAt ?? '').localeCompare(a.run.finishedAt ?? '') ||
    a.run.runId.localeCompare(b.run.runId)
  );
}

export function compareHeldReason(
  a: { readonly reason: LiveHeldReason | null; readonly count: number },
  b: { readonly reason: LiveHeldReason | null; readonly count: number },
): number {
  if (b.count !== a.count) {
    return b.count - a.count;
  }
  if (a.reason === b.reason) return 0;
  if (a.reason === null) return 1;
  if (b.reason === null) return -1;
  return a.reason.localeCompare(b.reason);
}

function compareHeldGroup(a: HeldGroup, b: HeldGroup): number {
  return compareHeldReason(
    { reason: a.reason, count: a.runs.length },
    { reason: b.reason, count: b.runs.length },
  );
}

export function compareAppPriority(
  a: {
    readonly id: string;
    readonly name: string;
    readonly activeCount: number;
  },
  b: {
    readonly id: string;
    readonly name: string;
    readonly activeCount: number;
  },
): number {
  return (
    b.activeCount - a.activeCount ||
    a.name.localeCompare(b.name) ||
    a.id.localeCompare(b.id)
  );
}

function isProviderHeldReason(reason: LiveHeldReason | null): boolean {
  return (
    reason === 'provider_scope_cooling_down' || reason === 'provider_scope_full'
  );
}

function collectHeldScopes(
  reason: LiveHeldReason | null,
  groupRuns: readonly FlowRun[],
  scopesById: ReadonlyMap<string, LiveProviderScope>,
): readonly LiveProviderScope[] {
  if (!isProviderHeldReason(reason)) return [];
  const seen = new Set<string>();
  const scopes: LiveProviderScope[] = [];
  for (const { run } of groupRuns) {
    for (const scopeId of run.providerScopeIds) {
      if (seen.has(scopeId)) continue;
      const scope = scopesById.get(scopeId);
      if (scope === undefined) continue;
      seen.add(scopeId);
      scopes.push(scope);
    }
  }
  return scopes;
}

function resolveScopes(
  scopeIds: readonly string[],
  scopesById: ReadonlyMap<string, LiveProviderScope>,
): readonly LiveProviderScope[] {
  const scopes: LiveProviderScope[] = [];
  for (const scopeId of scopeIds) {
    const scope = scopesById.get(scopeId);
    if (scope !== undefined) {
      scopes.push(scope);
    }
  }
  return scopes;
}

export function buildFlowGraph({
  runs,
  workers,
  providerScopes,
  memory,
}: FlowGraphInput): FlowGraph {
  const workerIds = new Set(workers.map(({ instanceId }) => instanceId));
  const scopesById = new Map(providerScopes.map((scope) => [scope.id, scope]));

  const queue: FlowRun[] = [];
  const heldByReason = new Map<LiveHeldReason | null, FlowRun[]>();
  const parked: FlowRun[] = [];
  const byWorker = new Map<string, FlowRun[]>();
  const results: FlowRun[] = [];
  const runsById = new Map<string, FlowRun>();
  const appsById = new Map<
    string,
    { id: string; name: string; activeCount: number }
  >();

  let waiting = 0;
  let held = 0;
  let parkedCount = 0;
  let succeeded = 0;
  let failed = 0;
  let cancelled = 0;

  for (const run of runs) {
    const placement = placementOf(run, workerIds);
    const activity = activityOf(run);
    const target = targetOf(run, placement, activity);
    const entry: FlowRun = { run, placement, activity, target };
    runsById.set(run.runId, entry);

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

    switch (placement.kind) {
      case 'queue':
        queue.push(entry);
        waiting += 1;
        break;
      case 'held': {
        let group = heldByReason.get(placement.reason);
        if (group === undefined) {
          group = [];
          heldByReason.set(placement.reason, group);
        }
        group.push(entry);
        held += 1;
        break;
      }
      case 'parked':
        parked.push(entry);
        parkedCount += 1;
        break;
      case 'worker': {
        let list = byWorker.get(placement.workerId);
        if (list === undefined) {
          list = [];
          byWorker.set(placement.workerId, list);
        }
        list.push(entry);
        break;
      }
      case 'results':
        results.push(entry);
        switch (run.outcome) {
          case 'succeeded':
            succeeded += 1;
            break;
          case 'failed':
            failed += 1;
            break;
          case 'cancelled':
            cancelled += 1;
            break;
          case null:
            break;
          default: {
            const _exhaustive: never = run.outcome;
            return _exhaustive;
          }
        }
        break;
      default: {
        const _exhaustive: never = placement;
        return _exhaustive;
      }
    }
  }

  queue.sort(compareQueued);
  parked.sort(compareStarted);
  results.sort(compareFinished);

  const heldGroups: HeldGroup[] = [];
  if (memory !== undefined) {
    const added = new Set<LiveHeldReason | null>();
    for (const reason of memory.heldOrder) {
      const groupRuns = heldByReason.get(reason);
      if (groupRuns === undefined) continue;
      added.add(reason);
      groupRuns.sort(compareQueued);
      heldGroups.push({
        reason,
        runs: groupRuns,
        scopes: collectHeldScopes(reason, groupRuns, scopesById),
      });
    }
    const remaining: HeldGroup[] = [];
    for (const [reason, groupRuns] of heldByReason.entries()) {
      if (added.has(reason)) continue;
      groupRuns.sort(compareQueued);
      remaining.push({
        reason,
        runs: groupRuns,
        scopes: collectHeldScopes(reason, groupRuns, scopesById),
      });
    }
    remaining.sort(compareHeldGroup);
    heldGroups.push(...remaining);
  } else {
    for (const [reason, groupRuns] of heldByReason.entries()) {
      groupRuns.sort(compareQueued);
      heldGroups.push({
        reason,
        runs: groupRuns,
        scopes: collectHeldScopes(reason, groupRuns, scopesById),
      });
    }
    heldGroups.sort(compareHeldGroup);
  }

  const flowWorkers: FlowWorker[] = workers.map((worker) => {
    const list = byWorker.get(worker.instanceId) ?? [];
    list.sort(compareStarted);
    const rememberedRows = memory?.workerRows.get(worker.instanceId);
    const rows: FlowWorkerRow[] = [];
    if (rememberedRows !== undefined) {
      const occupied = new Set<number>();
      const unassigned: FlowRun[] = [];
      for (const entry of list) {
        const assigned = rememberedRows.get(entry.run.runId);
        if (assigned !== undefined) {
          rows.push({ entry, row: assigned });
          occupied.add(assigned);
        } else {
          unassigned.push(entry);
        }
      }
      let nextFree = 0;
      for (const entry of unassigned) {
        while (occupied.has(nextFree)) nextFree += 1;
        rows.push({ entry, row: nextFree });
        occupied.add(nextFree);
        nextFree += 1;
      }
      rows.sort((a, b) => a.row - b.row);
    } else {
      for (let row = 0; row < list.length; row += 1) {
        const entry = list[row];
        if (entry !== undefined) {
          rows.push({ entry, row });
        }
      }
    }
    const maxNeeded =
      rows.length === 0 ? 0 : Math.max(...rows.map(({ row }) => row)) + 1;
    const reservedRows = Math.max(
      maxNeeded,
      memory?.reservedWorkerRows.get(worker.instanceId) ?? 0,
    );
    return { worker, rows, reservedRows };
  });

  const toolCounts: Record<ToolGroup, number> = {
    sandbox: 0,
    web: 0,
    mcp: 0,
  };
  const activeModels = new Map<
    string,
    {
      readonly model: string | null;
      count: number;
      readonly scopeIds: string[];
      readonly seenScopes: Set<string>;
    }
  >();

  for (const { rows } of flowWorkers) {
    for (const { entry } of rows) {
      switch (entry.target.kind) {
        case 'tool':
          toolCounts[entry.target.group] += 1;
          break;
        case 'model': {
          const { nodeId, model } = entry.target;
          let info = activeModels.get(nodeId);
          if (info === undefined) {
            info = {
              model,
              count: 0,
              scopeIds: [],
              seenScopes: new Set<string>(),
            };
            activeModels.set(nodeId, info);
          }
          info.count += 1;
          for (const scopeId of entry.run.providerScopeIds) {
            if (!scopesById.has(scopeId) || info.seenScopes.has(scopeId)) {
              continue;
            }
            info.seenScopes.add(scopeId);
            info.scopeIds.push(scopeId);
          }
          break;
        }
        case 'none':
          break;
        default: {
          const _exhaustive: never = entry.target;
          return _exhaustive;
        }
      }
    }
  }

  const toolTargets: ToolTargetNode[] = TOOL_GROUPS.map((group) => ({
    kind: 'tool',
    id: toolNodeId(group),
    group,
    count: toolCounts[group],
  }));

  const modelTargets: ModelTargetNode[] = [];
  if (memory !== undefined) {
    const addedModelIds = new Set<string>();
    const occupiedSlots = new Set<number>();
    for (const hint of memory.models) {
      addedModelIds.add(hint.id);
      occupiedSlots.add(hint.slot);
      const active = activeModels.get(hint.id);
      const count = active?.count ?? 0;
      const mergedScopeIds = [...hint.scopeIds];
      const seen = new Set(mergedScopeIds);
      if (active !== undefined) {
        for (const scopeId of active.scopeIds) {
          if (!seen.has(scopeId)) {
            seen.add(scopeId);
            mergedScopeIds.push(scopeId);
          }
        }
      }
      modelTargets.push({
        kind: 'model',
        id: hint.id,
        model: hint.model,
        count,
        scopes: resolveScopes(mergedScopeIds, scopesById),
        slot: hint.slot,
        idle: count === 0,
      });
    }
    let nextSlot = 0;
    for (const [id, active] of activeModels.entries()) {
      if (addedModelIds.has(id)) continue;
      while (occupiedSlots.has(nextSlot)) nextSlot += 1;
      occupiedSlots.add(nextSlot);
      modelTargets.push({
        kind: 'model',
        id,
        model: active.model,
        count: active.count,
        scopes: resolveScopes(active.scopeIds, scopesById),
        slot: nextSlot,
        idle: false,
      });
      nextSlot += 1;
    }
    modelTargets.sort((a, b) => a.slot - b.slot);
  } else {
    let slot = 0;
    for (const [id, active] of activeModels.entries()) {
      modelTargets.push({
        kind: 'model',
        id,
        model: active.model,
        count: active.count,
        scopes: resolveScopes(active.scopeIds, scopesById),
        slot,
        idle: false,
      });
      slot += 1;
    }
  }

  const targets: TargetNode[] = [...toolTargets, ...modelTargets];

  const sortedApps = [...appsById.values()].sort(compareAppPriority);

  const apps: FlowApp[] = [];
  if (memory !== undefined) {
    const drawnIds = new Set<string>();
    for (
      let slot = 0;
      slot < Math.min(memory.appSlots.length, MAX_APPS);
      slot += 1
    ) {
      const appId = memory.appSlots[slot];
      if (appId === null || appId === undefined) continue;
      const app = appsById.get(appId);
      if (app === undefined) continue;
      drawnIds.add(appId);
      apps.push({ ...app, slot });
    }
    for (let slot = 0; slot < MAX_APPS; slot += 1) {
      if (apps.some((a) => a.slot === slot)) continue;
      const next = sortedApps.find((a) => !drawnIds.has(a.id));
      if (next === undefined) break;
      drawnIds.add(next.id);
      apps.push({ ...next, slot });
    }
    apps.sort((a, b) => a.slot - b.slot);
  } else {
    for (
      let slot = 0;
      slot < Math.min(sortedApps.length, MAX_APPS);
      slot += 1
    ) {
      const app = sortedApps[slot];
      if (app !== undefined) {
        apps.push({ ...app, slot });
      }
    }
  }

  const moreApps = Math.max(appsById.size - apps.length, 0);

  return {
    apps,
    moreApps,
    queue,
    heldGroups,
    parked,
    workers: flowWorkers,
    targets,
    results,
    runsById,
    counts: {
      waiting,
      held,
      parked: parkedCount,
      succeeded,
      failed,
      cancelled,
    },
  };
}
