import type {
  LiveBoardRun,
  LiveHeldReason,
  LiveProviderScope,
  LiveWorker,
} from '@sezzlee/patina-contracts/admin';

export type ToolGroup = 'sandbox' | 'web' | 'mcp';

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

export type ToolTarget =
  | {
      readonly kind: 'named';
      readonly name: string;
      readonly group: ToolGroup | null;
    }
  | { readonly kind: 'box'; readonly group: 'sandbox' };

export type RunTarget =
  | {
      readonly kind: 'model';
      readonly nodeId: string;
      readonly model: string | null;
    }
  | {
      readonly kind: 'tool';
      readonly nodeId: string;
      readonly tool: ToolTarget;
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
};

export type HeldGroup = {
  readonly reason: LiveHeldReason | null;
  readonly runs: readonly FlowRun[];
};

export type FlowWorker = {
  readonly worker: LiveWorker;
  readonly runs: readonly FlowRun[];
};

export type TargetNode =
  | {
      readonly kind: 'model';
      readonly id: string;
      readonly model: string | null;
      readonly count: number;
    }
  | {
      readonly kind: 'tool';
      readonly id: string;
      readonly tool: ToolTarget;
      readonly count: number;
    };

export type ModelAccountEdge = {
  readonly modelId: string;
  readonly scopeId: string;
  readonly count: number;
};

export type FlowCounts = {
  readonly waiting: number;
  readonly held: number;
  readonly parked: number;
  readonly succeeded: number;
  readonly failed: number;
  readonly cancelled: number;
};

export type FlowGraphInput = {
  readonly runs: Iterable<LiveBoardRun>;
  readonly workers: readonly LiveWorker[];
  readonly providerScopes: readonly LiveProviderScope[];
};

export type FlowGraph = {
  readonly apps: readonly FlowApp[];
  readonly queue: readonly FlowRun[];
  readonly heldGroups: readonly HeldGroup[];
  readonly parked: readonly FlowRun[];
  readonly workers: readonly FlowWorker[];
  readonly targets: readonly TargetNode[];
  readonly accounts: readonly LiveProviderScope[];
  readonly idleAccountCount: number;
  readonly modelAccountEdges: readonly ModelAccountEdge[];
  readonly results: readonly FlowRun[];
  readonly runsById: ReadonlyMap<string, FlowRun>;
  readonly counts: FlowCounts;
};

const BOX_TOOL_NODE_ID = 'tool:box';

function modelNodeId(model: string | null): string {
  return model === null ? 'model:unknown' : `model:named:${model}`;
}

function namedToolNodeId(name: string): string {
  return `tool:named:${name}`;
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

function activityOf(run: LiveBoardRun): RunActivity {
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

function placementOf(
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

function targetOf(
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
      if (run.activity?.kind === 'box') {
        return {
          kind: 'tool',
          nodeId: BOX_TOOL_NODE_ID,
          tool: { kind: 'box', group: 'sandbox' },
        };
      }
      const name = run.activity?.kind === 'tool' ? run.activity.name : null;
      if (name === null || name.length === 0) {
        return { kind: 'none' };
      }
      return {
        kind: 'tool',
        nodeId: namedToolNodeId(name),
        tool: { kind: 'named', name, group: activity.group },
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

function incrementNested(
  outer: Map<string, Map<string, number>>,
  first: string,
  second: string,
): void {
  let inner = outer.get(first);
  if (inner === undefined) {
    inner = new Map<string, number>();
    outer.set(first, inner);
  }
  inner.set(second, (inner.get(second) ?? 0) + 1);
}

function compareQueued(a: FlowRun, b: FlowRun): number {
  return (
    a.run.queuedAt.localeCompare(b.run.queuedAt) ||
    a.run.runId.localeCompare(b.run.runId)
  );
}

function compareStarted(a: FlowRun, b: FlowRun): number {
  return (
    (a.run.startedAt ?? a.run.queuedAt).localeCompare(
      b.run.startedAt ?? b.run.queuedAt,
    ) || a.run.runId.localeCompare(b.run.runId)
  );
}

function compareFinished(a: FlowRun, b: FlowRun): number {
  return (
    (b.run.finishedAt ?? '').localeCompare(a.run.finishedAt ?? '') ||
    a.run.runId.localeCompare(b.run.runId)
  );
}

function compareHeldGroup(a: HeldGroup, b: HeldGroup): number {
  if (b.runs.length !== a.runs.length) {
    return b.runs.length - a.runs.length;
  }
  if (a.reason === b.reason) return 0;
  if (a.reason === null) return 1;
  if (b.reason === null) return -1;
  return a.reason.localeCompare(b.reason);
}

type MutableTargetNode =
  | {
      readonly kind: 'model';
      readonly id: string;
      readonly model: string | null;
      count: number;
    }
  | {
      readonly kind: 'tool';
      readonly id: string;
      readonly tool: ToolTarget;
      count: number;
    };

export function buildFlowGraph({
  runs,
  workers,
  providerScopes,
}: FlowGraphInput): FlowGraph {
  const workerIds = new Set(workers.map(({ instanceId }) => instanceId));
  const scopeIds = new Set(providerScopes.map(({ id }) => id));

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

  const heldGroups: HeldGroup[] = [...heldByReason.entries()]
    .map(([reason, groupRuns]) => {
      groupRuns.sort(compareQueued);
      return { reason, runs: groupRuns };
    })
    .sort(compareHeldGroup);

  const flowWorkers: FlowWorker[] = workers.map((worker) => {
    const list = byWorker.get(worker.instanceId) ?? [];
    list.sort(compareStarted);
    return { worker, runs: list };
  });

  // Register targets in top-to-bottom run row order so lines cross as little
  // as possible between the Runs and Models/Tools columns.
  const targets: MutableTargetNode[] = [];
  const targetById = new Map<string, MutableTargetNode>();
  const targetIndexById = new Map<string, number>();
  const modelScopeCounts = new Map<string, Map<string, number>>();
  const scopeFirstTargetIndex = new Map<string, number>();

  for (const { runs: workerRuns } of flowWorkers) {
    for (const entry of workerRuns) {
      switch (entry.target.kind) {
        case 'model': {
          const { nodeId, model } = entry.target;
          let node = targetById.get(nodeId);
          let targetIndex = targetIndexById.get(nodeId);
          if (node === undefined || targetIndex === undefined) {
            node = { kind: 'model', id: nodeId, model, count: 1 };
            targetIndex = targets.length;
            targets.push(node);
            targetById.set(nodeId, node);
            targetIndexById.set(nodeId, targetIndex);
          } else {
            node.count += 1;
          }

          const seenScopes = new Set<string>();
          for (const scopeId of entry.run.providerScopeIds) {
            if (!scopeIds.has(scopeId) || seenScopes.has(scopeId)) continue;
            seenScopes.add(scopeId);
            incrementNested(modelScopeCounts, nodeId, scopeId);
            const prevIndex = scopeFirstTargetIndex.get(scopeId);
            if (prevIndex === undefined || targetIndex < prevIndex) {
              scopeFirstTargetIndex.set(scopeId, targetIndex);
            }
          }
          break;
        }
        case 'tool': {
          const { nodeId, tool } = entry.target;
          const existing = targetById.get(nodeId);
          if (existing === undefined) {
            const node: MutableTargetNode = {
              kind: 'tool',
              id: nodeId,
              tool,
              count: 1,
            };
            targetIndexById.set(nodeId, targets.length);
            targets.push(node);
            targetById.set(nodeId, node);
          } else {
            existing.count += 1;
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

  const drawnScopes: { scope: LiveProviderScope; order: number }[] = [];
  let idleAccountCount = 0;

  for (let index = 0; index < providerScopes.length; index += 1) {
    const scope = providerScopes[index];
    if (scope === undefined) continue;
    const isConnected = scopeFirstTargetIndex.has(scope.id);
    const isCooling = scope.cooldownUntil !== null;
    const isInUse = scope.permitsInUse > 0;
    if (isConnected || isCooling || isInUse) {
      drawnScopes.push({ scope, order: index });
    } else {
      idleAccountCount += 1;
    }
  }

  drawnScopes.sort((a, b) => {
    const rankA = scopeFirstTargetIndex.get(a.scope.id) ?? Infinity;
    const rankB = scopeFirstTargetIndex.get(b.scope.id) ?? Infinity;
    return rankA - rankB || a.order - b.order;
  });

  const accounts: LiveProviderScope[] = drawnScopes.map(({ scope }) => scope);

  const modelAccountEdges: ModelAccountEdge[] = [];
  for (const target of targets) {
    if (target.kind !== 'model') continue;
    const byScope = modelScopeCounts.get(target.id);
    if (byScope === undefined) continue;
    for (const scope of accounts) {
      const count = byScope.get(scope.id);
      if (count !== undefined && count > 0) {
        modelAccountEdges.push({
          modelId: target.id,
          scopeId: scope.id,
          count,
        });
      }
    }
  }

  const apps: FlowApp[] = [...appsById.values()].sort(
    (a, b) =>
      b.activeCount - a.activeCount ||
      a.name.localeCompare(b.name) ||
      a.id.localeCompare(b.id),
  );

  return {
    apps,
    queue,
    heldGroups,
    parked,
    workers: flowWorkers,
    targets,
    accounts,
    idleAccountCount,
    modelAccountEdges,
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
