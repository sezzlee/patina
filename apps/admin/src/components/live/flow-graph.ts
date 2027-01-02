import type {
  LiveBoardRun,
  LiveProviderScope,
  LiveWorker,
} from '@sezzlee/patina-contracts/admin';

export type ToolGroup = 'sandbox' | 'web' | 'mcp';

export const TOOL_GROUPS: readonly ToolGroup[] = ['sandbox', 'web', 'mcp'];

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
  | { readonly kind: 'worker'; readonly workerId: string }
  | { readonly kind: 'parked' }
  | { readonly kind: 'results' };

export type RunActivity =
  | { readonly kind: 'model' }
  | { readonly kind: 'tool'; readonly group: ToolGroup | null }
  | { readonly kind: 'subagent' }
  | { readonly kind: 'workflow' }
  | { readonly kind: 'none' };

export type FlowRun = {
  readonly run: LiveBoardRun;
  readonly placement: RunPlacement;
  readonly activity: RunActivity;
};

export type FlowApp = {
  readonly id: string;
  readonly name: string;
  readonly activeCount: number;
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
  readonly parked: readonly FlowRun[];
  readonly byWorker: ReadonlyMap<string, readonly FlowRun[]>;
  readonly results: readonly FlowRun[];
  readonly runsById: ReadonlyMap<string, FlowRun>;
  readonly activeModelEdges: ReadonlyMap<string, ReadonlyMap<string, number>>;
  readonly activeToolEdges: ReadonlyMap<string, ReadonlyMap<ToolGroup, number>>;
  readonly counts: FlowCounts;
};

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
    case 'held':
    case 'preparing_box':
      return { kind: 'queue' };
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

function incrementNested<K extends string>(
  outer: Map<string, Map<K, number>>,
  first: string,
  second: K,
): void {
  let inner = outer.get(first);
  if (inner === undefined) {
    inner = new Map<K, number>();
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

export function buildFlowGraph({
  runs,
  workers,
  providerScopes,
}: FlowGraphInput): FlowGraph {
  const workerIds = new Set(workers.map(({ instanceId }) => instanceId));
  const scopeIds = new Set(providerScopes.map(({ id }) => id));

  const queue: FlowRun[] = [];
  const parked: FlowRun[] = [];
  const byWorker = new Map<string, FlowRun[]>();
  const results: FlowRun[] = [];
  const runsById = new Map<string, FlowRun>();
  const appsById = new Map<
    string,
    { id: string; name: string; activeCount: number }
  >();
  const activeModelEdges = new Map<string, Map<string, number>>();
  const activeToolEdges = new Map<string, Map<ToolGroup, number>>();

  let waiting = 0;
  let held = 0;
  let parkedCount = 0;
  let succeeded = 0;
  let failed = 0;
  let cancelled = 0;

  for (const run of runs) {
    const placement = placementOf(run, workerIds);
    const activity = activityOf(run);
    const entry: FlowRun = { run, placement, activity };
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
        if (run.state === 'queued') {
          waiting += 1;
        } else {
          held += 1;
        }
        break;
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

        switch (activity.kind) {
          case 'model': {
            const seenScopes = new Set<string>();
            for (const scopeId of run.providerScopeIds) {
              if (!scopeIds.has(scopeId) || seenScopes.has(scopeId)) continue;
              seenScopes.add(scopeId);
              incrementNested(activeModelEdges, placement.workerId, scopeId);
            }
            break;
          }
          case 'tool':
            if (activity.group !== null) {
              incrementNested(
                activeToolEdges,
                placement.workerId,
                activity.group,
              );
            }
            break;
          case 'subagent':
          case 'workflow':
          case 'none':
            break;
          default: {
            const _exhaustive: never = activity;
            return _exhaustive;
          }
        }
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
  for (const list of byWorker.values()) {
    list.sort(compareStarted);
  }
  results.sort(compareFinished);

  const apps: FlowApp[] = [...appsById.values()].sort(
    (a, b) =>
      b.activeCount - a.activeCount ||
      a.name.localeCompare(b.name) ||
      a.id.localeCompare(b.id),
  );

  return {
    apps,
    queue,
    parked,
    byWorker,
    results,
    runsById,
    activeModelEdges,
    activeToolEdges,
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
