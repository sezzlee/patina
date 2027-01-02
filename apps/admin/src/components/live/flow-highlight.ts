import type { FlowRun } from '@/components/live/flow-graph';
import type {
  ActiveEdge,
  FlowLayout,
  StructuralEdge,
} from '@/components/live/flow-layout';

export type FlowHoverTarget =
  | { readonly kind: 'run'; readonly runId: string }
  | { readonly kind: 'target'; readonly targetId: string }
  | { readonly kind: 'app'; readonly appId: string };

export type FlowHighlight = {
  readonly appIds: ReadonlySet<string>;
  readonly queue: boolean;
  readonly heldIndices: ReadonlySet<number>;
  readonly maxHeldIndex: number;
  readonly parked: boolean;
  readonly workerIds: ReadonlySet<string>;
  readonly runIds: ReadonlySet<string>;
  readonly targetIds: ReadonlySet<string>;
  readonly results: boolean;
  readonly workersToResults: boolean;
};

export function isSameHover(
  a: FlowHoverTarget | null,
  b: FlowHoverTarget | null,
): boolean {
  if (a === b) return true;
  if (a === null || b === null || a.kind !== b.kind) return false;
  switch (a.kind) {
    case 'run':
      return b.kind === 'run' && a.runId === b.runId;
    case 'target':
      return b.kind === 'target' && a.targetId === b.targetId;
    case 'app':
      return b.kind === 'app' && a.appId === b.appId;
    default: {
      const _exhaustive: never = a;
      return _exhaustive;
    }
  }
}

export function isHoverPresent(
  hover: FlowHoverTarget | null,
  layout: FlowLayout,
): boolean {
  if (hover === null) return false;
  switch (hover.kind) {
    case 'run':
      return layout.graph.runsById.has(hover.runId);
    case 'target':
      return layout.targets.some(({ target }) => target.id === hover.targetId);
    case 'app':
      return layout.appBoxes.has(hover.appId);
    default: {
      const _exhaustive: never = hover;
      return _exhaustive;
    }
  }
}

export function computeFlowHighlight(
  layout: FlowLayout,
  hover: FlowHoverTarget | null,
): FlowHighlight | null {
  if (hover === null) return null;

  const appIds = new Set<string>();
  const heldIndices = new Set<number>();
  const workerIds = new Set<string>();
  const runIds = new Set<string>();
  const targetIds = new Set<string>();
  let queue = false;
  let parked = false;
  let results = false;
  let workersToResults = false;
  let maxHeldIndex = -1;

  const heldIndexByReason = new Map(
    layout.held.map(({ group, index }) => [group.reason, index]),
  );

  const matchingRuns: FlowRun[] = [];
  switch (hover.kind) {
    case 'run': {
      const entry = layout.graph.runsById.get(hover.runId);
      if (entry === undefined) return null;
      matchingRuns.push(entry);
      break;
    }
    case 'target': {
      targetIds.add(hover.targetId);
      for (const entry of layout.graph.runsById.values()) {
        if (
          entry.target.kind !== 'none' &&
          entry.target.nodeId === hover.targetId
        ) {
          matchingRuns.push(entry);
        }
      }
      break;
    }
    case 'app': {
      appIds.add(hover.appId);
      for (const entry of layout.graph.runsById.values()) {
        if (entry.run.applicationId === hover.appId) {
          matchingRuns.push(entry);
        }
      }
      break;
    }
    default: {
      const _exhaustive: never = hover;
      return _exhaustive;
    }
  }

  for (const entry of matchingRuns) {
    runIds.add(entry.run.runId);
    if (layout.appBoxes.has(entry.run.applicationId)) {
      appIds.add(entry.run.applicationId);
    }
    queue = true;

    switch (entry.placement.kind) {
      case 'queue':
        break;
      case 'held': {
        const index = heldIndexByReason.get(entry.placement.reason);
        if (index !== undefined) {
          heldIndices.add(index);
          maxHeldIndex = Math.max(maxHeldIndex, index);
        }
        break;
      }
      case 'parked':
        parked = true;
        break;
      case 'worker':
        workerIds.add(entry.placement.workerId);
        if (entry.target.kind !== 'none') {
          targetIds.add(entry.target.nodeId);
        }
        break;
      case 'results':
        results = true;
        if (layout.workersToResults !== undefined) {
          workersToResults = true;
        }
        break;
      default: {
        const _exhaustive: never = entry.placement;
        return _exhaustive;
      }
    }
  }

  return {
    appIds,
    queue,
    heldIndices,
    maxHeldIndex,
    parked,
    workerIds,
    runIds,
    targetIds,
    results,
    workersToResults,
  };
}

export function isStructuralEdgeLit(
  edge: StructuralEdge,
  highlight: FlowHighlight,
): boolean {
  switch (edge.link.kind) {
    case 'app_queue':
      return highlight.appIds.has(edge.link.appId) && highlight.queue;
    case 'queue_held':
      return edge.link.heldIndex <= highlight.maxHeldIndex;
    case 'queue_worker':
      return highlight.workerIds.has(edge.link.workerId);
    case 'worker_run':
      return highlight.runIds.has(edge.link.runId);
    default: {
      const _exhaustive: never = edge.link;
      return _exhaustive;
    }
  }
}

export function isActiveEdgeLit(
  edge: ActiveEdge,
  highlight: FlowHighlight,
): boolean {
  return (
    highlight.runIds.has(edge.runId) && highlight.targetIds.has(edge.targetId)
  );
}
