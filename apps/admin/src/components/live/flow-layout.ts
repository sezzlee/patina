import type { LiveWorker } from '@sezzlee/patina-contracts/admin';
import type {
  FlowApp,
  FlowGraph,
  FlowRun,
  HeldGroup,
  TargetNode,
  ToolGroup,
} from './flow-graph.ts';

const VIEW_WIDTH = 1290;
export const DOT_RADIUS = 5;
export const RUN_RING_RADIUS = 11;
const QUEUE_DOTS_PER_ROW = 12;
const RESULTS_DOTS_PER_ROW = 9;
export const MAX_FINISHED = 27;

export const FLOW_COLUMNS = {
  app: { x: 12, w: 148 },
  queue: { x: 186, w: 226 },
  worker: { x: 440, w: 132 },
  run: { x: 598, w: 204 },
  target: { x: 878, w: 204 },
  results: { x: 1110, w: 168 },
} as const;

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-/i;
const TOP = 36;
const GAP = 12;
const HELD_GAP = 18;
const PARKED_GAP = 20;
const WORKER_GAP = 18;
const RUN_GAP = 8;
const APP_H = 52;
const WORKER_H = 52;
const WORKER_DRAINING_H = 64;
const RUN_H = 46;
const TOOL_H = 48;
const TARGET_SECTION_GAP = 16;
const MODELS_TOP = TOP + 3 * TOOL_H + 2 * GAP + TARGET_SECTION_GAP;
const MODEL_H = 82;
const DOT_STEP = 16;
const RESULTS_H = 118;
const BRACKET_GAP = 14;
const BRACKET_RADIUS = 6;
const ROUTE_CLEARANCE = 16;
const ROUTE_TURN_RADIUS = 10;

export type Box = {
  readonly x: number;
  readonly y: number;
  readonly w: number;
  readonly h: number;
};

export type Point = {
  readonly x: number;
  readonly y: number;
};

export type AppBox = {
  readonly app: FlowApp;
  readonly box: Box;
};

export type HeldBox = {
  readonly group: HeldGroup;
  readonly index: number;
  readonly box: Box;
};

export type WorkerBox = {
  readonly worker: LiveWorker;
  readonly index: number;
  readonly displayName: string | null;
  readonly used: number;
  readonly box: Box;
};

export type RunRowBox = {
  readonly entry: FlowRun;
  readonly workerId: string;
  readonly row: number;
  readonly box: Box;
  readonly dot: Point;
};

export type TargetBox = {
  readonly target: TargetNode;
  readonly box: Box;
};

export type DrawnRun = {
  readonly entry: FlowRun;
  readonly at: Point;
};

export type StructuralEdgeLink =
  | { readonly kind: 'app_queue'; readonly appId: string }
  | { readonly kind: 'queue_held'; readonly heldIndex: number }
  | { readonly kind: 'queue_worker'; readonly workerId: string }
  | {
      readonly kind: 'worker_run';
      readonly workerId: string;
      readonly runId: string;
    };

export type StructuralEdge = {
  readonly key: string;
  readonly d: string;
  readonly link: StructuralEdgeLink;
};

export type ActiveEdge = {
  readonly key: string;
  readonly d: string;
  readonly runId: string;
  readonly targetId: string;
};

export type WorkersToResultsRoute = {
  readonly bracketPath: string;
  readonly linePath: string;
  readonly routeY: number;
};

export type FlowLayoutReserved = {
  readonly queueDotRows?: number;
  readonly minHeight?: number;
};

export type FlowLayout = {
  readonly width: number;
  readonly height: number;
  readonly contentHeight: number;
  readonly neededHeight: number;
  readonly graph: FlowGraph;
  readonly apps: readonly AppBox[];
  readonly appBoxes: ReadonlyMap<string, Box>;
  readonly moreApps: number;
  readonly moreAppsY: number | undefined;
  readonly queue: Box;
  readonly held: readonly HeldBox[];
  readonly parked: Box | undefined;
  readonly workers: readonly WorkerBox[];
  readonly runRows: readonly RunRowBox[];
  readonly targets: readonly TargetBox[];
  readonly results: Box;
  readonly structuralEdges: readonly StructuralEdge[];
  readonly activeEdges: readonly ActiveEdge[];
  readonly workersToResults: WorkersToResultsRoute | undefined;
  readonly drawnRuns: readonly DrawnRun[];
};

export function queueDotRowsNeeded(count: number): number {
  return count === 0 ? 0 : Math.ceil(count / QUEUE_DOTS_PER_ROW);
}

function dotGrid(box: Box, top: number, index: number, perRow: number): Point {
  return {
    x: box.x + 18 + (index % perRow) * DOT_STEP,
    y: box.y + top + Math.floor(index / perRow) * DOT_STEP,
  };
}

function dotBoxHeightForRows(
  rows: number,
  emptyHeight: number,
  top: number,
): number {
  if (rows === 0) return emptyHeight;
  return top + (rows - 1) * DOT_STEP + 18;
}

function dotBoxHeight(
  count: number,
  emptyHeight: number,
  top: number,
  perRow: number,
): number {
  const rows = count === 0 ? 0 : Math.ceil(count / perRow);
  return dotBoxHeightForRows(rows, emptyHeight, top);
}

function toolIndexOf(group: ToolGroup): number {
  switch (group) {
    case 'sandbox':
      return 0;
    case 'web':
      return 1;
    case 'mcp':
      return 2;
    default: {
      const _exhaustive: never = group;
      return _exhaustive;
    }
  }
}

const TARGET_ENTRY_INSET = 12;

function curveTo(from: Box, to: Box, toY: number): string {
  const a = { x: from.x + from.w, y: from.y + Math.min(from.h / 2, 26) };
  const b = { x: to.x, y: toY };
  const mid = (a.x + b.x) / 2;
  return `M${String(a.x)} ${String(a.y)} C${String(mid)} ${String(a.y)} ${String(mid)} ${String(b.y)} ${String(b.x)} ${String(b.y)}`;
}

function curve(from: Box, to: Box): string {
  return curveTo(from, to, to.y + Math.min(to.h / 2, 26));
}

function targetEntryY(box: Box, index: number, total: number): number {
  if (total <= 1) return box.y + Math.min(box.h / 2, 26);
  const inset = Math.min(TARGET_ENTRY_INSET, box.h / 4);
  const span = box.h - inset * 2;
  return Math.round((box.y + inset + (index / (total - 1)) * span) * 10) / 10;
}

function verticalLine(from: Box, to: Box): string {
  const x = from.x + from.w / 2;
  return `M${String(x)} ${String(from.y + from.h)} L${String(x)} ${String(to.y)}`;
}

export function layoutFlow(
  graph: FlowGraph,
  reserved?: FlowLayoutReserved,
): FlowLayout {
  const apps: AppBox[] = graph.apps.map((app) => ({
    app,
    box: {
      x: FLOW_COLUMNS.app.x,
      y: TOP + app.slot * (APP_H + GAP),
      w: FLOW_COLUMNS.app.w,
      h: APP_H,
    },
  }));
  const appBoxes = new Map<string, Box>(
    apps.map(({ app, box }) => [app.id, box]),
  );
  const moreApps = graph.moreApps;
  const lastAppBottom =
    apps.length === 0 ? TOP : Math.max(...apps.map(({ box }) => box.y + box.h));
  const moreAppsY = moreApps > 0 ? lastAppBottom + 16 : undefined;
  const appsBottom = moreAppsY === undefined ? lastAppBottom : moreAppsY + 8;

  const neededQueueRows = queueDotRowsNeeded(graph.queue.length);
  const effectiveQueueRows = Math.max(
    neededQueueRows,
    reserved?.queueDotRows ?? 0,
  );
  const queueNeededH = dotBoxHeightForRows(neededQueueRows, 52, 56);
  const queue: Box = {
    x: FLOW_COLUMNS.queue.x,
    y: TOP,
    w: FLOW_COLUMNS.queue.w,
    h: dotBoxHeightForRows(effectiveQueueRows, 52, 56),
  };

  let queueColBottom = queue.y + queue.h;
  let neededQueueColBottom = queue.y + queueNeededH;
  const held: HeldBox[] = [];
  if (graph.heldGroups.length > 0) {
    let heldY = queueColBottom + HELD_GAP;
    let neededHeldY = neededQueueColBottom + HELD_GAP;
    for (let index = 0; index < graph.heldGroups.length; index += 1) {
      const group = graph.heldGroups[index];
      if (group === undefined) continue;
      const h = dotBoxHeight(group.runs.length, 52, 56, QUEUE_DOTS_PER_ROW);
      const box: Box = {
        x: FLOW_COLUMNS.queue.x,
        y: heldY,
        w: FLOW_COLUMNS.queue.w,
        h,
      };
      held.push({ group, index, box });
      heldY += h + GAP;
      neededHeldY += h + GAP;
    }
    const lastHeld = held[held.length - 1];
    if (lastHeld !== undefined) {
      queueColBottom = lastHeld.box.y + lastHeld.box.h;
      neededQueueColBottom = neededHeldY - GAP;
    }
  }

  let parked: Box | undefined;
  if (graph.parked.length > 0) {
    const parkedH = dotBoxHeight(
      graph.parked.length,
      52,
      56,
      QUEUE_DOTS_PER_ROW,
    );
    parked = {
      x: FLOW_COLUMNS.queue.x,
      y: queueColBottom + PARKED_GAP,
      w: FLOW_COLUMNS.queue.w,
      h: parkedH,
    };
    queueColBottom = parked.y + parked.h;
    neededQueueColBottom = neededQueueColBottom + PARKED_GAP + parkedH;
  }

  const workers: WorkerBox[] = [];
  const workerBoxById = new Map<string, Box>();
  const runRows: RunRowBox[] = [];

  let workerCursorY = TOP;
  let neededWorkerCursorY = TOP;
  let workersAndRunsBottom = TOP;
  let neededWorkersAndRunsBottom = TOP;

  for (let index = 0; index < graph.workers.length; index += 1) {
    const item = graph.workers[index];
    if (item === undefined) continue;
    const { worker, rows, reservedRows } = item;
    const workerH = worker.draining ? WORKER_DRAINING_H : WORKER_H;
    const maxRowCount =
      rows.length === 0 ? 0 : Math.max(...rows.map(({ row }) => row)) + 1;
    const effectiveRows = Math.max(reservedRows, maxRowCount);
    const runsH =
      effectiveRows === 0
        ? 0
        : effectiveRows * RUN_H + (effectiveRows - 1) * RUN_GAP;
    const neededRunsH =
      maxRowCount === 0 ? 0 : maxRowCount * RUN_H + (maxRowCount - 1) * RUN_GAP;
    const groupH = Math.max(workerH, runsH);
    const neededGroupH = Math.max(workerH, neededRunsH);

    const workerBox: Box = {
      x: FLOW_COLUMNS.worker.x,
      y: workerCursorY,
      w: FLOW_COLUMNS.worker.w,
      h: workerH,
    };
    const displayName =
      worker.name === null || UUID.test(worker.name) ? null : worker.name;
    workers.push({
      worker,
      index,
      displayName,
      used: rows.length,
      box: workerBox,
    });
    workerBoxById.set(worker.instanceId, workerBox);

    for (const { entry, row } of rows) {
      const rowY = workerCursorY + row * (RUN_H + RUN_GAP);
      const rowBox: Box = {
        x: FLOW_COLUMNS.run.x,
        y: rowY,
        w: FLOW_COLUMNS.run.w,
        h: RUN_H,
      };
      runRows.push({
        entry,
        workerId: worker.instanceId,
        row,
        box: rowBox,
        dot: { x: rowBox.x + 22, y: rowBox.y + rowBox.h / 2 },
      });
    }

    workersAndRunsBottom = Math.max(
      workersAndRunsBottom,
      workerCursorY + groupH,
    );
    neededWorkersAndRunsBottom = Math.max(
      neededWorkersAndRunsBottom,
      neededWorkerCursorY + neededGroupH,
    );
    workerCursorY += groupH + WORKER_GAP;
    neededWorkerCursorY += neededGroupH + WORKER_GAP;
  }

  const targets: TargetBox[] = [];
  const targetBoxById = new Map<string, Box>();
  let targetsBottom = TOP;
  let neededTargetsBottom = TOP;

  for (const target of graph.targets) {
    let box: Box;
    switch (target.kind) {
      case 'tool': {
        const y = TOP + toolIndexOf(target.group) * (TOOL_H + GAP);
        box = {
          x: FLOW_COLUMNS.target.x,
          y,
          w: FLOW_COLUMNS.target.w,
          h: TOOL_H,
        };
        neededTargetsBottom = Math.max(neededTargetsBottom, box.y + box.h);
        break;
      }
      case 'model': {
        const y = MODELS_TOP + target.slot * (MODEL_H + GAP);
        box = {
          x: FLOW_COLUMNS.target.x,
          y,
          w: FLOW_COLUMNS.target.w,
          h: MODEL_H,
        };
        if (!target.idle) {
          neededTargetsBottom = Math.max(neededTargetsBottom, box.y + box.h);
        }
        break;
      }
      default: {
        const _exhaustive: never = target;
        return _exhaustive;
      }
    }
    targets.push({ target, box });
    targetBoxById.set(target.id, box);
    targetsBottom = Math.max(targetsBottom, box.y + box.h);
  }

  const results: Box = {
    x: FLOW_COLUMNS.results.x,
    y: TOP,
    w: FLOW_COLUMNS.results.w,
    h: RESULTS_H,
  };

  let workersToResults: WorkersToResultsRoute | undefined;
  if (workers.length > 0) {
    const leftX = FLOW_COLUMNS.worker.x;
    const rightX = FLOW_COLUMNS.run.x + FLOW_COLUMNS.run.w;
    const midX = Math.round((leftX + rightX) / 2);
    const bracketY = workersAndRunsBottom + BRACKET_GAP;
    const bracketPath = `M${String(leftX)} ${String(bracketY - BRACKET_RADIUS)} Q${String(leftX)} ${String(bracketY)} ${String(leftX + BRACKET_RADIUS)} ${String(bracketY)} L${String(rightX - BRACKET_RADIUS)} ${String(bracketY)} Q${String(rightX)} ${String(bracketY)} ${String(rightX)} ${String(bracketY - BRACKET_RADIUS)}`;

    const routeY = Math.max(
      bracketY + BRACKET_GAP,
      targetsBottom + ROUTE_CLEARANCE,
      results.y + results.h + ROUTE_CLEARANCE,
    );
    const resultsCenterX = Math.round(results.x + results.w / 2);
    const resultsBottomY = results.y + results.h;
    const linePath = `M${String(midX)} ${String(bracketY)} L${String(midX)} ${String(routeY - ROUTE_TURN_RADIUS)} Q${String(midX)} ${String(routeY)} ${String(midX + ROUTE_TURN_RADIUS)} ${String(routeY)} L${String(resultsCenterX - ROUTE_TURN_RADIUS)} ${String(routeY)} Q${String(resultsCenterX)} ${String(routeY)} ${String(resultsCenterX)} ${String(routeY - ROUTE_TURN_RADIUS)} L${String(resultsCenterX)} ${String(resultsBottomY)}`;

    workersToResults = {
      bracketPath,
      linePath,
      routeY,
    };
  }

  const structuralEdges: StructuralEdge[] = [];
  for (const { app, box } of apps) {
    structuralEdges.push({
      key: `a-${app.id}`,
      d: curve(box, queue),
      link: { kind: 'app_queue', appId: app.id },
    });
  }
  const firstHeld = held[0];
  if (firstHeld !== undefined) {
    structuralEdges.push({
      key: 'q-held-0',
      d: verticalLine(queue, firstHeld.box),
      link: { kind: 'queue_held', heldIndex: 0 },
    });
    for (let index = 1; index < held.length; index += 1) {
      const prev = held[index - 1];
      const next = held[index];
      if (prev !== undefined && next !== undefined) {
        structuralEdges.push({
          key: `q-held-${String(index)}`,
          d: verticalLine(prev.box, next.box),
          link: { kind: 'queue_held', heldIndex: index },
        });
      }
    }
  }
  for (const { worker, box } of workers) {
    structuralEdges.push({
      key: `q-w-${worker.instanceId}`,
      d: curve(queue, box),
      link: { kind: 'queue_worker', workerId: worker.instanceId },
    });
  }
  for (const row of runRows) {
    const workerBox = workerBoxById.get(row.workerId);
    if (workerBox !== undefined) {
      structuralEdges.push({
        key: `w-r-${row.entry.run.runId}`,
        d: curve(workerBox, row.box),
        link: {
          kind: 'worker_run',
          workerId: row.workerId,
          runId: row.entry.run.runId,
        },
      });
    }
  }

  const rowsByTargetId = new Map<string, RunRowBox[]>();
  for (const row of runRows) {
    const { target } = row.entry;
    if (target.kind === 'none') continue;
    let group = rowsByTargetId.get(target.nodeId);
    if (group === undefined) {
      group = [];
      rowsByTargetId.set(target.nodeId, group);
    }
    group.push(row);
  }

  const entryYByRunId = new Map<string, number>();
  for (const [targetId, group] of rowsByTargetId.entries()) {
    const targetBox = targetBoxById.get(targetId);
    if (targetBox === undefined) continue;
    const ordered = [...group].sort((a, b) => a.box.y - b.box.y);
    for (let index = 0; index < ordered.length; index += 1) {
      const row = ordered[index];
      if (row === undefined) continue;
      entryYByRunId.set(
        row.entry.run.runId,
        targetEntryY(targetBox, index, ordered.length),
      );
    }
  }

  const activeEdges: ActiveEdge[] = [];
  for (const row of runRows) {
    const { target } = row.entry;
    if (target.kind === 'none') continue;
    const targetBox = targetBoxById.get(target.nodeId);
    const entryY = entryYByRunId.get(row.entry.run.runId);
    if (targetBox !== undefined && entryY !== undefined) {
      activeEdges.push({
        key: `r-t-${row.entry.run.runId}`,
        d: curveTo(row.box, targetBox, entryY),
        runId: row.entry.run.runId,
        targetId: target.nodeId,
      });
    }
  }

  const drawnFinished = graph.results.slice(0, MAX_FINISHED);
  const drawnRuns: DrawnRun[] = [];
  graph.queue.forEach((entry, index) => {
    drawnRuns.push({
      entry,
      at: dotGrid(queue, 56, index, QUEUE_DOTS_PER_ROW),
    });
  });
  for (const { group, box } of held) {
    group.runs.forEach((entry, index) => {
      drawnRuns.push({
        entry,
        at: dotGrid(box, 56, index, QUEUE_DOTS_PER_ROW),
      });
    });
  }
  if (parked !== undefined) {
    graph.parked.forEach((entry, index) => {
      drawnRuns.push({
        entry,
        at: dotGrid(parked, 56, index, QUEUE_DOTS_PER_ROW),
      });
    });
  }
  for (const row of runRows) {
    drawnRuns.push({ entry: row.entry, at: row.dot });
  }
  drawnFinished.forEach((entry, index) => {
    drawnRuns.push({
      entry,
      at: dotGrid(results, 68, index, RESULTS_DOTS_PER_ROW),
    });
  });

  const neededRouteY =
    workers.length > 0
      ? Math.max(
          neededWorkersAndRunsBottom + BRACKET_GAP * 2,
          neededTargetsBottom + ROUTE_CLEARANCE,
          results.y + results.h + ROUTE_CLEARANCE,
        )
      : 0;

  const contentHeight =
    Math.max(
      appsBottom,
      queueColBottom,
      workersAndRunsBottom,
      targetsBottom,
      results.y + results.h,
      workersToResults?.routeY ?? 0,
    ) + 16;
  const neededHeight =
    Math.max(
      appsBottom,
      neededQueueColBottom,
      neededWorkersAndRunsBottom,
      neededTargetsBottom,
      results.y + results.h,
      neededRouteY,
    ) + 16;
  const height = Math.max(contentHeight, reserved?.minHeight ?? 0);

  return {
    width: VIEW_WIDTH,
    height,
    contentHeight,
    neededHeight,
    graph,
    apps,
    appBoxes,
    moreApps,
    moreAppsY,
    queue,
    held,
    parked,
    workers,
    runRows,
    targets,
    results,
    structuralEdges,
    activeEdges,
    workersToResults,
    drawnRuns,
  };
}
