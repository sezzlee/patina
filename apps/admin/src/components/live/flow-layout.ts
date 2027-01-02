import type {
  LiveProviderScope,
  LiveWorker,
} from '@sezzlee/patina-contracts/admin';
import type {
  FlowApp,
  FlowGraph,
  FlowRun,
  HeldGroup,
  TargetNode,
} from './flow-graph';

const VIEW_WIDTH = 1250;
export const DOT_RADIUS = 5;
export const RUN_RING_RADIUS = 11;

export const FLOW_COLUMNS = {
  app: { x: 14, w: 152 },
  queue: { x: 202, w: 172 },
  worker: { x: 410, w: 144 },
  run: { x: 588, w: 216 },
  target: { x: 840, w: 180 },
  account: { x: 1056, w: 180 },
} as const;

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-/i;
const TOP = 36;
const GAP = 12;
const HELD_GAP = 18;
const PARKED_GAP = 20;
const WORKER_GAP = 18;
const RUN_GAP = 8;
const APP_H = 52;
const MAX_APPS = 4;
const WORKER_H = 52;
const WORKER_DRAINING_H = 64;
const RUN_H = 46;
const TARGET_H = 50;
const TARGET_COMPACT_H = 38;
const ACCOUNT_H = 52;
const DOT_STEP = 16;
const DOTS_PER_ROW = 9;
const MAX_FINISHED = 27;
const ROUTE_CLEARANCE = 18;
const RESULTS_ANCHOR_OFFSET = 26;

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
  readonly box: Box;
  readonly dot: Point;
};

export type TargetBox = {
  readonly target: TargetNode;
  readonly box: Box;
};

export type AccountBox = {
  readonly scope: LiveProviderScope;
  readonly box: Box;
};

export type DrawnRun = {
  readonly entry: FlowRun;
  readonly at: Point;
};

export type StructuralEdge = {
  readonly key: string;
  readonly d: string;
};

export type ActiveEdge = {
  readonly key: string;
  readonly d: string;
  readonly active: number;
};

export type FlowLayout = {
  readonly width: number;
  readonly height: number;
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
  readonly accounts: readonly AccountBox[];
  readonly idleAccountsY: number | undefined;
  readonly results: Box;
  readonly structuralEdges: readonly StructuralEdge[];
  readonly activeEdges: readonly ActiveEdge[];
  readonly workersToResultsPath: string | undefined;
  readonly drawnRuns: readonly DrawnRun[];
};

function dotRows(count: number): number {
  return Math.max(1, Math.ceil(count / DOTS_PER_ROW));
}

function dotGrid(box: Box, top: number, index: number): Point {
  return {
    x: box.x + 18 + (index % DOTS_PER_ROW) * DOT_STEP,
    y: box.y + top + Math.floor(index / DOTS_PER_ROW) * DOT_STEP,
  };
}

function dotBoxHeight(count: number, emptyHeight: number, top: number): number {
  if (count === 0) return emptyHeight;
  return top + (dotRows(count) - 1) * DOT_STEP + 18;
}

function targetHasSubtitle(target: TargetNode): boolean {
  switch (target.kind) {
    case 'model':
      return true;
    case 'tool':
      return target.tool.kind === 'named' && target.tool.group !== null;
    default: {
      const _exhaustive: never = target;
      return _exhaustive;
    }
  }
}

function curve(from: Box, to: Box): string {
  const a = { x: from.x + from.w, y: from.y + Math.min(from.h / 2, 32) };
  const b = { x: to.x, y: to.y + Math.min(to.h / 2, 32) };
  const mid = (a.x + b.x) / 2;
  return `M${String(a.x)} ${String(a.y)} C${String(mid)} ${String(a.y)} ${String(mid)} ${String(b.y)} ${String(b.x)} ${String(b.y)}`;
}

function verticalLine(from: Box, to: Box): string {
  const x = from.x + from.w / 2;
  return `M${String(x)} ${String(from.y + from.h)} L${String(x)} ${String(to.y)}`;
}

export function layoutFlow(graph: FlowGraph): FlowLayout {
  const apps: AppBox[] = graph.apps.slice(0, MAX_APPS).map((app, index) => ({
    app,
    box: {
      x: FLOW_COLUMNS.app.x,
      y: TOP + index * (APP_H + GAP),
      w: FLOW_COLUMNS.app.w,
      h: APP_H,
    },
  }));
  const appBoxes = new Map<string, Box>(
    apps.map(({ app, box }) => [app.id, box]),
  );
  const moreApps = Math.max(graph.apps.length - MAX_APPS, 0);
  const lastApp = apps[apps.length - 1];
  const lastAppBottom =
    lastApp === undefined ? TOP : lastApp.box.y + lastApp.box.h;
  const moreAppsY = moreApps > 0 ? lastAppBottom + 16 : undefined;
  const appsBottom = moreAppsY === undefined ? lastAppBottom : moreAppsY + 8;

  const queue: Box = {
    x: FLOW_COLUMNS.queue.x,
    y: TOP,
    w: FLOW_COLUMNS.queue.w,
    h: dotBoxHeight(graph.queue.length, 52, 56),
  };

  let queueColBottom = queue.y + queue.h;
  const held: HeldBox[] = [];
  if (graph.heldGroups.length > 0) {
    let heldY = queueColBottom + HELD_GAP;
    for (const group of graph.heldGroups) {
      const h = dotBoxHeight(group.runs.length, 52, 56);
      const box: Box = {
        x: FLOW_COLUMNS.queue.x,
        y: heldY,
        w: FLOW_COLUMNS.queue.w,
        h,
      };
      held.push({ group, box });
      heldY += h + GAP;
    }
    const lastHeld = held[held.length - 1];
    if (lastHeld !== undefined) {
      queueColBottom = lastHeld.box.y + lastHeld.box.h;
    }
  }

  let parked: Box | undefined;
  if (graph.parked.length > 0) {
    parked = {
      x: FLOW_COLUMNS.queue.x,
      y: queueColBottom + PARKED_GAP,
      w: FLOW_COLUMNS.queue.w,
      h: dotBoxHeight(graph.parked.length, 52, 56),
    };
    queueColBottom = parked.y + parked.h;
  }

  const workers: WorkerBox[] = [];
  const workerBoxById = new Map<string, Box>();
  const runRows: RunRowBox[] = [];
  const runCenterByTargetId = new Map<string, number[]>();

  let workerCursorY = TOP;
  let workersBottom = TOP;
  let runsBottom = TOP;

  for (let index = 0; index < graph.workers.length; index += 1) {
    const item = graph.workers[index];
    if (item === undefined) continue;
    const { worker, runs: workerRuns } = item;
    const workerH = worker.draining ? WORKER_DRAINING_H : WORKER_H;
    const runsH =
      workerRuns.length === 0
        ? 0
        : workerRuns.length * RUN_H + (workerRuns.length - 1) * RUN_GAP;
    const groupH = Math.max(workerH, runsH);
    const workerY = Math.round(workerCursorY + (groupH - workerH) / 2);

    const workerBox: Box = {
      x: FLOW_COLUMNS.worker.x,
      y: workerY,
      w: FLOW_COLUMNS.worker.w,
      h: workerH,
    };
    const displayName =
      worker.name === null || UUID.test(worker.name) ? null : worker.name;
    workers.push({
      worker,
      index,
      displayName,
      used: workerRuns.length,
      box: workerBox,
    });
    workerBoxById.set(worker.instanceId, workerBox);
    workersBottom = Math.max(workersBottom, workerBox.y + workerBox.h);

    if (workerRuns.length > 0) {
      let rowY = Math.round(workerCursorY + (groupH - runsH) / 2);
      for (const entry of workerRuns) {
        const rowBox: Box = {
          x: FLOW_COLUMNS.run.x,
          y: rowY,
          w: FLOW_COLUMNS.run.w,
          h: RUN_H,
        };
        const centerY = rowBox.y + rowBox.h / 2;
        runRows.push({
          entry,
          workerId: worker.instanceId,
          box: rowBox,
          dot: { x: rowBox.x + 22, y: centerY },
        });
        if (entry.target.kind === 'model' || entry.target.kind === 'tool') {
          let centers = runCenterByTargetId.get(entry.target.nodeId);
          if (centers === undefined) {
            centers = [];
            runCenterByTargetId.set(entry.target.nodeId, centers);
          }
          centers.push(centerY);
        }
        runsBottom = Math.max(runsBottom, rowBox.y + rowBox.h);
        rowY += RUN_H + RUN_GAP;
      }
    }

    workerCursorY += groupH + WORKER_GAP;
  }

  const targets: TargetBox[] = [];
  const targetBoxById = new Map<string, Box>();
  let targetCursorY = TOP;
  let targetsBottom = TOP;

  for (const target of graph.targets) {
    const h = targetHasSubtitle(target) ? TARGET_H : TARGET_COMPACT_H;
    const centers = runCenterByTargetId.get(target.id);
    const desiredY =
      centers !== undefined && centers.length > 0
        ? Math.round(
            centers.reduce((sum, y) => sum + y, 0) / centers.length - h / 2,
          )
        : targetCursorY;
    const y = Math.max(targetCursorY, desiredY);
    const box: Box = {
      x: FLOW_COLUMNS.target.x,
      y,
      w: FLOW_COLUMNS.target.w,
      h,
    };
    targets.push({ target, box });
    targetBoxById.set(target.id, box);
    targetsBottom = Math.max(targetsBottom, box.y + box.h);
    targetCursorY = y + h + GAP;
  }

  const modelCentersByScopeId = new Map<string, number[]>();
  for (const edge of graph.modelAccountEdges) {
    const modelBox = targetBoxById.get(edge.modelId);
    if (modelBox === undefined) continue;
    let centers = modelCentersByScopeId.get(edge.scopeId);
    if (centers === undefined) {
      centers = [];
      modelCentersByScopeId.set(edge.scopeId, centers);
    }
    centers.push(modelBox.y + modelBox.h / 2);
  }

  const accounts: AccountBox[] = [];
  const accountBoxById = new Map<string, Box>();
  let accountCursorY = TOP;
  let accountsBottom = TOP;

  for (const scope of graph.accounts) {
    const centers = modelCentersByScopeId.get(scope.id);
    const desiredY =
      centers !== undefined && centers.length > 0
        ? Math.round(
            centers.reduce((sum, y) => sum + y, 0) / centers.length -
              ACCOUNT_H / 2,
          )
        : accountCursorY;
    const y = Math.max(accountCursorY, desiredY);
    const box: Box = {
      x: FLOW_COLUMNS.account.x,
      y,
      w: FLOW_COLUMNS.account.w,
      h: ACCOUNT_H,
    };
    accounts.push({ scope, box });
    accountBoxById.set(scope.id, box);
    accountsBottom = Math.max(accountsBottom, box.y + box.h);
    accountCursorY = y + ACCOUNT_H + GAP;
  }

  let idleAccountsY: number | undefined;
  if (graph.idleAccountCount > 0) {
    idleAccountsY = accounts.length === 0 ? TOP + 14 : accountsBottom + 16;
    accountsBottom = idleAccountsY + 10;
  }

  const drawnFinished = graph.results.slice(0, MAX_FINISHED);
  const resultsH = dotBoxHeight(drawnFinished.length, 64, 68);
  const minResultsY = accountsBottom > TOP ? accountsBottom + 22 : TOP;
  const betweenBottom = Math.max(workersBottom, runsBottom, targetsBottom);
  const resultsY =
    workers.length > 0
      ? Math.max(
          minResultsY,
          betweenBottom + ROUTE_CLEARANCE - RESULTS_ANCHOR_OFFSET,
        )
      : minResultsY;

  const results: Box = {
    x: FLOW_COLUMNS.account.x,
    y: resultsY,
    w: FLOW_COLUMNS.account.w,
    h: resultsH,
  };

  let workersToResultsPath: string | undefined;
  let routeY = 0;
  const lastWorker = workers[workers.length - 1];
  if (lastWorker !== undefined) {
    const startX = lastWorker.box.x + lastWorker.box.w / 2;
    const startY = lastWorker.box.y + lastWorker.box.h;
    routeY = results.y + RESULTS_ANCHOR_OFFSET;
    const radius = Math.min(10, Math.max(0, routeY - startY));
    workersToResultsPath = `M${String(startX)} ${String(startY)} L${String(startX)} ${String(routeY - radius)} Q${String(startX)} ${String(routeY)} ${String(startX + radius)} ${String(routeY)} L${String(results.x)} ${String(routeY)}`;
  }

  const structuralEdges: StructuralEdge[] = [];
  for (const { app, box } of apps) {
    structuralEdges.push({ key: `a-${app.id}`, d: curve(box, queue) });
  }
  const firstHeld = held[0];
  if (firstHeld !== undefined) {
    structuralEdges.push({
      key: 'q-held-0',
      d: verticalLine(queue, firstHeld.box),
    });
    for (let index = 1; index < held.length; index += 1) {
      const prev = held[index - 1];
      const next = held[index];
      if (prev !== undefined && next !== undefined) {
        structuralEdges.push({
          key: `q-held-${String(index)}`,
          d: verticalLine(prev.box, next.box),
        });
      }
    }
  }
  for (const { worker, box } of workers) {
    structuralEdges.push({
      key: `q-w-${worker.instanceId}`,
      d: curve(queue, box),
    });
  }
  for (const row of runRows) {
    const workerBox = workerBoxById.get(row.workerId);
    if (workerBox !== undefined) {
      structuralEdges.push({
        key: `w-r-${row.entry.run.runId}`,
        d: curve(workerBox, row.box),
      });
    }
  }

  const activeEdges: ActiveEdge[] = [];
  for (const row of runRows) {
    const { target } = row.entry;
    if (target.kind === 'none') continue;
    const targetBox = targetBoxById.get(target.nodeId);
    if (targetBox !== undefined) {
      activeEdges.push({
        key: `r-t-${row.entry.run.runId}`,
        d: curve(row.box, targetBox),
        active: 1,
      });
    }
  }
  for (const edge of graph.modelAccountEdges) {
    const modelBox = targetBoxById.get(edge.modelId);
    const accountBox = accountBoxById.get(edge.scopeId);
    if (modelBox !== undefined && accountBox !== undefined) {
      activeEdges.push({
        key: `m-a-${edge.modelId}-${edge.scopeId}`,
        d: curve(modelBox, accountBox),
        active: edge.count,
      });
    }
  }

  const drawnRuns: DrawnRun[] = [];
  graph.queue.forEach((entry, index) => {
    drawnRuns.push({ entry, at: dotGrid(queue, 56, index) });
  });
  for (const { group, box } of held) {
    group.runs.forEach((entry, index) => {
      drawnRuns.push({ entry, at: dotGrid(box, 56, index) });
    });
  }
  if (parked !== undefined) {
    graph.parked.forEach((entry, index) => {
      drawnRuns.push({ entry, at: dotGrid(parked, 56, index) });
    });
  }
  for (const row of runRows) {
    drawnRuns.push({ entry: row.entry, at: row.dot });
  }
  drawnFinished.forEach((entry, index) => {
    drawnRuns.push({ entry, at: dotGrid(results, 68, index) });
  });

  const height =
    Math.max(
      appsBottom,
      queueColBottom,
      betweenBottom,
      results.y + results.h,
      routeY,
    ) + 16;

  return {
    width: VIEW_WIDTH,
    height,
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
    accounts,
    idleAccountsY,
    results,
    structuralEdges,
    activeEdges,
    workersToResultsPath,
    drawnRuns,
  };
}
