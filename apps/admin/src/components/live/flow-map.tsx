import { m } from '@/paraglide/messages';
import type {
  LiveBoardRun,
  LiveProviderScope,
  LiveWorker,
} from '@sezzlee/patina-contracts/admin';
import { useNavigate } from '@tanstack/react-router';
import { AnimatePresence, motion, useReducedMotion } from 'motion/react';
import { useMemo, useState } from 'react';
import {
  buildFlowGraph,
  TOOL_GROUPS,
  type FlowGraph,
  type FlowRun,
  type RunActivity,
  type ToolGroup,
} from '@/components/live/flow-graph';
import {
  formatCooldownOpensIn,
  heldReasonTitle,
} from '@/components/live/live-format';
import type { LiveBoardState } from '@/hooks/use-live-board';
import { useLiveNow } from '@/hooks/use-live-clock';
import { cn } from '@/lib/utils';

const WIDTH = 1000;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-/i;
const COL = {
  app: { x: 16, w: 176 },
  queue: { x: 262, w: 176 },
  worker: { x: 508, w: 212 },
  dest: { x: 792, w: 192 },
} as const;
const TOP = 36;
const GAP = 14;
const APP_H = 52;
const MAX_APPS = 4;
const DOT = 5;
const DOT_STEP = 16;
const DOTS_PER_ROW = 9;
const SLOT_COLS = 4;
const SLOT_STEP = 46;
const SLOT_R = 15;
const MAX_FINISHED = 27;

type Box = { x: number; y: number; w: number; h: number };
type Point = { x: number; y: number };

type DrawnRun = {
  readonly entry: FlowRun;
  readonly at: Point;
};

type Layout = {
  height: number;
  graph: FlowGraph;
  apps: { id: string; name: string; box: Box; count: number }[];
  appBoxes: ReadonlyMap<string, Box>;
  moreApps: number;
  results: Box;
  queue: Box;
  parked: Box | undefined;
  workers: {
    worker: LiveWorker;
    label: string;
    box: Box;
    slots: Point[];
    used: number;
  }[];
  providers: { scope: LiveProviderScope; box: Box }[];
  tools: { tool: ToolGroup; box: Box }[];
  drawnRuns: readonly DrawnRun[];
};

function dotGrid(box: Box, top: number, index: number): Point {
  return {
    x: box.x + 18 + (index % DOTS_PER_ROW) * DOT_STEP,
    y: box.y + top + Math.floor(index / DOTS_PER_ROW) * DOT_STEP,
  };
}

function rows(count: number, perRow: number): number {
  return Math.max(1, Math.ceil(count / perRow));
}

function layout(
  runs: ReadonlyMap<string, LiveBoardRun>,
  workerList: readonly LiveWorker[],
  providerScopes: readonly LiveProviderScope[],
): Layout {
  const graph = buildFlowGraph({
    runs: runs.values(),
    workers: workerList,
    providerScopes,
  });

  const apps = graph.apps.slice(0, MAX_APPS).map((app, index) => ({
    id: app.id,
    name: app.name,
    count: app.activeCount,
    box: {
      x: COL.app.x,
      y: TOP + index * (APP_H + GAP),
      w: COL.app.w,
      h: APP_H,
    },
  }));
  const appBoxes = new Map(apps.map(({ id, box }) => [id, box]));
  const appsBottom = TOP + Math.max(apps.length, 1) * (APP_H + GAP);

  const queueH = 64 + rows(graph.queue.length, DOTS_PER_ROW) * DOT_STEP;
  const queue: Box = { x: COL.queue.x, y: TOP, w: COL.queue.w, h: queueH };
  const parked: Box | undefined =
    graph.parked.length === 0
      ? undefined
      : {
          x: COL.queue.x,
          y: queue.y + queue.h + GAP,
          w: COL.queue.w,
          h: 64 + rows(graph.parked.length, DOTS_PER_ROW) * DOT_STEP,
        };

  let workerY = TOP;
  const workers = workerList.map((worker, index) => {
    const slotted = graph.byWorker.get(worker.instanceId) ?? [];
    const total = Math.max(worker.slots, slotted.length, 1);
    const h = 52 + rows(total, SLOT_COLS) * SLOT_STEP;
    const box = { x: COL.worker.x, y: workerY, w: COL.worker.w, h };
    workerY += h + GAP;
    const slots = Array.from({ length: total }, (_, slot) => ({
      x: box.x + 30 + (slot % SLOT_COLS) * SLOT_STEP,
      y: box.y + 66 + Math.floor(slot / SLOT_COLS) * SLOT_STEP,
    }));
    return {
      worker,
      label:
        worker.name === null || UUID.test(worker.name)
          ? m.live_board_worker({ number: index + 1 })
          : worker.name,
      box,
      slots,
      used: slotted.length,
    };
  });

  let destY = TOP;
  const providers = providerScopes.map((scope) => {
    const box = { x: COL.dest.x, y: destY, w: COL.dest.w, h: 52 };
    destY += 52 + GAP;
    return { scope, box };
  });
  destY += 10;
  const tools = TOOL_GROUPS.map((tool) => {
    const box = { x: COL.dest.x, y: destY, w: COL.dest.w, h: 46 };
    destY += 46 + GAP;
    return { tool, box };
  });

  const drawnFinished = graph.results.slice(0, MAX_FINISHED);
  const resultsH = 72 + rows(drawnFinished.length, DOTS_PER_ROW) * DOT_STEP;
  const results: Box = {
    x: COL.app.x,
    y: appsBottom + 18,
    w: COL.app.w,
    h: resultsH,
  };

  const drawnRuns: DrawnRun[] = [];
  graph.queue.forEach((entry, index) => {
    drawnRuns.push({ entry, at: dotGrid(queue, 58, index) });
  });
  if (parked !== undefined) {
    graph.parked.forEach((entry, index) => {
      drawnRuns.push({ entry, at: dotGrid(parked, 58, index) });
    });
  }
  drawnFinished.forEach((entry, index) => {
    drawnRuns.push({ entry, at: dotGrid(results, 66, index) });
  });
  for (const { worker, slots } of workers) {
    const list = graph.byWorker.get(worker.instanceId) ?? [];
    list.forEach((entry, index) => {
      const slot = slots[index];
      if (slot !== undefined) drawnRuns.push({ entry, at: slot });
    });
  }

  const queueBottom =
    parked === undefined ? queue.y + queue.h : parked.y + parked.h;
  const height =
    Math.max(results.y + results.h, queueBottom, workerY, destY) + 12;

  return {
    height,
    graph,
    apps,
    appBoxes,
    moreApps: Math.max(graph.apps.length - MAX_APPS, 0),
    results,
    queue,
    parked,
    workers,
    providers,
    tools,
    drawnRuns,
  };
}

function curve(from: Box, to: Box): string {
  const a = { x: from.x + from.w, y: from.y + Math.min(from.h / 2, 26) };
  const b = { x: to.x, y: to.y + Math.min(to.h / 2, 26) };
  const mid = (a.x + b.x) / 2;
  return `M${String(a.x)} ${String(a.y)} C${String(mid)} ${String(a.y)} ${String(mid)} ${String(b.y)} ${String(b.x)} ${String(b.y)}`;
}

export function FlowMap({ board }: { board: LiveBoardState }) {
  const reduceMotion = useReducedMotion();
  const navigate = useNavigate();
  const nowMs = useLiveNow(board.connection === 'live');
  const view = useMemo(
    () => layout(board.runs, board.workers, board.providerScopes),
    [board.runs, board.workers, board.providerScopes],
  );
  // Runs already on the board when the stream (re)connects are placed where
  // they are; only runs that arrive afterwards fly in from their application.
  const seen = useInitialRuns(board);

  const toolLabel: Record<ToolGroup, readonly [string, string]> = {
    sandbox: [m.live_map_sandbox(), m.live_map_sandbox_hint()],
    web: [m.live_map_web(), m.live_map_web_hint()],
    mcp: [m.live_map_mcp(), m.live_map_mcp_hint()],
  };

  const { counts } = view.graph;

  return (
    <div className="overflow-x-auto rounded-xl border bg-card/40">
      <svg
        aria-labelledby="live-flow-map-title"
        viewBox={`0 0 ${String(WIDTH)} ${String(view.height)}`}
        className="mx-auto block w-full max-w-[1120px] min-w-[760px] text-[11px]"
      >
        <title id="live-flow-map-title">{m.live_map_title()}</title>
        <g className="fill-muted-foreground text-[10px] font-medium">
          <text x={COL.app.x} y={20}>
            {m.live_map_apps()}
          </text>
          <text x={COL.queue.x} y={20}>
            {m.live_map_queue()}
          </text>
          <text x={COL.worker.x} y={20}>
            {m.live_map_workers()}
          </text>
          <text x={COL.dest.x} y={20}>
            {m.live_board_providers()}
          </text>
        </g>

        <g fill="none" className="stroke-border" strokeWidth={1.25}>
          {view.apps.map(({ id, box }) => (
            <path key={`a-${id}`} d={curve(box, view.queue)} />
          ))}
          {view.workers.map(({ worker, box }) => (
            <g key={`w-${worker.instanceId}`}>
              <path d={curve(view.queue, box)} />
              {view.providers.map(({ scope, box: target }) => (
                <FlowEdge
                  key={scope.id}
                  d={curve(box, target)}
                  active={
                    view.graph.activeModelEdges
                      .get(worker.instanceId)
                      ?.get(scope.id) ?? 0
                  }
                  cooling={scope.cooldownUntil !== null}
                  animate={!reduceMotion}
                />
              ))}
              {view.tools.map(({ tool, box: target }) => (
                <FlowEdge
                  key={tool}
                  d={curve(box, target)}
                  active={
                    view.graph.activeToolEdges
                      .get(worker.instanceId)
                      ?.get(tool) ?? 0
                  }
                  cooling={false}
                  animate={!reduceMotion}
                />
              ))}
            </g>
          ))}
        </g>

        {view.apps.map(({ id, name, box, count }) => (
          <Node key={id} box={box} title={name}>
            <text
              x={box.x + 12}
              y={box.y + 38}
              className="fill-muted-foreground"
            >
              {m.live_map_active({ count })}
            </text>
          </Node>
        ))}
        {view.moreApps > 0 ? (
          <text
            x={COL.app.x}
            y={view.results.y - 8}
            className="fill-muted-foreground text-[10px]"
          >
            {m.live_map_other_apps({ count: view.moreApps })}
          </text>
        ) : null}

        <Node box={view.results} title={m.live_map_results()}>
          <text
            x={view.results.x + 12}
            y={view.results.y + 36}
            className="fill-muted-foreground"
          >
            <tspan x={view.results.x + 12}>
              {m.live_map_results_counts({
                ok: counts.succeeded,
                failed: counts.failed,
              })}
            </tspan>
            <tspan x={view.results.x + 12} dy={14}>
              {m.live_map_results_cancelled({ count: counts.cancelled })}
            </tspan>
          </text>
        </Node>

        <Node box={view.queue} title={m.live_map_queue()}>
          <text
            x={view.queue.x + 12}
            y={view.queue.y + 36}
            className="fill-muted-foreground"
          >
            {m.live_map_queue_counts({
              waiting: counts.waiting,
              held: counts.held,
            })}
          </text>
        </Node>

        {view.parked === undefined ? null : (
          <Node box={view.parked} title={m.live_map_parked()}>
            <text
              x={view.parked.x + 12}
              y={view.parked.y + 36}
              className="fill-muted-foreground"
            >
              {m.live_map_parked_count({ count: counts.parked })}
            </text>
          </Node>
        )}

        {view.workers.map(({ worker, label, box, slots, used }) => (
          <Node key={worker.instanceId} box={box} title={label}>
            <text
              x={box.x + 12}
              y={box.y + 36}
              className="fill-muted-foreground"
            >
              {m.live_board_slot_usage({
                used,
                total: Math.max(worker.slots, 0),
              })}
            </text>
            {slots.map((slot, index) => (
              <circle
                // A slot is identified by its position in the worker.
                key={index}
                cx={slot.x}
                cy={slot.y}
                r={SLOT_R}
                className="fill-muted/40 stroke-border"
                strokeDasharray="3 3"
              />
            ))}
          </Node>
        ))}

        {view.providers.map(({ scope, box }) => {
          const cooling = formatCooldownOpensIn(scope.cooldownUntil, nowMs);
          return (
            <Node
              key={scope.id}
              box={box}
              title={
                scope.credentials.map(({ name }) => name).join(', ') ||
                scope.id.slice(0, 8)
              }
              tone={cooling === undefined ? undefined : 'warn'}
            >
              <text
                x={box.x + 12}
                y={box.y + 38}
                className={
                  cooling === undefined
                    ? 'fill-muted-foreground'
                    : 'fill-status-warn'
                }
              >
                {cooling === undefined
                  ? scope.maxConcurrent === null
                    ? m.live_board_permits_open({ used: scope.permitsInUse })
                    : m.live_board_permits({
                        used: scope.permitsInUse,
                        total: scope.maxConcurrent,
                      })
                  : m.live_map_cooling({ when: cooling })}
              </text>
            </Node>
          );
        })}

        {view.tools.map(({ tool, box }) => (
          <Node key={tool} box={box} title={toolLabel[tool][0]}>
            <text
              x={box.x + 12}
              y={box.y + 34}
              className="fill-muted-foreground text-[10px]"
            >
              {toolLabel[tool][1]}
            </text>
          </Node>
        ))}

        <AnimatePresence initial={false}>
          {view.drawnRuns.map(({ entry, at }) => {
            const { run, placement, activity } = entry;
            const appBox = view.appBoxes.get(run.applicationId);
            const from =
              appBox === undefined
                ? {
                    x: view.queue.x,
                    y: view.queue.y + Math.min(view.queue.h / 2, 26),
                  }
                : {
                    x: appBox.x + appBox.w,
                    y: appBox.y + Math.min(appBox.h / 2, 26),
                  };
            return (
              <motion.g
                key={run.runId}
                className="cursor-pointer"
                initial={
                  reduceMotion || seen.has(run.runId)
                    ? false
                    : { x: from.x, y: from.y, opacity: 0, scale: 0.4 }
                }
                animate={{ x: at.x, y: at.y, opacity: 1, scale: 1 }}
                exit={{ opacity: 0, scale: 0.4 }}
                transition={
                  reduceMotion
                    ? { duration: 0 }
                    : { type: 'spring', stiffness: 90, damping: 18 }
                }
                onClick={() =>
                  void navigate({
                    to: '/runs/$runId',
                    params: { runId: run.runId },
                  })
                }
              >
                <title>
                  {m.live_map_dot({
                    app: run.applicationName,
                    model: run.model ?? run.profileId ?? '',
                    state: stateWord(run, activity),
                  })}
                </title>
                {placement.kind === 'worker' ? (
                  <SlotActivity
                    run={run}
                    activity={activity}
                    animate={!reduceMotion}
                  />
                ) : (
                  <circle r={DOT} className={dotClass(run, activity)} />
                )}
              </motion.g>
            );
          })}
        </AnimatePresence>
      </svg>
    </div>
  );
}

function Node({
  box,
  title,
  tone,
  children,
}: {
  box: Box;
  title: string;
  tone?: 'warn' | undefined;
  children?: React.ReactNode;
}) {
  return (
    <g>
      <rect
        x={box.x}
        y={box.y}
        width={box.w}
        height={box.h}
        rx={12}
        className={cn(
          'fill-card',
          tone === 'warn' ? 'stroke-status-warn' : 'stroke-border',
        )}
        strokeDasharray={tone === 'warn' ? '4 3' : undefined}
      />
      <text
        x={box.x + 12}
        y={box.y + 20}
        className="fill-foreground text-[12px] font-semibold"
      >
        {truncate(title, 26)}
      </text>
      {children}
    </g>
  );
}

function FlowEdge({
  d,
  active,
  cooling,
  animate,
}: {
  d: string;
  active: number;
  cooling: boolean;
  animate: boolean;
}) {
  if (active === 0) {
    return (
      <path
        d={d}
        className={cooling ? 'stroke-status-warn' : undefined}
        strokeDasharray={cooling ? '4 4' : undefined}
        opacity={cooling ? 0.8 : 0.6}
      />
    );
  }
  return (
    <motion.path
      d={d}
      className="stroke-primary"
      strokeWidth={1.5 + Math.min(active, 4) * 0.5}
      strokeDasharray="6 6"
      initial={{ strokeDashoffset: 0 }}
      animate={animate ? { strokeDashoffset: -24 } : { strokeDashoffset: 0 }}
      transition={
        animate
          ? { duration: 0.8, ease: 'linear', repeat: Infinity }
          : { duration: 0 }
      }
    />
  );
}

function SlotActivity({
  run,
  activity,
  animate,
}: {
  run: LiveBoardRun;
  activity: RunActivity;
  animate: boolean;
}) {
  const thinking = activity.kind === 'model';
  const waitingForPerson =
    run.state === 'waiting_input' || run.state === 'waiting_approval';
  return (
    <g>
      <circle
        r={SLOT_R}
        className={cn(
          'fill-card',
          run.state === 'needs_attention'
            ? 'stroke-destructive'
            : 'stroke-border',
        )}
      />
      {thinking ? (
        <motion.circle
          r={SLOT_R}
          fill="none"
          className="stroke-primary"
          strokeWidth={2.5}
          strokeLinecap="round"
          strokeDasharray={`${String(SLOT_R * 1.6)} ${String(SLOT_R * 5)}`}
          animate={animate ? { rotate: 360 } : { rotate: 0 }}
          transition={{ duration: 1.2, ease: 'linear', repeat: Infinity }}
        />
      ) : null}
      <motion.circle
        r={DOT + 1}
        className={dotClass(run, activity)}
        animate={
          animate && waitingForPerson
            ? { opacity: [1, 0.3, 1] }
            : { opacity: 1 }
        }
        transition={{ duration: 1.6, repeat: Infinity }}
      />
    </g>
  );
}

function dotClass(run: LiveBoardRun, activity: RunActivity): string {
  switch (run.state) {
    case 'finished':
      switch (run.outcome) {
        case 'succeeded':
          return 'fill-status-live';
        case 'failed':
          return 'fill-destructive';
        case 'cancelled':
        case null:
          return 'fill-muted-foreground';
        default: {
          const _exhaustive: never = run.outcome;
          return _exhaustive;
        }
      }
    case 'held':
    case 'preparing_box':
      return 'fill-status-warn';
    case 'queued':
      return 'fill-muted-foreground';
    case 'needs_attention':
      return 'fill-destructive';
    case 'waiting_input':
    case 'waiting_approval':
    case 'waiting':
      return 'fill-status-info';
    case 'running':
      switch (activity.kind) {
        case 'model':
          return 'fill-primary';
        case 'tool':
        case 'subagent':
        case 'workflow':
          return 'fill-status-live';
        case 'none':
          return 'fill-status-info';
        default: {
          const _exhaustive: never = activity;
          return _exhaustive;
        }
      }
    default: {
      const _exhaustive: never = run.state;
      return _exhaustive;
    }
  }
}

function stateWord(run: LiveBoardRun, activity: RunActivity): string {
  switch (run.state) {
    case 'queued':
      return m.live_board_state_queued();
    case 'held':
    case 'preparing_box':
      return run.heldReason === null
        ? m.live_board_state_held()
        : heldReasonTitle(run.heldReason);
    case 'running':
      switch (activity.kind) {
        case 'model':
          return m.live_board_activity_model();
        case 'tool':
          return run.activity?.kind === 'box'
            ? m.live_board_activity_box()
            : m.live_board_activity_tool({ name: run.activity?.name ?? '' });
        case 'subagent':
          return m.live_board_activity_subagent();
        case 'workflow':
          return m.live_board_activity_workflow();
        case 'none':
          return run.activity?.kind === 'input'
            ? m.live_board_state_input()
            : m.live_board_activity_starting();
        default: {
          const _exhaustive: never = activity;
          return _exhaustive;
        }
      }
    case 'waiting_input':
      return m.live_board_state_input();
    case 'waiting_approval':
      return m.live_board_state_approval();
    case 'waiting':
      switch (activity.kind) {
        case 'subagent':
          return m.live_board_activity_subagent();
        case 'workflow':
          return m.live_board_activity_workflow();
        case 'tool':
          return run.activity?.kind === 'tool'
            ? m.live_board_activity_tool({ name: run.activity.name ?? '' })
            : m.live_board_activity_box();
        case 'model':
        case 'none':
          return m.live_board_activity_box();
        default: {
          const _exhaustive: never = activity;
          return _exhaustive;
        }
      }
    case 'needs_attention':
      return m.live_board_state_attention();
    case 'finished':
      switch (run.outcome) {
        case 'succeeded':
          return m.live_board_succeeded();
        case 'failed':
          return m.live_board_failed({ code: run.failureCode ?? '' });
        case 'cancelled':
        case null:
          return m.live_board_cancelled();
        default: {
          const _exhaustive: never = run.outcome;
          return _exhaustive;
        }
      }
    default: {
      const _exhaustive: never = run.state;
      return _exhaustive;
    }
  }
}

function truncate(text: string, max: number): string {
  return text.length > max ? `${text.slice(0, max - 1)}…` : text;
}

function useInitialRuns(board: LiveBoardState): ReadonlySet<string> {
  const [seen, setSeen] = useState<ReadonlySet<string>>(() => new Set());
  const [snapshot, setSnapshot] = useState<string | undefined>(undefined);
  const connected = board.connection === 'live';
  if (connected && snapshot === undefined && board.snapshotAt !== undefined) {
    setSnapshot(board.snapshotAt);
    setSeen(new Set(board.runs.keys()));
  }
  if (!connected && snapshot !== undefined) setSnapshot(undefined);
  return seen;
}
