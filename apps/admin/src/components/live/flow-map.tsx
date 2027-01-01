import { m } from '@/paraglide/messages';
import type {
  LiveBoardRun,
  LiveProviderScope,
  LiveWorker,
} from '@sezzlee/patina-contracts/admin';
import { useNavigate } from '@tanstack/react-router';
import { AnimatePresence, motion, useReducedMotion } from 'motion/react';
import { useMemo, useState } from 'react';
import { formatCooldownOpensIn } from '@/components/live/live-format';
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

const IN_SLOT: ReadonlySet<LiveBoardRun['state']> = new Set([
  'running',
  'waiting_input',
  'waiting_approval',
  'waiting',
  'needs_attention',
]);

type Tool = 'sandbox' | 'web' | 'mcp';

const SANDBOX_TOOLS = new Set([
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

// Application gateway tools and external MCP tools share the `mcp_` prefix in
// the worker, so the map can only tell them apart as "connected tools".
function toolOf(run: LiveBoardRun): Tool | undefined {
  const activity = run.activity;
  if (activity === null) return undefined;
  if (activity.kind === 'box') return 'sandbox';
  if (activity.kind !== 'tool' || activity.name === null) return undefined;
  if (activity.name.startsWith('mcp_')) return 'mcp';
  if (activity.name.startsWith('web_')) return 'web';
  if (SANDBOX_TOOLS.has(activity.name)) return 'sandbox';
  return undefined;
}

type Box = { x: number; y: number; w: number; h: number };
type Point = { x: number; y: number };

type Layout = {
  height: number;
  apps: { name: string; box: Box; count: number }[];
  moreApps: number;
  results: Box;
  queue: Box;
  workers: { worker: LiveWorker; label: string; box: Box; slots: Point[] }[];
  providers: { scope: LiveProviderScope; box: Box }[];
  tools: { tool: Tool; box: Box }[];
  dots: Map<string, Point>;
  activeModel: Map<string, number>;
  activeTool: Map<string, number>;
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

function layout(board: LiveBoardState): Layout {
  const runs = [...board.runs.values()];
  const queued = runs
    .filter((run) => run.state !== 'finished' && !IN_SLOT.has(run.state))
    .sort((a, b) => a.queuedAt.localeCompare(b.queuedAt));
  const finished = runs
    .filter((run) => run.state === 'finished')
    .sort((a, b) => (b.finishedAt ?? '').localeCompare(a.finishedAt ?? ''))
    .slice(0, MAX_FINISHED);
  const workerIds = new Set(board.workers.map(({ instanceId }) => instanceId));
  const slotted = new Map<string, LiveBoardRun[]>();
  for (const run of runs) {
    if (!IN_SLOT.has(run.state)) continue;
    const owner =
      run.workerId !== null && workerIds.has(run.workerId)
        ? run.workerId
        : undefined;
    if (owner === undefined) {
      queued.push(run);
      continue;
    }
    const list = slotted.get(owner) ?? [];
    list.push(run);
    slotted.set(owner, list);
  }

  const appCounts = new Map<string, number>();
  for (const run of runs) {
    if (run.state === 'finished') continue;
    appCounts.set(
      run.applicationName,
      (appCounts.get(run.applicationName) ?? 0) + 1,
    );
  }
  for (const run of finished) {
    if (!appCounts.has(run.applicationName))
      appCounts.set(run.applicationName, 0);
  }
  const appNames = [...appCounts.keys()].sort(
    (a, b) =>
      (appCounts.get(b) ?? 0) - (appCounts.get(a) ?? 0) || a.localeCompare(b),
  );
  const apps = appNames.slice(0, MAX_APPS).map((name, index) => ({
    name,
    count: appCounts.get(name) ?? 0,
    box: {
      x: COL.app.x,
      y: TOP + index * (APP_H + GAP),
      w: COL.app.w,
      h: APP_H,
    },
  }));
  const appsBottom = TOP + Math.max(apps.length, 1) * (APP_H + GAP);

  const queueH = 64 + rows(queued.length, DOTS_PER_ROW) * DOT_STEP;
  const queue: Box = { x: COL.queue.x, y: TOP, w: COL.queue.w, h: queueH };

  let workerY = TOP;
  const workers = board.workers.map((worker, index) => {
    const total = Math.max(
      worker.slots,
      slotted.get(worker.instanceId)?.length ?? 0,
      1,
    );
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
    };
  });

  let destY = TOP;
  const providers = board.providerScopes.map((scope) => {
    const box = { x: COL.dest.x, y: destY, w: COL.dest.w, h: 52 };
    destY += 52 + GAP;
    return { scope, box };
  });
  destY += 10;
  const tools = (['sandbox', 'web', 'mcp'] as const).map((tool) => {
    const box = { x: COL.dest.x, y: destY, w: COL.dest.w, h: 46 };
    destY += 46 + GAP;
    return { tool, box };
  });

  const resultsH = 56 + rows(finished.length, DOTS_PER_ROW) * DOT_STEP;
  const results: Box = {
    x: COL.app.x,
    y: appsBottom + 18,
    w: COL.app.w,
    h: resultsH,
  };

  const dots = new Map<string, Point>();
  queued.forEach((run, index) => {
    dots.set(run.runId, dotGrid(queue, 58, index));
  });
  finished.forEach((run, index) => {
    dots.set(run.runId, dotGrid(results, 50, index));
  });
  const activeModel = new Map<string, number>();
  const activeTool = new Map<string, number>();
  const scopeIds = new Set(board.providerScopes.map(({ id }) => id));
  for (const { worker, slots } of workers) {
    const list = (slotted.get(worker.instanceId) ?? []).sort((a, b) =>
      (a.startedAt ?? a.queuedAt).localeCompare(b.startedAt ?? b.queuedAt),
    );
    list.forEach((run, index) => {
      const slot = slots[index];
      if (slot !== undefined) dots.set(run.runId, slot);
      const tool = toolOf(run);
      if (tool !== undefined) {
        const key = `${worker.instanceId}:${tool}`;
        activeTool.set(key, (activeTool.get(key) ?? 0) + 1);
      } else if (run.state === 'running') {
        const scope = run.providerScopeIds.find((id) => scopeIds.has(id));
        if (scope !== undefined) {
          const key = `${worker.instanceId}:${scope}`;
          activeModel.set(key, (activeModel.get(key) ?? 0) + 1);
        }
      }
    });
  }

  const height =
    Math.max(results.y + results.h, queue.y + queue.h, workerY, destY) + 12;
  return {
    height,
    apps,
    moreApps: Math.max(appNames.length - MAX_APPS, 0),
    results,
    queue,
    workers,
    providers,
    tools,
    dots,
    activeModel,
    activeTool,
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
  const view = useMemo(() => layout(board), [board]);
  // Runs already on the board when the stream (re)connects are placed where
  // they are; only runs that arrive afterwards fly in from their application.
  const seen = useInitialRuns(board);
  const runs = useMemo(
    () => [...board.runs.values()].filter((run) => view.dots.has(run.runId)),
    [board.runs, view],
  );
  const entry = view.apps[0]?.box ?? view.queue;

  const toolLabel = {
    sandbox: [m.live_map_sandbox(), m.live_map_sandbox_hint()],
    web: [m.live_map_web(), m.live_map_web_hint()],
    mcp: [m.live_map_mcp(), m.live_map_mcp_hint()],
  } as const;

  const waiting = runs.filter((run) => run.state === 'queued').length;
  const held = runs.filter(
    (run) => run.state === 'held' || run.state === 'preparing_box',
  ).length;
  const succeeded = runs.filter(
    (run) => run.state === 'finished' && run.outcome === 'succeeded',
  ).length;
  const failed = runs.filter(
    (run) => run.state === 'finished' && run.outcome !== 'succeeded',
  ).length;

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
            {m.live_map_providers()}
          </text>
        </g>

        <g fill="none" className="stroke-border" strokeWidth={1.25}>
          {view.apps.map(({ name, box }) => (
            <path key={`a-${name}`} d={curve(box, view.queue)} />
          ))}
          {view.workers.map(({ worker, box }) => (
            <g key={`w-${worker.instanceId}`}>
              <path d={curve(view.queue, box)} />
              {view.providers.map(({ scope, box: target }) => (
                <FlowEdge
                  key={scope.id}
                  d={curve(box, target)}
                  active={
                    view.activeModel.get(`${worker.instanceId}:${scope.id}`) ??
                    0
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
                    view.activeTool.get(`${worker.instanceId}:${tool}`) ?? 0
                  }
                  cooling={false}
                  animate={!reduceMotion}
                />
              ))}
            </g>
          ))}
        </g>

        {view.apps.map(({ name, box, count }) => (
          <Node key={name} box={box} title={name}>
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
            {m.live_map_results_counts({ ok: succeeded, failed })}
          </text>
        </Node>

        <Node box={view.queue} title={m.live_map_queue()}>
          <text
            x={view.queue.x + 12}
            y={view.queue.y + 36}
            className="fill-muted-foreground"
          >
            {m.live_map_queue_counts({ waiting, held })}
          </text>
        </Node>

        {view.workers.map(({ worker, label, box, slots }) => {
          const used = runs.filter(
            (run) =>
              run.workerId === worker.instanceId && IN_SLOT.has(run.state),
          ).length;
          return (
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
          );
        })}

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
          {runs.map((run) => {
            const at = view.dots.get(run.runId);
            if (at === undefined) return null;
            const slotted = IN_SLOT.has(run.state);
            const from = {
              x: entry.x + entry.w,
              y: entry.y + Math.min(entry.h / 2, 26),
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
                    state: stateWord(run),
                  })}
                </title>
                {slotted ? (
                  <SlotActivity run={run} animate={!reduceMotion} />
                ) : (
                  <circle r={DOT} className={dotClass(run)} />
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
  animate,
}: {
  run: LiveBoardRun;
  animate: boolean;
}) {
  const thinking = run.state === 'running' && toolOf(run) === undefined;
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
        className={dotClass(run)}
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

function dotClass(run: LiveBoardRun): string {
  switch (run.state) {
    case 'finished':
      return run.outcome === 'succeeded'
        ? 'fill-status-live'
        : run.outcome === 'failed'
          ? 'fill-destructive'
          : 'fill-muted-foreground';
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
      return toolOf(run) === undefined ? 'fill-primary' : 'fill-status-live';
  }
}

function stateWord(run: LiveBoardRun): string {
  switch (run.state) {
    case 'queued':
      return m.live_board_state_queued();
    case 'held':
    case 'preparing_box':
      return m.live_board_state_held();
    case 'running': {
      const activity = run.activity;
      if (activity?.kind === 'tool')
        return m.live_board_activity_tool({ name: activity.name ?? '' });
      return m.live_board_activity_model();
    }
    case 'waiting_input':
      return m.live_board_state_input();
    case 'waiting_approval':
      return m.live_board_state_approval();
    case 'waiting':
      return m.live_board_activity_box();
    case 'needs_attention':
      return m.live_board_state_attention();
    case 'finished':
      return run.outcome === 'succeeded'
        ? m.live_board_succeeded()
        : run.outcome === 'failed'
          ? m.live_board_failed({ code: run.failureCode ?? '' })
          : m.live_board_cancelled();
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
