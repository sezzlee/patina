import { m } from '@/paraglide/messages';
import type { LiveBoardRun } from '@sezzlee/patina-contracts/admin';
import { useNavigate } from '@tanstack/react-router';
import { AnimatePresence, motion, useReducedMotion } from 'motion/react';
import { memo, useCallback, useMemo, useState } from 'react';
import {
  buildFlowGraph,
  type RunActivity,
  type ToolGroup,
} from '@/components/live/flow-graph';
import {
  DOT_RADIUS,
  FLOW_COLUMNS,
  layoutFlow,
  RUN_RING_RADIUS,
  type AccountBox,
  type ActiveEdge,
  type AppBox,
  type Box,
  type DrawnRun,
  type FlowLayout,
  type HeldBox,
  type RunRowBox,
  type StructuralEdge,
  type TargetBox,
  type WorkerBox,
} from '@/components/live/flow-layout';
import {
  formatCooldownOpensIn,
  heldReasonTitle,
} from '@/components/live/live-format';
import type { LiveBoardState } from '@/hooks/use-live-board';
import { useLiveNow } from '@/hooks/use-live-clock';
import { cn } from '@/lib/utils';

export function FlowMap({ board }: { board: LiveBoardState }) {
  const reduceMotion = useReducedMotion() ?? false;
  const navigate = useNavigate();
  const nowMs = useLiveNow(board.connection === 'live');
  const view = useMemo(
    () =>
      layoutFlow(
        buildFlowGraph({
          runs: board.runs.values(),
          workers: board.workers,
          providerScopes: board.providerScopes,
        }),
      ),
    [board.runs, board.workers, board.providerScopes],
  );
  // Runs already on the board when the stream (re)connects are placed where
  // they are; only runs that arrive afterwards fly in from their application.
  const seen = useInitialRuns(board);

  const openRun = useCallback(
    (runId: string) => {
      void navigate({
        to: '/runs/$runId',
        params: { runId },
      });
    },
    [navigate],
  );

  return (
    <div className="overflow-x-auto rounded-xl border bg-card/40">
      <svg
        aria-labelledby="live-flow-map-title"
        viewBox={`0 0 ${String(view.width)} ${String(view.height)}`}
        className="mx-auto block w-full max-w-[1400px] min-w-[1150px] text-[11px]"
      >
        <title id="live-flow-map-title">{m.live_map_title()}</title>
        <ColumnHeadings />
        <FlowEdges
          structuralEdges={view.structuralEdges}
          activeEdges={view.activeEdges}
          workersToResultsPath={view.workersToResultsPath}
          animate={!reduceMotion}
        />
        <AppColumn
          apps={view.apps}
          moreApps={view.moreApps}
          moreAppsY={view.moreAppsY}
        />
        <QueueColumn
          queue={view.queue}
          waiting={view.graph.counts.waiting}
          held={view.held}
          parked={view.parked}
          parkedCount={view.graph.counts.parked}
        />
        <WorkerAndRunColumns
          workers={view.workers}
          runRows={view.runRows}
          onOpenRun={openRun}
        />
        <TargetColumn targets={view.targets} />
        <AccountAndResultsColumn
          accounts={view.accounts}
          idleAccountCount={view.graph.idleAccountCount}
          idleAccountsY={view.idleAccountsY}
          results={view.results}
          counts={view.graph.counts}
          nowMs={nowMs}
        />
        <RunDots
          drawnRuns={view.drawnRuns}
          appBoxes={view.appBoxes}
          queue={view.queue}
          seen={seen}
          reduceMotion={reduceMotion}
          onOpenRun={openRun}
        />
      </svg>
    </div>
  );
}

const ColumnHeadings = memo(function ColumnHeadings() {
  return (
    <g className="fill-muted-foreground text-[11px] font-medium">
      <text x={FLOW_COLUMNS.app.x} y={20}>
        {m.live_map_apps()}
      </text>
      <text x={FLOW_COLUMNS.queue.x} y={20}>
        {m.live_map_queue()}
      </text>
      <text x={FLOW_COLUMNS.worker.x} y={20}>
        {m.live_map_workers()}
      </text>
      <text x={FLOW_COLUMNS.run.x} y={20}>
        {m.live_map_runs()}
      </text>
      <text x={FLOW_COLUMNS.target.x} y={20}>
        {m.live_map_models_and_tools()}
      </text>
      <text x={FLOW_COLUMNS.account.x} y={20}>
        {m.live_board_providers()}
      </text>
    </g>
  );
});

const FlowEdges = memo(function FlowEdges({
  structuralEdges,
  activeEdges,
  workersToResultsPath,
  animate,
}: {
  structuralEdges: readonly StructuralEdge[];
  activeEdges: readonly ActiveEdge[];
  workersToResultsPath: string | undefined;
  animate: boolean;
}) {
  return (
    <g fill="none" className="stroke-border" strokeWidth={1.25}>
      {workersToResultsPath === undefined ? null : (
        <path d={workersToResultsPath} opacity={0.6} />
      )}
      {structuralEdges.map(({ key, d }) => (
        <path key={key} d={d} />
      ))}
      {activeEdges.map(({ key, d, active }) => (
        <FlowEdge key={key} d={d} active={active} animate={animate} />
      ))}
    </g>
  );
});

const AppColumn = memo(function AppColumn({
  apps,
  moreApps,
  moreAppsY,
}: {
  apps: readonly AppBox[];
  moreApps: number;
  moreAppsY: number | undefined;
}) {
  return (
    <g>
      {apps.map(({ app, box }) => (
        <Node key={app.id} box={box} title={app.name}>
          <TruncatedText
            x={box.x + 12}
            y={box.y + 38}
            width={box.w - 24}
            text={m.live_map_active({ count: app.activeCount })}
            className="fill-muted-foreground"
          />
        </Node>
      ))}
      {moreApps > 0 && moreAppsY !== undefined ? (
        <TruncatedText
          x={FLOW_COLUMNS.app.x}
          y={moreAppsY}
          width={FLOW_COLUMNS.app.w}
          text={m.live_map_other_apps({ count: moreApps })}
          className="fill-muted-foreground"
        />
      ) : null}
    </g>
  );
});

const QueueColumn = memo(function QueueColumn({
  queue,
  waiting,
  held,
  parked,
  parkedCount,
}: {
  queue: Box;
  waiting: number;
  held: readonly HeldBox[];
  parked: Box | undefined;
  parkedCount: number;
}) {
  return (
    <g>
      <Node box={queue} title={m.live_map_queue()}>
        <TruncatedText
          x={queue.x + 12}
          y={queue.y + 36}
          width={queue.w - 24}
          text={m.live_map_run_count({ count: waiting })}
          className="fill-muted-foreground"
        />
      </Node>

      {held.map(({ group, box }) => {
        const title =
          group.reason === null
            ? m.live_board_state_held()
            : heldReasonTitle(group.reason);
        return (
          <Node
            key={group.reason ?? 'held-null'}
            box={box}
            title={title}
            tone="warn"
          >
            <TruncatedText
              x={box.x + 12}
              y={box.y + 36}
              width={box.w - 24}
              text={m.live_map_run_count({ count: group.runs.length })}
              className="fill-muted-foreground"
            />
          </Node>
        );
      })}

      {parked === undefined ? null : (
        <Node box={parked} title={m.live_map_parked()}>
          <TruncatedText
            x={parked.x + 12}
            y={parked.y + 36}
            width={parked.w - 24}
            text={m.live_map_run_count({ count: parkedCount })}
            className="fill-muted-foreground"
          />
        </Node>
      )}
    </g>
  );
});

const WorkerAndRunColumns = memo(function WorkerAndRunColumns({
  workers,
  runRows,
  onOpenRun,
}: {
  workers: readonly WorkerBox[];
  runRows: readonly RunRowBox[];
  onOpenRun: (runId: string) => void;
}) {
  return (
    <g>
      {workers.map(({ worker, index, displayName, used, box }) => {
        const label = displayName ?? m.live_board_worker({ number: index + 1 });
        return (
          <Node
            key={worker.instanceId}
            box={box}
            title={label}
            tone={worker.draining ? 'warn' : undefined}
          >
            <TruncatedText
              x={box.x + 12}
              y={box.y + 36}
              width={box.w - 24}
              text={m.live_board_slot_usage({
                used,
                total: Math.max(worker.slots, 0),
              })}
              className="fill-muted-foreground"
            />
            {worker.draining ? (
              <TruncatedText
                x={box.x + 12}
                y={box.y + 52}
                width={box.w - 24}
                text={m.live_board_draining()}
                className="fill-status-warn"
              />
            ) : null}
          </Node>
        );
      })}

      {runRows.map(({ entry, box }) => {
        const { run, activity } = entry;
        const statusText = stateWord(run, activity);
        const textWidth = box.w - 52;
        return (
          <g
            key={run.runId}
            className="cursor-pointer"
            onClick={() => onOpenRun(run.runId)}
          >
            <title>
              {m.live_map_dot({
                app: run.applicationName,
                model: run.model ?? run.profileId ?? '',
                state: statusText,
              })}
            </title>
            <rect
              x={box.x}
              y={box.y}
              width={box.w}
              height={box.h}
              rx={12}
              className={cn(
                'fill-card',
                run.state === 'needs_attention'
                  ? 'stroke-destructive'
                  : 'stroke-border',
              )}
            />
            <TruncatedText
              x={box.x + 42}
              y={box.y + 19}
              width={textWidth}
              charWidth={7.2}
              text={run.applicationName}
              className="fill-foreground text-[12px] font-semibold"
            />
            <TruncatedText
              x={box.x + 42}
              y={box.y + 35}
              width={textWidth}
              text={statusText}
              className="fill-muted-foreground"
            />
          </g>
        );
      })}
    </g>
  );
});

const TargetColumn = memo(function TargetColumn({
  targets,
}: {
  targets: readonly TargetBox[];
}) {
  return (
    <g>
      {targets.map(({ target, box }) => {
        switch (target.kind) {
          case 'model':
            return (
              <Node
                key={target.id}
                box={box}
                title={target.model ?? m.live_map_unknown_model()}
              >
                <TruncatedText
                  x={box.x + 12}
                  y={box.y + 37}
                  width={box.w - 24}
                  text={m.live_map_run_count({ count: target.count })}
                  className="fill-muted-foreground"
                />
              </Node>
            );
          case 'tool': {
            switch (target.tool.kind) {
              case 'box':
                return (
                  <Node
                    key={target.id}
                    box={box}
                    title={toolGroupLabel(target.tool.group)}
                    compact
                  />
                );
              case 'named': {
                const groupLabel =
                  target.tool.group === null
                    ? undefined
                    : toolGroupLabel(target.tool.group);
                return (
                  <Node
                    key={target.id}
                    box={box}
                    title={target.tool.name}
                    compact={groupLabel === undefined}
                  >
                    {groupLabel === undefined ? null : (
                      <TruncatedText
                        x={box.x + 12}
                        y={box.y + 37}
                        width={box.w - 24}
                        text={groupLabel}
                        className="fill-muted-foreground"
                      />
                    )}
                  </Node>
                );
              }
              default: {
                const _exhaustive: never = target.tool;
                return _exhaustive;
              }
            }
          }
          default: {
            const _exhaustive: never = target;
            return _exhaustive;
          }
        }
      })}
    </g>
  );
});

function AccountAndResultsColumn({
  accounts,
  idleAccountCount,
  idleAccountsY,
  results,
  counts,
  nowMs,
}: {
  accounts: readonly AccountBox[];
  idleAccountCount: number;
  idleAccountsY: number | undefined;
  results: Box;
  counts: FlowLayout['graph']['counts'];
  nowMs: number;
}) {
  return (
    <g>
      {accounts.map(({ scope, box }) => {
        const cooling = formatCooldownOpensIn(scope.cooldownUntil, nowMs);
        const title =
          scope.credentials.map(({ name }) => name).join(', ') ||
          scope.id.slice(0, 8);
        const detail =
          cooling === undefined
            ? scope.maxConcurrent === null
              ? m.live_board_permits_open({ used: scope.permitsInUse })
              : m.live_board_permits({
                  used: scope.permitsInUse,
                  total: scope.maxConcurrent,
                })
            : m.live_map_cooling({ when: cooling });
        return (
          <Node
            key={scope.id}
            box={box}
            title={title}
            tone={cooling === undefined ? undefined : 'warn'}
          >
            <TruncatedText
              x={box.x + 12}
              y={box.y + 38}
              width={box.w - 24}
              text={detail}
              className={
                cooling === undefined
                  ? 'fill-muted-foreground'
                  : 'fill-status-warn'
              }
            />
          </Node>
        );
      })}

      {idleAccountCount > 0 && idleAccountsY !== undefined ? (
        <TruncatedText
          x={FLOW_COLUMNS.account.x}
          y={idleAccountsY}
          width={FLOW_COLUMNS.account.w}
          text={m.live_map_accounts_idle({ count: idleAccountCount })}
          className="fill-muted-foreground"
        />
      ) : null}

      <Node box={results} title={m.live_map_results()}>
        <TruncatedText
          x={results.x + 12}
          y={results.y + 36}
          width={results.w - 24}
          text={m.live_map_results_counts({
            ok: counts.succeeded,
            failed: counts.failed,
          })}
          className="fill-muted-foreground"
        />
        <TruncatedText
          x={results.x + 12}
          y={results.y + 50}
          width={results.w - 24}
          text={m.live_map_results_cancelled({ count: counts.cancelled })}
          className="fill-muted-foreground"
        />
      </Node>
    </g>
  );
}

const RunDots = memo(function RunDots({
  drawnRuns,
  appBoxes,
  queue,
  seen,
  reduceMotion,
  onOpenRun,
}: {
  drawnRuns: readonly DrawnRun[];
  appBoxes: ReadonlyMap<string, Box>;
  queue: Box;
  seen: ReadonlySet<string>;
  reduceMotion: boolean;
  onOpenRun: (runId: string) => void;
}) {
  return (
    <AnimatePresence initial={false}>
      {drawnRuns.map(({ entry, at }) => {
        const { run, placement, activity } = entry;
        const appBox = appBoxes.get(run.applicationId);
        const from =
          appBox === undefined
            ? {
                x: queue.x,
                y: queue.y + Math.min(queue.h / 2, 26),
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
            onClick={() => onOpenRun(run.runId)}
          >
            <title>
              {m.live_map_dot({
                app: run.applicationName,
                model: run.model ?? run.profileId ?? '',
                state: stateWord(run, activity),
              })}
            </title>
            {placement.kind === 'worker' ? (
              <RunDotActivity
                run={run}
                activity={activity}
                animate={!reduceMotion}
              />
            ) : (
              <circle r={DOT_RADIUS} className={dotClass(run, activity)} />
            )}
          </motion.g>
        );
      })}
    </AnimatePresence>
  );
});

function Node({
  box,
  title,
  tone,
  compact = false,
  children,
}: {
  box: Box;
  title: string;
  tone?: 'warn' | undefined;
  compact?: boolean;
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
      <TruncatedText
        x={box.x + 12}
        y={box.y + (compact ? 23 : 20)}
        width={box.w - 24}
        charWidth={7.2}
        text={title}
        className="fill-foreground text-[12px] font-semibold"
      />
      {children}
    </g>
  );
}

function TruncatedText({
  x,
  y,
  width,
  charWidth = 6.2,
  text,
  className,
}: {
  x: number;
  y: number;
  width: number;
  charWidth?: number;
  text: string;
  className?: string;
}) {
  const max = Math.max(6, Math.floor(width / charWidth));
  const shown = truncate(text, max);
  return (
    <text x={x} y={y} className={className}>
      {shown === text ? null : <title>{text}</title>}
      {shown}
    </text>
  );
}

function FlowEdge({
  d,
  active,
  animate,
}: {
  d: string;
  active: number;
  animate: boolean;
}) {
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

function RunDotActivity({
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
        r={RUN_RING_RADIUS}
        className={cn(
          'fill-card',
          run.state === 'needs_attention'
            ? 'stroke-destructive'
            : 'stroke-border',
        )}
      />
      {thinking ? (
        <motion.circle
          r={RUN_RING_RADIUS}
          fill="none"
          className="stroke-primary"
          strokeWidth={2.5}
          strokeLinecap="round"
          strokeDasharray={`${String(RUN_RING_RADIUS * 1.6)} ${String(RUN_RING_RADIUS * 5)}`}
          animate={animate ? { rotate: 360 } : { rotate: 0 }}
          transition={{ duration: 1.2, ease: 'linear', repeat: Infinity }}
        />
      ) : null}
      <motion.circle
        r={DOT_RADIUS + 0.5}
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

function toolGroupLabel(group: ToolGroup): string {
  switch (group) {
    case 'sandbox':
      return m.live_map_sandbox();
    case 'web':
      return m.live_map_web();
    case 'mcp':
      return m.live_map_mcp();
    default: {
      const _exhaustive: never = group;
      return _exhaustive;
    }
  }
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
