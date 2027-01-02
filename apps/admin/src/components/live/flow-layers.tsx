import { m } from '@/paraglide/messages';
import { AnimatePresence, motion } from 'motion/react';
import { memo } from 'react';
import type { ModelTargetNode } from '@/components/live/flow-graph';
import {
  isActiveEdgeLit,
  isStructuralEdgeLit,
  type FlowHighlight,
  type FlowHoverTarget,
} from '@/components/live/flow-highlight';
import {
  DOT_RADIUS,
  FLOW_COLUMNS,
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
  type WorkersToResultsRoute,
} from '@/components/live/flow-layout';
import {
  ACTIVE_EDGE_OPACITY,
  AnimatedNode,
  DIM_EDGE_OPACITY,
  DIM_NODE_OPACITY,
  dotClass,
  IDLE_MODEL_OPACITY,
  INSTANT_TRANSITION,
  LINE_FADE_TRANSITION,
  LIT_EDGE_OPACITY,
  MOVE_TRANSITION,
  NODE_FADE_TRANSITION,
  RESULTS_ROUTE_OPACITY,
  RunDotActivity,
  scopeName,
  stateWord,
  STRUCTURAL_EDGE_OPACITY,
  toolGroupLabel,
  TruncatedText,
} from '@/components/live/flow-primitives';
import {
  formatCooldownOpensIn,
  heldReasonTitle,
} from '@/components/live/live-format';
import { formatCooldownRemaining } from '@/lib/format';
import { cn } from '@/lib/utils';

export const ColumnHeadings = memo(function ColumnHeadings() {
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
      <text x={FLOW_COLUMNS.results.x} y={20}>
        {m.live_map_results_heading()}
      </text>
    </g>
  );
});

export const FlowEdges = memo(function FlowEdges({
  structuralEdges,
  activeEdges,
  workersToResults,
  highlight,
  reduceMotion,
}: {
  structuralEdges: readonly StructuralEdge[];
  activeEdges: readonly ActiveEdge[];
  workersToResults: WorkersToResultsRoute | undefined;
  highlight: FlowHighlight | null;
  reduceMotion: boolean;
}) {
  const move = reduceMotion ? INSTANT_TRANSITION : MOVE_TRANSITION;
  const fade = reduceMotion ? INSTANT_TRANSITION : LINE_FADE_TRANSITION;
  const routeLit = highlight?.workersToResults ?? false;
  const routeOpacity =
    highlight === null
      ? RESULTS_ROUTE_OPACITY
      : routeLit
        ? LIT_EDGE_OPACITY
        : DIM_EDGE_OPACITY;

  return (
    <g fill="none">
      <AnimatePresence initial={false}>
        {workersToResults === undefined ? null : (
          <motion.g
            key="workers-to-results"
            initial={reduceMotion ? false : { opacity: 0 }}
            animate={{ opacity: routeOpacity }}
            exit={{ opacity: 0, transition: fade }}
            transition={{ opacity: fade }}
            className={routeLit ? 'stroke-primary' : 'stroke-border'}
            strokeWidth={routeLit ? 1.5 : 1.1}
          >
            <motion.path
              initial={false}
              animate={{ d: workersToResults.bracketPath }}
              transition={move}
            />
            <motion.path
              initial={false}
              animate={{ d: workersToResults.linePath }}
              transition={move}
            />
          </motion.g>
        )}

        {structuralEdges.map((edge) => {
          const lit =
            highlight !== null && isStructuralEdgeLit(edge, highlight);
          const opacity =
            highlight === null
              ? STRUCTURAL_EDGE_OPACITY
              : lit
                ? LIT_EDGE_OPACITY
                : DIM_EDGE_OPACITY;
          return (
            <motion.path
              key={edge.key}
              className={lit ? 'stroke-primary' : 'stroke-border'}
              strokeWidth={lit ? 1.6 : 1.2}
              initial={reduceMotion ? false : { d: edge.d, opacity: 0 }}
              animate={{ d: edge.d, opacity }}
              exit={{ opacity: 0, transition: fade }}
              transition={{ d: move, opacity: fade }}
            />
          );
        })}

        {activeEdges.map((edge) => {
          const lit = highlight !== null && isActiveEdgeLit(edge, highlight);
          const opacity =
            highlight === null
              ? ACTIVE_EDGE_OPACITY
              : lit
                ? LIT_EDGE_OPACITY
                : DIM_EDGE_OPACITY;
          return (
            <motion.path
              key={edge.key}
              className="stroke-primary"
              strokeWidth={lit ? 1.6 : 1.25}
              initial={reduceMotion ? false : { d: edge.d, opacity: 0 }}
              animate={{ d: edge.d, opacity }}
              exit={{ opacity: 0, transition: fade }}
              transition={{ d: move, opacity: fade }}
            />
          );
        })}
      </AnimatePresence>
    </g>
  );
});

export const AppColumn = memo(function AppColumn({
  apps,
  moreApps,
  moreAppsY,
  highlight,
  reduceMotion,
  onHoverEnter,
  onHoverLeave,
}: {
  apps: readonly AppBox[];
  moreApps: number;
  moreAppsY: number | undefined;
  highlight: FlowHighlight | null;
  reduceMotion: boolean;
  onHoverEnter: (target: FlowHoverTarget) => void;
  onHoverLeave: (target: FlowHoverTarget) => void;
}) {
  const move = reduceMotion ? INSTANT_TRANSITION : MOVE_TRANSITION;
  const fade = reduceMotion ? INSTANT_TRANSITION : NODE_FADE_TRANSITION;

  return (
    <g>
      <AnimatePresence initial={false}>
        {apps.map(({ app, box }) => {
          const target: FlowHoverTarget = { kind: 'app', appId: app.id };
          const opacity =
            highlight === null || highlight.appIds.has(app.id)
              ? 1
              : DIM_NODE_OPACITY;
          return (
            <AnimatedNode
              key={app.id}
              box={box}
              title={app.name}
              opacity={opacity}
              reduceMotion={reduceMotion}
              className="cursor-pointer"
              onMouseEnter={() => onHoverEnter(target)}
              onMouseLeave={() => onHoverLeave(target)}
            >
              <TruncatedText
                x={12}
                y={37}
                width={box.w - 24}
                text={m.live_map_active({ count: app.activeCount })}
                className="fill-muted-foreground"
              />
            </AnimatedNode>
          );
        })}
      </AnimatePresence>
      {moreApps > 0 && moreAppsY !== undefined ? (
        <motion.g
          initial={false}
          animate={{
            x: FLOW_COLUMNS.app.x,
            y: moreAppsY,
            opacity: highlight === null ? 1 : DIM_NODE_OPACITY,
          }}
          transition={{ x: move, y: move, opacity: fade }}
        >
          <TruncatedText
            x={0}
            y={0}
            width={FLOW_COLUMNS.app.w}
            text={m.live_map_other_apps({ count: moreApps })}
            className="fill-muted-foreground"
          />
        </motion.g>
      ) : null}
    </g>
  );
});

export const QueueColumn = memo(function QueueColumn({
  queue,
  waiting,
  held,
  parked,
  parkedCount,
  highlight,
  reduceMotion,
}: {
  queue: Box;
  waiting: number;
  held: readonly HeldBox[];
  parked: Box | undefined;
  parkedCount: number;
  highlight: FlowHighlight | null;
  reduceMotion: boolean;
}) {
  const queueOpacity =
    highlight === null || highlight.queue ? 1 : DIM_NODE_OPACITY;

  return (
    <g>
      <AnimatedNode
        box={queue}
        title={m.live_map_queue()}
        opacity={queueOpacity}
        reduceMotion={reduceMotion}
      >
        <TruncatedText
          x={12}
          y={36}
          width={queue.w - 24}
          text={m.live_map_run_count({ count: waiting })}
          className="fill-muted-foreground"
        />
      </AnimatedNode>

      <AnimatePresence initial={false}>
        {held.map(({ group, index, box }) => {
          const title =
            group.reason === null
              ? m.live_board_state_held()
              : heldReasonTitle(group.reason);
          const countLabel = m.live_map_run_count({ count: group.runs.length });
          const scopeNames = group.scopes.map(scopeName).join(', ');
          const subtitle =
            scopeNames.length > 0
              ? `${countLabel} · ${scopeNames}`
              : countLabel;
          const opacity =
            highlight === null || highlight.heldIndices.has(index)
              ? 1
              : DIM_NODE_OPACITY;
          return (
            <AnimatedNode
              key={group.reason ?? 'held-null'}
              box={box}
              title={title}
              tone="warn"
              opacity={opacity}
              reduceMotion={reduceMotion}
            >
              <TruncatedText
                x={12}
                y={36}
                width={box.w - 24}
                text={subtitle}
                className="fill-muted-foreground"
              />
            </AnimatedNode>
          );
        })}

        {parked === undefined ? null : (
          <AnimatedNode
            key="parked"
            box={parked}
            title={m.live_map_parked()}
            opacity={
              highlight === null || highlight.parked ? 1 : DIM_NODE_OPACITY
            }
            reduceMotion={reduceMotion}
          >
            <TruncatedText
              x={12}
              y={36}
              width={parked.w - 24}
              text={m.live_map_run_count({ count: parkedCount })}
              className="fill-muted-foreground"
            />
          </AnimatedNode>
        )}
      </AnimatePresence>
    </g>
  );
});

export const WorkerAndRunColumns = memo(function WorkerAndRunColumns({
  workers,
  runRows,
  highlight,
  reduceMotion,
  onOpenRun,
  onHoverEnter,
  onHoverLeave,
}: {
  workers: readonly WorkerBox[];
  runRows: readonly RunRowBox[];
  highlight: FlowHighlight | null;
  reduceMotion: boolean;
  onOpenRun: (runId: string) => void;
  onHoverEnter: (target: FlowHoverTarget) => void;
  onHoverLeave: (target: FlowHoverTarget) => void;
}) {
  const move = reduceMotion ? INSTANT_TRANSITION : MOVE_TRANSITION;
  const fade = reduceMotion ? INSTANT_TRANSITION : NODE_FADE_TRANSITION;

  return (
    <g>
      <AnimatePresence initial={false}>
        {workers.map(({ worker, index, displayName, used, box }) => {
          const label =
            displayName ?? m.live_board_worker({ number: index + 1 });
          const opacity =
            highlight === null || highlight.workerIds.has(worker.instanceId)
              ? 1
              : DIM_NODE_OPACITY;
          return (
            <AnimatedNode
              key={worker.instanceId}
              box={box}
              title={label}
              tone={worker.draining ? 'warn' : undefined}
              opacity={opacity}
              reduceMotion={reduceMotion}
            >
              <TruncatedText
                x={12}
                y={36}
                width={box.w - 24}
                text={m.live_board_slot_usage({
                  used,
                  total: Math.max(worker.slots, 0),
                })}
                className="fill-muted-foreground"
              />
              {worker.draining ? (
                <TruncatedText
                  x={12}
                  y={52}
                  width={box.w - 24}
                  text={m.live_board_draining()}
                  className="fill-status-warn"
                />
              ) : null}
            </AnimatedNode>
          );
        })}

        {runRows.map(({ entry, box }) => {
          const { run, activity } = entry;
          const statusText = stateWord(run, activity);
          const textWidth = box.w - 52;
          const hoverTarget: FlowHoverTarget = {
            kind: 'run',
            runId: run.runId,
          };
          const opacity =
            highlight === null || highlight.runIds.has(run.runId)
              ? 1
              : DIM_NODE_OPACITY;
          return (
            <motion.g
              key={run.runId}
              className="cursor-pointer"
              initial={
                reduceMotion ? false : { x: box.x, y: box.y, opacity: 0 }
              }
              animate={{ x: box.x, y: box.y, opacity }}
              exit={{ opacity: 0, transition: fade }}
              transition={{ x: move, y: move, opacity: fade }}
              onClick={() => onOpenRun(run.runId)}
              onMouseEnter={() => onHoverEnter(hoverTarget)}
              onMouseLeave={() => onHoverLeave(hoverTarget)}
            >
              <title>
                {m.live_map_dot({
                  app: run.applicationName,
                  model: run.model ?? run.profileId ?? '',
                  state: statusText,
                })}
              </title>
              <rect
                x={0}
                y={0}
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
                x={42}
                y={19}
                width={textWidth}
                charWidth={7.2}
                text={run.applicationName}
                className="fill-foreground text-[12px] font-semibold"
              />
              <TruncatedText
                x={42}
                y={35}
                width={textWidth}
                text={statusText}
                className="fill-muted-foreground"
              />
            </motion.g>
          );
        })}
      </AnimatePresence>
    </g>
  );
});

export const TargetColumn = memo(function TargetColumn({
  targets,
  highlight,
  nowMs,
  reduceMotion,
  onHoverEnter,
  onHoverLeave,
}: {
  targets: readonly TargetBox[];
  highlight: FlowHighlight | null;
  nowMs: number;
  reduceMotion: boolean;
  onHoverEnter: (target: FlowHoverTarget) => void;
  onHoverLeave: (target: FlowHoverTarget) => void;
}) {
  return (
    <g>
      <AnimatePresence initial={false}>
        {targets.map(({ target, box }) => {
          const hoverTarget: FlowHoverTarget = {
            kind: 'target',
            targetId: target.id,
          };
          const lit = highlight !== null && highlight.targetIds.has(target.id);
          switch (target.kind) {
            case 'tool': {
              const opacity = highlight === null || lit ? 1 : DIM_NODE_OPACITY;
              return (
                <AnimatedNode
                  key={target.id}
                  box={box}
                  title={toolGroupLabel(target.group)}
                  opacity={opacity}
                  reduceMotion={reduceMotion}
                  className="cursor-pointer"
                  onMouseEnter={() => onHoverEnter(hoverTarget)}
                  onMouseLeave={() => onHoverLeave(hoverTarget)}
                >
                  <TruncatedText
                    x={12}
                    y={35}
                    width={box.w - 24}
                    text={m.live_map_run_count({ count: target.count })}
                    className="fill-muted-foreground"
                  />
                </AnimatedNode>
              );
            }
            case 'model': {
              const opacity =
                highlight === null
                  ? target.idle
                    ? IDLE_MODEL_OPACITY
                    : 1
                  : lit
                    ? 1
                    : DIM_NODE_OPACITY;
              return (
                <ModelNode
                  key={target.id}
                  target={target}
                  box={box}
                  nowMs={nowMs}
                  opacity={opacity}
                  reduceMotion={reduceMotion}
                  onMouseEnter={() => onHoverEnter(hoverTarget)}
                  onMouseLeave={() => onHoverLeave(hoverTarget)}
                />
              );
            }
            default: {
              const _exhaustive: never = target;
              return _exhaustive;
            }
          }
        })}
      </AnimatePresence>
    </g>
  );
});

function ModelNode({
  target,
  box,
  nowMs,
  opacity,
  reduceMotion,
  onMouseEnter,
  onMouseLeave,
}: {
  target: ModelTargetNode;
  box: Box;
  nowMs: number;
  opacity: number;
  reduceMotion: boolean;
  onMouseEnter: () => void;
  onMouseLeave: () => void;
}) {
  const title = target.model ?? m.live_map_unknown_model();
  const countText = m.live_map_run_count({ count: target.count });
  const visibleScopes = target.scopes.slice(0, 2);
  const extraScopes = Math.max(target.scopes.length - 2, 0);

  const scopeLinesForTitle = target.scopes.map((scope) => {
    const label = scopeName(scope);
    const opensIn = formatCooldownOpensIn(scope.cooldownUntil, nowMs);
    if (opensIn !== undefined) return `${label}: ${opensIn}`;
    const usage =
      scope.maxConcurrent === null
        ? String(scope.permitsInUse)
        : `${String(scope.permitsInUse)}/${String(scope.maxConcurrent)}`;
    return `${label}: ${usage}`;
  });
  const tooltip =
    scopeLinesForTitle.length > 0
      ? `${title}\n${countText}\n${scopeLinesForTitle.join('\n')}`
      : `${title}\n${countText}`;

  const innerW = box.w - 24;

  return (
    <AnimatedNode
      box={box}
      title={title}
      tooltip={tooltip}
      opacity={opacity}
      reduceMotion={reduceMotion}
      className="cursor-pointer"
      onMouseEnter={onMouseEnter}
      onMouseLeave={onMouseLeave}
    >
      <TruncatedText
        x={12}
        y={33}
        width={innerW}
        text={countText}
        className="fill-muted-foreground"
      />
      {visibleScopes.map((scope, index) => {
        const y = 48 + index * 14;
        const cooling =
          scope.cooldownUntil === null
            ? undefined
            : formatCooldownRemaining(scope.cooldownUntil, nowMs);
        const rightText =
          cooling ??
          (scope.maxConcurrent === null
            ? String(scope.permitsInUse)
            : `${String(scope.permitsInUse)}/${String(scope.maxConcurrent)}`);
        const rightReserve = Math.max(
          36,
          Math.ceil(rightText.length * 6.4) + 8,
        );
        return (
          <g key={scope.id}>
            <TruncatedText
              x={12}
              y={y}
              width={Math.max(24, innerW - rightReserve)}
              text={scopeName(scope)}
              className="fill-muted-foreground"
            />
            <text
              x={box.w - 12}
              y={y}
              textAnchor="end"
              className={
                cooling === undefined
                  ? 'fill-muted-foreground'
                  : 'fill-status-warn font-medium'
              }
            >
              {rightText}
            </text>
          </g>
        );
      })}
      {extraScopes > 0 ? (
        <text x={12} y={76} className="fill-muted-foreground text-[10px]">
          {`+${String(extraScopes)}`}
        </text>
      ) : null}
    </AnimatedNode>
  );
}

export const ResultsColumn = memo(function ResultsColumn({
  results,
  counts,
  highlight,
  reduceMotion,
}: {
  results: Box;
  counts: FlowLayout['graph']['counts'];
  highlight: FlowHighlight | null;
  reduceMotion: boolean;
}) {
  const opacity =
    highlight === null || highlight.results ? 1 : DIM_NODE_OPACITY;

  return (
    <AnimatedNode
      box={results}
      title={m.live_map_results()}
      opacity={opacity}
      reduceMotion={reduceMotion}
    >
      <TruncatedText
        x={12}
        y={36}
        width={results.w - 24}
        text={m.live_map_results_counts({
          ok: counts.succeeded,
          failed: counts.failed,
        })}
        className="fill-muted-foreground"
      />
      <TruncatedText
        x={12}
        y={50}
        width={results.w - 24}
        text={m.live_map_results_cancelled({ count: counts.cancelled })}
        className="fill-muted-foreground"
      />
    </AnimatedNode>
  );
});

export const RunDots = memo(function RunDots({
  drawnRuns,
  appBoxes,
  queue,
  seen,
  highlight,
  reduceMotion,
  onOpenRun,
  onHoverEnter,
  onHoverLeave,
}: {
  drawnRuns: readonly DrawnRun[];
  appBoxes: ReadonlyMap<string, Box>;
  queue: Box;
  seen: ReadonlySet<string>;
  highlight: FlowHighlight | null;
  reduceMotion: boolean;
  onOpenRun: (runId: string) => void;
  onHoverEnter: (target: FlowHoverTarget) => void;
  onHoverLeave: (target: FlowHoverTarget) => void;
}) {
  const move = reduceMotion ? INSTANT_TRANSITION : MOVE_TRANSITION;
  const fade = reduceMotion ? INSTANT_TRANSITION : NODE_FADE_TRANSITION;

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
        const hoverTarget: FlowHoverTarget = { kind: 'run', runId: run.runId };
        const opacity =
          highlight === null || highlight.runIds.has(run.runId)
            ? 1
            : DIM_NODE_OPACITY;
        return (
          <motion.g
            key={run.runId}
            className="cursor-pointer"
            initial={
              reduceMotion || seen.has(run.runId)
                ? false
                : { x: from.x, y: from.y, opacity: 0, scale: 0.4 }
            }
            animate={{ x: at.x, y: at.y, opacity, scale: 1 }}
            exit={{ opacity: 0, scale: 0.4, transition: fade }}
            transition={{ x: move, y: move, scale: move, opacity: fade }}
            onClick={() => onOpenRun(run.runId)}
            onMouseEnter={() => onHoverEnter(hoverTarget)}
            onMouseLeave={() => onHoverLeave(hoverTarget)}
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
