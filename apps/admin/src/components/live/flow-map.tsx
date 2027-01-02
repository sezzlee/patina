import { m } from '@/paraglide/messages';
import { useNavigate } from '@tanstack/react-router';
import {
  animate,
  motion,
  useMotionValue,
  useReducedMotion,
  useTransform,
} from 'motion/react';
import { useCallback, useEffect, useMemo, useState } from 'react';
import {
  computeFlowHighlight,
  isHoverPresent,
  isSameHover,
  type FlowHoverTarget,
} from '@/components/live/flow-highlight';
import {
  AppColumn,
  ColumnHeadings,
  FlowEdges,
  QueueColumn,
  ResultsColumn,
  RunDots,
  TargetColumn,
  WorkerAndRunColumns,
} from '@/components/live/flow-layers';
import { MOVE_TRANSITION } from '@/components/live/flow-primitives';
import { useFlowMemory } from '@/components/live/use-flow-memory';
import type { LiveBoardState } from '@/hooks/use-live-board';
import { useLiveNow } from '@/hooks/use-live-clock';

export function FlowMap({ board }: { board: LiveBoardState }) {
  const reduceMotion = useReducedMotion() ?? false;
  const navigate = useNavigate();
  const view = useFlowMemory(board);
  const [hover, setHover] = useState<FlowHoverTarget | null>(null);

  const activeHover = isHoverPresent(hover, view) ? hover : null;
  if (hover !== null && activeHover === null) {
    setHover(null);
  }

  const highlight = useMemo(
    () => computeFlowHighlight(view, activeHover),
    [view, activeHover],
  );

  const hasCoolingScope = useMemo(
    () =>
      view.targets.some(
        ({ target }) =>
          target.kind === 'model' &&
          target.scopes.some((scope) => scope.cooldownUntil !== null),
      ),
    [view.targets],
  );
  const nowMs = useLiveNow(board.connection === 'live' && hasCoolingScope);

  // Runs already on the board when the stream (re)connects are placed where
  // they are; only runs that arrive afterwards fly in from their application.
  const seen = useInitialRuns(board);

  // Animating the numeric viewBox height keeps 1 SVG unit at a fixed CSS pixel
  // scale when height grows or shrinks, so existing rows do not jump.
  const animatedHeight = useMotionValue(view.height);
  const viewBox = useTransform(
    animatedHeight,
    (h) => `0 0 ${String(view.width)} ${String(Math.round(h))}`,
  );
  useEffect(() => {
    if (reduceMotion) {
      animatedHeight.jump(view.height);
      return;
    }
    const controls = animate(animatedHeight, view.height, MOVE_TRANSITION);
    return () => controls.stop();
  }, [animatedHeight, view.height, reduceMotion]);

  const openRun = useCallback(
    (runId: string) => {
      void navigate({
        to: '/runs/$runId',
        params: { runId },
      });
    },
    [navigate],
  );

  const onHoverEnter = useCallback((target: FlowHoverTarget) => {
    setHover(target);
  }, []);

  const onHoverLeave = useCallback((target: FlowHoverTarget) => {
    setHover((prev) => (isSameHover(prev, target) ? null : prev));
  }, []);

  const clearHover = useCallback(() => {
    setHover(null);
  }, []);

  return (
    <div className="overflow-x-auto rounded-xl border bg-card/40">
      <motion.svg
        aria-labelledby="live-flow-map-title"
        viewBox={viewBox}
        preserveAspectRatio="xMinYMin meet"
        className="mx-auto block w-full max-w-[1445px] min-w-[1187px] text-[11px]"
        onMouseLeave={clearHover}
      >
        <title id="live-flow-map-title">{m.live_map_title()}</title>
        <ColumnHeadings />
        <FlowEdges
          structuralEdges={view.structuralEdges}
          activeEdges={view.activeEdges}
          workersToResults={view.workersToResults}
          highlight={highlight}
          reduceMotion={reduceMotion}
        />
        <AppColumn
          apps={view.apps}
          moreApps={view.moreApps}
          moreAppsY={view.moreAppsY}
          highlight={highlight}
          reduceMotion={reduceMotion}
          onHoverEnter={onHoverEnter}
          onHoverLeave={onHoverLeave}
        />
        <QueueColumn
          queue={view.queue}
          waiting={view.graph.counts.waiting}
          held={view.held}
          parked={view.parked}
          parkedCount={view.graph.counts.parked}
          highlight={highlight}
          reduceMotion={reduceMotion}
        />
        <WorkerAndRunColumns
          workers={view.workers}
          runRows={view.runRows}
          highlight={highlight}
          reduceMotion={reduceMotion}
          onOpenRun={openRun}
          onHoverEnter={onHoverEnter}
          onHoverLeave={onHoverLeave}
        />
        <TargetColumn
          targets={view.targets}
          highlight={highlight}
          nowMs={nowMs}
          reduceMotion={reduceMotion}
          onHoverEnter={onHoverEnter}
          onHoverLeave={onHoverLeave}
        />
        <ResultsColumn
          results={view.results}
          counts={view.graph.counts}
          highlight={highlight}
          reduceMotion={reduceMotion}
        />
        <RunDots
          drawnRuns={view.drawnRuns}
          appBoxes={view.appBoxes}
          queue={view.queue}
          seen={seen}
          highlight={highlight}
          reduceMotion={reduceMotion}
          onOpenRun={openRun}
          onHoverEnter={onHoverEnter}
          onHoverLeave={onHoverLeave}
        />
      </motion.svg>
    </div>
  );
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
