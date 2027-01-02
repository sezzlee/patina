import { useEffect, useState, useSyncExternalStore } from 'react';
import { buildFlowGraph } from '@/components/live/flow-graph';
import { layoutFlow, type FlowLayout } from '@/components/live/flow-layout';
import {
  advanceFlowMemory,
  settleFlowHeight,
  type FlowBoardInput,
  type FlowMemory,
  type SettledFlowLayout,
} from '@/components/live/flow-memory';
import type { LiveBoardState } from '@/hooks/use-live-board';

function toBoardInput(board: LiveBoardState): FlowBoardInput {
  return {
    runs: board.runs.values(),
    workers: board.workers,
    providerScopes: board.providerScopes,
  };
}

function isLiveBoard(board: LiveBoardState): boolean {
  return board.connection === 'live' && board.snapshotAt !== undefined;
}

function stepBoard(
  prev: FlowMemory | undefined,
  board: LiveBoardState,
  nowMs: number,
  reset: boolean,
): SettledFlowLayout {
  const step = advanceFlowMemory(
    prev,
    toBoardInput(board),
    nowMs,
    reset ? { reset: true } : undefined,
  );
  const graph = buildFlowGraph(step.graphInput);
  const layout = layoutFlow(graph, step.reserved);
  return settleFlowHeight(step, layout, nowMs);
}

type FlowMemoryStore = {
  readonly subscribe: (listener: () => void) => () => void;
  readonly getSnapshot: () => FlowLayout;
  readonly sync: (board: LiveBoardState) => void;
  readonly pauseTimer: () => void;
};

function createFlowMemoryStore(
  initialBoard: LiveBoardState,
  initialNowMs: number,
): FlowMemoryStore {
  let currentBoard = initialBoard;
  let wasLive = isLiveBoard(initialBoard);
  let settled = stepBoard(undefined, initialBoard, initialNowMs, true);
  let timerId: number | undefined;
  const listeners = new Set<() => void>();

  const notify = () => {
    for (const listener of listeners) {
      listener();
    }
  };

  const pauseTimer = () => {
    if (timerId !== undefined) {
      window.clearTimeout(timerId);
      timerId = undefined;
    }
  };

  const scheduleTimer = () => {
    pauseTimer();
    if (!isLiveBoard(currentBoard)) return;
    const dueAtMs = settled.nextChangeAtMs;
    if (dueAtMs === undefined) return;
    const delayMs = Math.max(0, dueAtMs - Date.now());
    timerId = window.setTimeout(() => {
      timerId = undefined;
      if (!isLiveBoard(currentBoard)) return;
      // Ensure early browser timer wakes still cross the scheduled deadline.
      const nowMs = Math.max(Date.now(), dueAtMs);
      settled = stepBoard(settled.memory, currentBoard, nowMs, false);
      notify();
      scheduleTimer();
    }, delayMs);
  };

  const sync = (nextBoard: LiveBoardState) => {
    if (nextBoard === currentBoard) {
      scheduleTimer();
      return;
    }
    const live = isLiveBoard(nextBoard);
    const reconnected = live && !wasLive;
    currentBoard = nextBoard;
    wasLive = live;
    if (live) {
      settled = stepBoard(settled.memory, nextBoard, Date.now(), reconnected);
      notify();
    }
    scheduleTimer();
  };

  return {
    subscribe(listener) {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    getSnapshot() {
      return settled.layout;
    },
    sync,
    pauseTimer,
  };
}

export function useFlowMemory(board: LiveBoardState): FlowLayout {
  const [store] = useState(() => createFlowMemoryStore(board, Date.now()));
  const layout = useSyncExternalStore(
    store.subscribe,
    store.getSnapshot,
    store.getSnapshot,
  );

  useEffect(() => {
    store.sync(board);
    return () => store.pauseTimer();
  }, [store, board]);

  return layout;
}
