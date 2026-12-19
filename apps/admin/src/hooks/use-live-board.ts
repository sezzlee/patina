import {
  safeJsonNumber,
  zLiveStreamEvent,
  type LiveBoardRun,
  type LiveProviderScope,
  type LiveWorker,
} from '@sezzlee/patina-contracts/admin';
import { useEffect, useEffectEvent, useReducer } from 'react';
import { useDocumentVisible } from '@/hooks/use-live-clock';
import { readSseFrames } from '@/hooks/use-run-event-stream';

export type LiveConnection = 'connecting' | 'live' | 'reconnecting' | 'paused';

export type LiveBoardState = {
  connection: LiveConnection;
  runs: ReadonlyMap<string, LiveBoardRun>;
  workers: readonly LiveWorker[];
  providerScopes: readonly LiveProviderScope[];
  truncated: boolean;
  snapshotAt: string | undefined;
};

type Action =
  | { type: 'connection'; connection: LiveConnection }
  | { type: 'event'; event: ReturnType<typeof zLiveStreamEvent.parse> };

const INITIAL: LiveBoardState = {
  connection: 'connecting',
  runs: new Map(),
  workers: [],
  providerScopes: [],
  truncated: false,
  snapshotAt: undefined,
};

function reduce(state: LiveBoardState, action: Action): LiveBoardState {
  if (action.type === 'connection') {
    return { ...state, connection: action.connection };
  }
  const { event } = action;
  switch (event.type) {
    case 'board':
      return {
        connection: 'live',
        runs: new Map(event.runs.map((run) => [run.runId, run])),
        workers: event.workers,
        providerScopes: event.providerScopes,
        truncated: event.truncated,
        snapshotAt: event.snapshotAt,
      };
    case 'runs': {
      const runs = new Map(state.runs);
      for (const id of event.removed) runs.delete(id);
      for (const run of event.upserted) runs.set(run.runId, run);
      return {
        ...state,
        connection: 'live',
        runs,
        truncated: event.truncated,
        snapshotAt: event.snapshotAt,
      };
    }
    case 'capacity':
      return {
        ...state,
        workers: event.workers,
        providerScopes: event.providerScopes,
        snapshotAt: event.snapshotAt,
      };
  }
}

const MAX_BACKOFF_MS = 15_000;

/**
 * Follows the live board stream. The stream opens with the whole board and
 * then sends only what changed, so a reconnect simply starts over from a
 * fresh board. It disconnects while the tab is hidden.
 */
export function useLiveBoard(onCapacity: () => void): LiveBoardState {
  const refreshCapacity = useEffectEvent(onCapacity);
  const [state, dispatch] = useReducer(reduce, INITIAL);
  const visible = useDocumentVisible();

  useEffect(() => {
    if (!visible) {
      dispatch({ type: 'connection', connection: 'paused' });
      return;
    }
    const controller = new AbortController();
    let attempt = 0;

    const run = async () => {
      while (!controller.signal.aborted) {
        try {
          const response = await fetch('/api/live/stream', {
            headers: { Accept: 'text/event-stream' },
            signal: controller.signal,
          });
          if (response.ok && response.body !== null) {
            attempt = 0;
            for await (const frame of readSseFrames(response.body)) {
              const event = zLiveStreamEvent.safeParse(
                JSON.parse(frame.data, safeJsonNumber),
              );
              if (event.success) {
                dispatch({ type: 'event', event: event.data });
                if (event.data.type === 'capacity') refreshCapacity();
              }
            }
          }
        } catch {
          if (controller.signal.aborted) return;
        }
        if (controller.signal.aborted) return;
        dispatch({ type: 'connection', connection: 'reconnecting' });
        attempt += 1;
        const delay = Math.min(1_000 * 2 ** (attempt - 1), MAX_BACKOFF_MS);
        await new Promise((resolve) => setTimeout(resolve, delay));
      }
    };
    void run();
    return () => controller.abort();
  }, [visible]);

  return state;
}
