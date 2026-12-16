import { m } from '@/paraglide/messages';
import {
  zAdminRunEvent,
  type AdminRunEvent,
  type RunId,
  type RunStatus,
} from '@sezzlee/patina-contracts/admin';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { z } from 'zod';
import {
  deriveRunEventSyncState,
  highestContiguousSeq,
  isNeedsAttentionEvent,
  isTerminalEvent,
  mergeEvents,
  type RunEventSyncState,
} from '@/components/runs/run-event-sync';
import { useDocumentVisible } from '@/hooks/use-live-clock';

export type StreamConnectionState =
  | { kind: 'connecting' }
  | { kind: 'live' }
  | { kind: 'reconnecting'; attempt: number }
  | { kind: 'paused' }
  | { kind: 'ended' }
  | { kind: 'cursor_expired'; message: string }
  | { kind: 'error'; message: string };

const streamErrorBodySchema = z.object({
  code: z.string(),
  message: z.string(),
});

const BASE_BACKOFF_MS = 1_000;
const MAX_BACKOFF_MS = 15_000;

function parseRetryAfterMs(header: string | null): number | null {
  if (header === null) return null;
  const seconds = Number(header);
  if (Number.isFinite(seconds) && seconds > 0) {
    return Math.min(seconds * 1_000, MAX_BACKOFF_MS);
  }
  return null;
}

export async function* readSseFrames(
  body: ReadableStream<Uint8Array>,
): AsyncGenerator<{ id: string | undefined; data: string }, void, void> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';
  let dataLines: string[] = [];
  let frameId: string | undefined;

  try {
    for (;;) {
      const chunk = await reader.read();
      buffer += chunk.done
        ? decoder.decode()
        : decoder.decode(chunk.value, { stream: true });

      for (;;) {
        const match = /\r\n|\r|\n/.exec(buffer);
        if (match === null) break;
        const nextIndex = match.index + match[0].length;
        if (!chunk.done && match[0] === '\r' && nextIndex === buffer.length) {
          break;
        }
        const line = buffer.slice(0, match.index);
        buffer = buffer.slice(nextIndex);

        if (line === '') {
          if (dataLines.length > 0) {
            const payload = dataLines.join('\n');
            const id = frameId;
            dataLines = [];
            frameId = undefined;
            yield { id, data: payload };
          } else {
            frameId = undefined;
          }
          continue;
        }
        if (line.startsWith(':')) {
          continue;
        }
        if (line.startsWith('data:')) {
          const value = line.slice(5);
          dataLines.push(value.startsWith(' ') ? value.slice(1) : value);
        } else if (line === 'data') {
          dataLines.push('');
        } else if (line.startsWith('id:')) {
          const value = line.slice(3);
          frameId = value.startsWith(' ') ? value.slice(1) : value;
        }
      }

      if (chunk.done) return;
    }
  } finally {
    try {
      await reader.cancel();
    } catch {
      // Stream may already be aborted.
    }
    reader.releaseLock();
  }
}

export function useRunEventStream({
  runId,
  runStatus,
  runLastEventSeq,
  initialEvents,
  initialExpired,
  onStreamClosed,
}: {
  runId: RunId;
  runStatus: RunStatus;
  runLastEventSeq: number;
  initialEvents: AdminRunEvent[];
  initialExpired: string | null;
  onStreamClosed?: () => void;
}) {
  const isVisible = useDocumentVisible();
  const [streamEvents, setStreamEvents] = useState<AdminRunEvent[]>([]);
  const [streamState, setStreamState] = useState<StreamConnectionState>({
    kind: 'connecting',
  });
  const [reconnectNonce, setReconnectNonce] = useState(0);

  const events = useMemo(
    () => mergeEvents(initialEvents, streamEvents),
    [initialEvents, streamEvents],
  );
  const syncState: RunEventSyncState = useMemo(
    () =>
      deriveRunEventSyncState(
        { status: runStatus, lastEventSeq: runLastEventSeq },
        events,
      ),
    [runStatus, runLastEventSeq, events],
  );
  const contiguousSeq = useMemo(() => highestContiguousSeq(events), [events]);
  const lastSeqRef = useRef(contiguousSeq);
  useEffect(() => {
    if (contiguousSeq > lastSeqRef.current) {
      lastSeqRef.current = contiguousSeq;
    }
  }, [contiguousSeq]);

  const onStreamClosedRef = useRef(onStreamClosed);
  useEffect(() => {
    onStreamClosedRef.current = onStreamClosed;
  }, [onStreamClosed]);

  const retry = useCallback(() => {
    setStreamState({ kind: 'connecting' });
    setReconnectNonce((n) => n + 1);
  }, []);

  const appendEvents = useCallback((more: AdminRunEvent[]) => {
    if (more.length === 0) return;
    setStreamEvents((prev) => mergeEvents(prev, more));
  }, []);

  const shouldConnect =
    syncState.isActive && isVisible && initialExpired === null;

  useEffect(() => {
    if (!shouldConnect) return;

    let cancelled = false;
    let attempt = 0;
    let timerId: number | undefined;
    let controller: AbortController | null = null;

    const scheduleReconnect = (delayMs?: number) => {
      if (cancelled) return;
      attempt += 1;
      setStreamState({ kind: 'reconnecting', attempt });
      const waitMs =
        delayMs ??
        Math.min(BASE_BACKOFF_MS * 2 ** (attempt - 1), MAX_BACKOFF_MS);
      timerId = window.setTimeout(() => {
        if (!cancelled) {
          void connect();
        }
      }, waitMs);
    };

    const connect = async () => {
      if (cancelled) return;
      controller = new AbortController();

      const headers = new Headers({ Accept: 'text/event-stream' });
      if (lastSeqRef.current > 0) {
        headers.set('Last-Event-ID', String(lastSeqRef.current));
      }

      const url = `/api/runs/${encodeURIComponent(runId)}/events`;

      try {
        const response = await fetch(url, {
          method: 'GET',
          headers,
          signal: controller.signal,
          credentials: 'same-origin',
          cache: 'no-store',
        });

        if (cancelled) return;

        if (!response.ok) {
          let parsedError: { code: string; message: string } | null = null;
          try {
            const json: unknown = await response.json();
            const parsed = streamErrorBodySchema.safeParse(json);
            if (parsed.success) parsedError = parsed.data;
          } catch {
            parsedError = null;
          }

          if (
            response.status === 410 ||
            parsedError?.code === 'cursor_expired'
          ) {
            setStreamState({
              kind: 'cursor_expired',
              message: parsedError?.message ?? m.runs_history_expired(),
            });
            return;
          }

          if (response.status === 404) {
            setStreamState({
              kind: 'error',
              message: parsedError?.message ?? m.runs_not_found_error(),
            });
            return;
          }

          if (response.status === 429) {
            const retryMs = parseRetryAfterMs(
              response.headers.get('retry-after'),
            );
            scheduleReconnect(retryMs ?? 5_000);
            return;
          }

          scheduleReconnect();
          return;
        }

        if (response.body === null) {
          scheduleReconnect();
          return;
        }

        attempt = 0;
        setStreamState({ kind: 'live' });
        let endedCleanly = false;

        for await (const frame of readSseFrames(response.body)) {
          if (cancelled) return;
          let json: unknown;
          try {
            json = JSON.parse(frame.data);
          } catch {
            continue;
          }
          const parsed = zAdminRunEvent.safeParse(json);
          if (!parsed.success) continue;

          const event = parsed.data;
          if (event.seq === lastSeqRef.current + 1) {
            lastSeqRef.current = event.seq;
          }
          setStreamEvents((prev) => mergeEvents(prev, [event]));

          if (isTerminalEvent(event) || isNeedsAttentionEvent(event)) {
            endedCleanly = true;
          }
        }

        if (cancelled) return;
        if (endedCleanly) {
          setStreamState({ kind: 'ended' });
          return;
        }
        onStreamClosedRef.current?.();
        scheduleReconnect(2_000);
      } catch (error) {
        if (cancelled) return;
        if (error instanceof DOMException && error.name === 'AbortError') {
          return;
        }
        scheduleReconnect();
      }
    };

    void connect();

    return () => {
      cancelled = true;
      if (timerId !== undefined) {
        window.clearTimeout(timerId);
      }
      controller?.abort();
    };
  }, [runId, shouldConnect, reconnectNonce]);

  const connection: StreamConnectionState =
    initialExpired !== null
      ? { kind: 'cursor_expired', message: initialExpired }
      : streamState.kind === 'cursor_expired'
        ? streamState
        : !syncState.isActive
          ? { kind: 'ended' }
          : !isVisible
            ? { kind: 'paused' }
            : streamState;

  return {
    events,
    connection,
    syncState,
    lastSeq: contiguousSeq,
    appendEvents,
    retry,
  };
}
