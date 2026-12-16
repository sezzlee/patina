import {
  isTerminalRunStatus,
  type AdminRunDetail,
} from '@sezzlee/patina-contracts/admin';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useServerFn } from '@tanstack/react-start';
import { useCallback, useMemo, useState } from 'react';
import { useRunCost } from './run-cost-section';
import { listRunEvents } from '@/functions/runs.functions';
import { useDocumentVisible, useLiveNow } from '@/hooks/use-live-clock';
import { useRunDetailSync } from '@/hooks/use-run-detail-sync';
import {
  useRunEventStream,
  type StreamConnectionState,
} from '@/hooks/use-run-event-stream';
import { runDetailQuery, runEventsInitialQuery } from '@/queries';
import {
  computeEventsPagination,
  highestContiguousSeq,
  mergeEvents,
} from './run-event-sync';

export function useRunView(run: AdminRunDetail) {
  const runId = run.id;
  const queryClient = useQueryClient();
  const isVisible = useDocumentVisible();
  const fetchEventsPage = useServerFn(listRunEvents);
  const initial = useQuery(runEventsInitialQuery(runId));
  const initialEventsLookup = initial.data;
  const initialEvents = useMemo(
    () =>
      initialEventsLookup?.kind === 'ok' ? initialEventsLookup.page.events : [],
    [initialEventsLookup],
  );
  const initialExpired =
    initialEventsLookup?.kind === 'cursor_expired'
      ? initialEventsLookup.message
      : null;

  const refetchDetail = useCallback(async () => {
    const data = await queryClient
      .fetchQuery({ ...runDetailQuery(runId), staleTime: 0, retry: false })
      .catch(() => undefined);
    return { data, isError: data === undefined };
  }, [queryClient, runId]);

  const invalidateSideQueries = useCallback(() => {
    void queryClient.invalidateQueries({ queryKey: ['run-cost', runId] });
    void queryClient.invalidateQueries({
      predicate: (query) =>
        query.queryKey[0] === 'runs' && typeof query.queryKey[1] === 'object',
    });
  }, [queryClient, runId]);

  const refreshRun = useCallback(() => {
    void queryClient.invalidateQueries({ queryKey: ['runs', 'detail', runId] });
    void queryClient.invalidateQueries({ queryKey: ['runs', 'events', runId] });
    invalidateSideQueries();
  }, [queryClient, runId, invalidateSideQueries]);

  const handleUnexpectedStreamClose = useCallback(() => {
    void refetchDetail().then(({ data }) => {
      if (data && isTerminalRunStatus(data.status)) invalidateSideQueries();
    });
  }, [refetchDetail, invalidateSideQueries]);

  const { events, connection, syncState, appendEvents, retry } =
    useRunEventStream({
      runId,
      runStatus: run.status,
      runLastEventSeq: run.lastEventSeq,
      initialEvents,
      initialExpired,
      onStreamClosed: handleUnexpectedStreamClose,
    });

  useRunDetailSync({
    runId,
    events,
    syncState,
    isVisible,
    refetchDetail,
    onReconciled: invalidateSideQueries,
  });

  const nowMs = useLiveNow(isVisible && syncState.isActive);
  const costQuery = useRunCost(runId, isVisible && !syncState.isTerminal);
  const report =
    costQuery.data?.kind === 'found' ? costQuery.data.report : undefined;
  // A job can call several models. A profile default alone cannot tell us which ones ran.
  const models = useMemo(
    () =>
      Array.from(
        new Map(
          report?.calls.map((call) => [call.model, call.provider]),
        ).entries(),
      ),
    [report],
  );

  const [loadedNextAfter, setLoadedNextAfter] = useState<
    number | null | undefined
  >(undefined);
  const [exhaustedAt, setExhaustedAt] = useState<{
    after: number;
    lastEventSeq: number;
  } | null>(null);
  const [loadMoreExpiredMessage, setLoadMoreExpiredMessage] = useState<
    string | null
  >(null);
  const [loadError, setLoadError] = useState(false);
  const [loadingMore, setLoadingMore] = useState(false);

  const effectiveConnection: StreamConnectionState =
    loadMoreExpiredMessage !== null
      ? { kind: 'cursor_expired', message: loadMoreExpiredMessage }
      : connection;

  const initialNextAfter =
    initialEventsLookup?.kind === 'ok'
      ? initialEventsLookup.page.nextAfter
      : null;
  const knownNextAfter =
    loadedNextAfter === undefined ? initialNextAfter : loadedNextAfter;

  const pagination = useMemo(
    () =>
      computeEventsPagination({
        events,
        runLastEventSeq: run.lastEventSeq,
        eventsPurged: run.eventsPurged,
        isActive: syncState.isActive,
        cursorExpired: effectiveConnection.kind === 'cursor_expired',
        knownNextAfter,
        exhaustedAt,
      }),
    [
      events,
      run.lastEventSeq,
      run.eventsPurged,
      syncState.isActive,
      effectiveConnection.kind,
      knownNextAfter,
      exhaustedAt,
    ],
  );

  async function handleLoadMore() {
    if (!pagination.hasMorePages || loadingMore) return;
    const after = pagination.nextAfter;
    setLoadError(false);
    setLoadingMore(true);
    try {
      const result = await fetchEventsPage({
        data: { runId, after, limit: 100 },
      });
      if (result.kind === 'ok') {
        appendEvents(result.page.events);
        setLoadedNextAfter(result.page.nextAfter);
        const nextContiguous = highestContiguousSeq(
          mergeEvents(events, result.page.events),
        );
        if (result.page.nextAfter === null && nextContiguous <= after) {
          setExhaustedAt({ after, lastEventSeq: run.lastEventSeq });
        }
      } else {
        setLoadMoreExpiredMessage(result.message);
      }
    } catch {
      setLoadError(true);
    } finally {
      setLoadingMore(false);
    }
  }

  return {
    run,
    nowMs,
    refreshRun,
    terminal: syncState.isTerminal,
    costQuery,
    report,
    models,
    timeline: {
      events,
      connection: effectiveConnection,
      hasMorePages:
        !initial.isPending && !initial.isError && pagination.hasMorePages,
      loadingMore,
      loading: initial.isPending,
      loadError: loadError || initial.isError,
      onRetryLoad: () =>
        initial.isError ? void initial.refetch() : void handleLoadMore(),
      onLoadMore: () => void handleLoadMore(),
      onRetryStream: retry,
    },
  };
}
