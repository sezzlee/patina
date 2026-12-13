import {
  isTerminalRunStatus,
  type AdminRunDetail,
  type AdminRunEvent,
  type RunId,
} from '@sezzlee/patina-contracts/admin';
import { useEffect, useRef } from 'react';
import {
  ACTIVE_DETAIL_FALLBACK_REFRESH_MS,
  deriveRunEventSyncState,
  reconciliationBackoffMs,
  type RunEventSyncState,
} from '@/components/runs/run-event-sync';

type RefetchDetailResult = {
  data: AdminRunDetail | undefined;
  isError: boolean;
};

export function useRunDetailSync({
  runId,
  events,
  syncState,
  isVisible,
  refetchDetail,
  onReconciled,
}: {
  runId: RunId;
  events: readonly AdminRunEvent[];
  syncState: RunEventSyncState;
  isVisible: boolean;
  refetchDetail: () => Promise<RefetchDetailResult>;
  onReconciled: () => void;
}) {
  const latestEventsRef = useRef(events);
  useEffect(() => {
    latestEventsRef.current = events;
  }, [events]);

  const refetchDetailRef = useRef(refetchDetail);
  useEffect(() => {
    refetchDetailRef.current = refetchDetail;
  }, [refetchDetail]);

  const onReconciledRef = useRef(onReconciled);
  useEffect(() => {
    onReconciledRef.current = onReconciled;
  }, [onReconciled]);

  useEffect(() => {
    if (!syncState.needsDetailReconciliation || !isVisible) return;

    let cancelled = false;
    let attempt = 0;
    let timerId: number | undefined;

    const scheduleRetry = () => {
      if (cancelled) return;
      attempt += 1;
      const waitMs = reconciliationBackoffMs(attempt);
      timerId = window.setTimeout(() => {
        if (!cancelled) {
          void runAttempt();
        }
      }, waitMs);
    };

    const runAttempt = async () => {
      if (cancelled) return;
      try {
        const result = await refetchDetailRef.current();
        if (cancelled) return;

        if (!result.isError && result.data !== undefined) {
          const nextSync = deriveRunEventSyncState(
            result.data,
            latestEventsRef.current,
          );
          if (!nextSync.needsDetailReconciliation) {
            onReconciledRef.current();
            return;
          }
        }
      } catch {
        // Retry with backoff if the detail refetch throws unexpectedly.
      }

      scheduleRetry();
    };

    void runAttempt();

    return () => {
      cancelled = true;
      if (timerId !== undefined) {
        window.clearTimeout(timerId);
      }
    };
  }, [
    runId,
    syncState.needsDetailReconciliation,
    syncState.latestLifecycleSeq,
    isVisible,
  ]);

  const shouldRunFallbackRefresh =
    syncState.isActive &&
    !syncState.isTerminal &&
    !syncState.needsDetailReconciliation &&
    isVisible;

  useEffect(() => {
    if (!shouldRunFallbackRefresh) return;

    let cancelled = false;
    const intervalId = window.setInterval(() => {
      void refetchDetailRef
        .current()
        .then((result) => {
          if (
            !cancelled &&
            !result.isError &&
            result.data !== undefined &&
            isTerminalRunStatus(result.data.status)
          ) {
            onReconciledRef.current();
          }
        })
        .catch(() => undefined);
    }, ACTIVE_DETAIL_FALLBACK_REFRESH_MS);

    return () => {
      cancelled = true;
      window.clearInterval(intervalId);
    };
  }, [runId, shouldRunFallbackRefresh]);
}
