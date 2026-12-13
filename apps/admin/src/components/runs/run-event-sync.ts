import {
  isTerminalRunStatus,
  runStatusSchema,
  type AdminRunDetail,
  type AdminRunEvent,
  type RunStatus,
} from '@sezzlee/patina-contracts/admin';

export const ACTIVE_DETAIL_FALLBACK_REFRESH_MS = 12_000;

const RECONCILIATION_BASE_BACKOFF_MS = 1_000;
const RECONCILIATION_MAX_BACKOFF_MS = 15_000;

export function isStreamableRunStatus(status: RunStatus): boolean {
  return (
    status === 'queued' ||
    status === 'running' ||
    status === 'waiting_approval' ||
    status === 'waiting_mcp_task' ||
    status === 'recovering'
  );
}

export function isTerminalEvent(event: AdminRunEvent): boolean {
  return (
    event.type === 'run.succeeded' ||
    event.type === 'run.failed' ||
    event.type === 'run.cancelled'
  );
}

export function isNeedsAttentionEvent(event: AdminRunEvent): boolean {
  return (
    event.type === 'status.changed' &&
    typeof event.payload === 'object' &&
    event.payload !== null &&
    'status' in event.payload &&
    event.payload.status === 'needs_attention'
  );
}

export function isLifecycleEvent(event: AdminRunEvent): boolean {
  return (
    event.type === 'run.started' ||
    event.type === 'status.changed' ||
    isTerminalEvent(event)
  );
}

export function lifecycleEventStatus(event: AdminRunEvent): RunStatus | null {
  switch (event.type) {
    case 'run.succeeded':
      return 'succeeded';
    case 'run.failed':
      return 'failed';
    case 'run.cancelled':
      return 'cancelled';
    case 'run.started':
      return 'running';
    case 'status.changed': {
      if (
        typeof event.payload === 'object' &&
        event.payload !== null &&
        'status' in event.payload
      ) {
        const parsed = runStatusSchema.safeParse(event.payload.status);
        return parsed.success ? parsed.data : null;
      }
      return null;
    }
    default:
      return null;
  }
}

export function mergeEvents(
  existing: AdminRunEvent[],
  incoming: AdminRunEvent[],
): AdminRunEvent[] {
  if (incoming.length === 0) return existing;
  const bySeq = new Map<number, AdminRunEvent>();
  for (const event of existing) {
    bySeq.set(event.seq, event);
  }
  let changed = false;
  for (const event of incoming) {
    if (!bySeq.has(event.seq)) {
      bySeq.set(event.seq, event);
      changed = true;
    }
  }
  if (!changed) return existing;
  return Array.from(bySeq.values()).toSorted((a, b) => a.seq - b.seq);
}

export function highestContiguousSeq(events: readonly AdminRunEvent[]): number {
  let sorted = true;
  let prevSeq = -Infinity;
  for (const event of events) {
    if (event.seq < prevSeq) {
      sorted = false;
      break;
    }
    prevSeq = event.seq;
  }
  const ordered = sorted ? events : events.toSorted((a, b) => a.seq - b.seq);
  let contiguous = 0;
  for (const event of ordered) {
    if (event.seq <= contiguous) continue;
    if (event.seq === contiguous + 1) {
      contiguous = event.seq;
    } else {
      break;
    }
  }
  return contiguous;
}

export type RunEventSyncState = {
  effectiveStatus: RunStatus;
  latestLifecycleSeq: number;
  hasTerminalEvent: boolean;
  isTerminal: boolean;
  isActive: boolean;
  needsDetailReconciliation: boolean;
};

export function deriveRunEventSyncState(
  run: Pick<AdminRunDetail, 'status' | 'lastEventSeq'>,
  events: readonly AdminRunEvent[],
): RunEventSyncState {
  let latestLifecycleSeq = 0;
  let terminalEventStatus: RunStatus | null = null;
  let latestNewerSeq = run.lastEventSeq;
  let latestNewerStatus: RunStatus | null = null;

  for (const event of events) {
    if (!isLifecycleEvent(event)) continue;
    if (event.seq > latestLifecycleSeq) {
      latestLifecycleSeq = event.seq;
    }
    const status = lifecycleEventStatus(event);
    if (isTerminalEvent(event) && status !== null) {
      terminalEventStatus = status;
    }
    if (event.seq > latestNewerSeq && status !== null) {
      latestNewerSeq = event.seq;
      latestNewerStatus = status;
    }
  }

  const hasTerminalEvent = terminalEventStatus !== null;
  const effectiveStatus: RunStatus = isTerminalRunStatus(run.status)
    ? run.status
    : (terminalEventStatus ?? latestNewerStatus ?? run.status);
  const isTerminal = isTerminalRunStatus(effectiveStatus);
  const isActive = !isTerminal && isStreamableRunStatus(effectiveStatus);
  const needsDetailReconciliation =
    latestLifecycleSeq > run.lastEventSeq ||
    (hasTerminalEvent && !isTerminalRunStatus(run.status));

  return {
    effectiveStatus,
    latestLifecycleSeq,
    hasTerminalEvent,
    isTerminal,
    isActive,
    needsDetailReconciliation,
  };
}

export type EventsPaginationState = {
  contiguousSeq: number;
  nextAfter: number;
  hasMorePages: boolean;
};

export function computeEventsPagination({
  events,
  runLastEventSeq,
  eventsPurged,
  isActive,
  cursorExpired,
  knownNextAfter,
  exhaustedAt,
}: {
  events: readonly AdminRunEvent[];
  runLastEventSeq: number;
  eventsPurged: boolean;
  isActive: boolean;
  cursorExpired: boolean;
  knownNextAfter: number | null;
  exhaustedAt: { after: number; lastEventSeq: number } | null;
}): EventsPaginationState {
  const contiguousSeq = highestContiguousSeq(events);
  const blocked = isActive || eventsPurged || cursorExpired;
  const alreadyExhausted =
    exhaustedAt !== null &&
    exhaustedAt.after === contiguousSeq &&
    exhaustedAt.lastEventSeq === runLastEventSeq;
  const hasMoreByDetail = contiguousSeq < runLastEventSeq;
  const hasMoreByPageCursor =
    knownNextAfter !== null && contiguousSeq <= knownNextAfter;

  return {
    contiguousSeq,
    nextAfter: contiguousSeq,
    hasMorePages:
      !blocked && !alreadyExhausted && (hasMoreByDetail || hasMoreByPageCursor),
  };
}

export function reconciliationBackoffMs(attempt: number): number {
  const exponent = Math.max(0, attempt - 1);
  return Math.min(
    RECONCILIATION_BASE_BACKOFF_MS * 2 ** exponent,
    RECONCILIATION_MAX_BACKOFF_MS,
  );
}
