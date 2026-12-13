import type { z } from 'zod';
import type { RunStatus } from './generated/v1/types.gen.js';
import type { zRunEvent } from './generated/v1/zod.gen.js';

type RunEvent = z.output<typeof zRunEvent>;
type RunEventLike = { readonly type: string };
type TerminalRunStatus = Extract<
  RunStatus,
  'succeeded' | 'failed' | 'cancelled'
>;
type TerminalRunEvent = Extract<
  RunEvent,
  { type: 'run.succeeded' | 'run.failed' | 'run.cancelled' }
>;

export function isTerminalRunStatus(
  status: string,
): status is TerminalRunStatus {
  return (
    status === 'succeeded' || status === 'failed' || status === 'cancelled'
  );
}

export function isTerminalRunEvent(
  event: RunEventLike,
): event is TerminalRunEvent {
  return (
    event.type === 'run.succeeded' ||
    event.type === 'run.failed' ||
    event.type === 'run.cancelled'
  );
}
