import { m } from '@/paraglide/messages';
import type {
  LiveAdmissionMode,
  LiveHeldReason,
  LiveWorker,
} from '@sezzlee/patina-contracts/admin';
import { formatAgeSeconds, formatCooldownRemaining } from '@/lib/format';

const STALE_HEARTBEAT_SECONDS = 30;

export const ADMISSION_MODE_LABEL: Record<LiveAdmissionMode, string> = {
  get fixed() {
    return m.live_fixed();
  },
  get resource() {
    return m.live_resource();
  },
};

export type CapacityTone = 'normal' | 'warn' | 'full';
export type WorkerHealth = 'ok' | 'stale' | 'expired';

export function formatLastUpdated(updatedAtMs: number, nowMs: number): string {
  const diffSeconds = Math.max(0, Math.floor((nowMs - updatedAtMs) / 1_000));
  if (diffSeconds < 1) {
    return m.live_just_updated();
  }
  return m.live_updated({ age: formatAgeSeconds(diffSeconds) });
}

export function formatCooldownOpensIn(
  until: string | null,
  nowMs: number,
): string | undefined {
  if (until === null) return undefined;
  const remaining = formatCooldownRemaining(until, nowMs);
  if (remaining === undefined) return undefined;
  return m.live_opens({ time: remaining });
}

export interface HeldReasonPresentation {
  title: string;
  description: string;
}

export function heldReasonTitle(reason: LiveHeldReason): string {
  switch (reason) {
    case 'provider_scope_cooling_down':
      return m.live_provider_wait();
    case 'provider_scope_full':
      return m.live_provider_full();
    case 'box_capacity_unavailable':
      return m.live_box_none();
    case 'box_capacity_full':
      return m.live_box_full();
    case 'box_capacity_unknown':
      return m.live_box_unknown();
    case 'no_compatible_worker':
      return m.live_worker_missing();
    case 'box_preparation_retry':
      return m.live_box_retry();
    case 'box_preparation_in_progress':
      return m.live_box_start();
    case 'dispatch_deferred':
      return m.live_deferred();
    case 'dispatch_ineligible':
      return m.live_ineligible();
    default: {
      const _exhaustive: never = reason;
      return _exhaustive;
    }
  }
}

export function describeHeldReason(
  reason: LiveHeldReason,
  until: string | null,
  nowMs: number,
): HeldReasonPresentation {
  const title = heldReasonTitle(reason);
  const opensIn = formatCooldownOpensIn(until, nowMs);

  switch (reason) {
    case 'provider_scope_cooling_down':
      return {
        title,
        description: opensIn ?? m.live_wait_rate(),
      };
    case 'provider_scope_full':
      return {
        title,
        description: m.live_wait_concurrent(),
      };
    case 'box_capacity_unavailable':
      return {
        title,
        description: m.live_wait_workspace(),
      };
    case 'box_capacity_full':
      return {
        title,
        description: m.live_wait_slot(),
      };
    case 'box_capacity_unknown':
      return {
        title,
        description: m.live_wait_launcher(),
      };
    case 'no_compatible_worker':
      return {
        title,
        description: m.live_wait_worker(),
      };
    case 'box_preparation_retry':
      return {
        title,
        description: opensIn ?? m.live_wait_retry(),
      };
    case 'box_preparation_in_progress':
      return {
        title,
        description: m.live_wait_setup(),
      };
    case 'dispatch_deferred':
      return {
        title,
        description: opensIn ?? m.live_wait_dispatch(),
      };
    case 'dispatch_ineligible':
      return {
        title,
        description: m.live_wait_cancel(),
      };
    default: {
      const _exhaustive: never = reason;
      return _exhaustive;
    }
  }
}

export function capacityTone(
  used: number,
  limit: number | null,
  atLimit = false,
): CapacityTone {
  if (limit === null || limit <= 0) return 'normal';
  if (atLimit || used >= limit) return 'full';
  if (used / limit >= 0.8) return 'warn';
  return 'normal';
}

export function capacityPercent(used: number, limit: number | null): number {
  if (limit === null || limit <= 0) return 0;
  return Math.max(0, Math.min(100, Math.round((used / limit) * 100)));
}

export function workerHeartbeatHealth(
  worker: LiveWorker,
  nowMs: number,
): WorkerHealth {
  const expiresAtMs = Date.parse(worker.expiresAt);
  if (Number.isFinite(expiresAtMs) && expiresAtMs <= nowMs) {
    return 'expired';
  }
  const age = worker.lastHeartbeatAgeSeconds ?? worker.registrationAgeSeconds;
  if (age >= STALE_HEARTBEAT_SECONDS) {
    return 'stale';
  }
  return 'ok';
}
