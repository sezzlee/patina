import { m } from '@/paraglide/messages';
import type { LiveTotals } from '@sezzlee/patina-contracts/admin';
import { Link } from '@tanstack/react-router';
import { AlertTriangleIcon, ArrowUpRightIcon } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { formatNumber } from '@/lib/format';
import { cn } from '@/lib/utils';

export function LiveSummaryStrip({ totals }: { totals: LiveTotals }) {
  const { finishedLastFiveMinutes: finished } = totals;
  const hasHeld = totals.held > 0;
  const hasAttention = totals.needsAttention > 0;

  return (
    <section
      aria-label={m.live_summary()}
      className="grid divide-y overflow-hidden rounded-xl border bg-card sm:grid-cols-2 sm:divide-y-0 lg:grid-cols-5 lg:divide-x"
    >
      <div className="flex flex-col justify-between gap-2 p-4 sm:border-r sm:border-b lg:border-r-0 lg:border-b-0">
        <div className="flex items-center justify-between gap-2">
          <span className="text-xs font-medium text-muted-foreground">
            {m.status_running()}
          </span>
          {totals.running > 0 ? (
            <span
              aria-hidden="true"
              className="size-2 rounded-full bg-status-info"
            />
          ) : null}
        </div>
        <span
          className={cn(
            'text-3xl font-semibold tracking-tight tabular-nums',
            totals.running > 0 ? 'text-foreground' : 'text-muted-foreground',
          )}
        >
          {formatNumber(totals.running)}
        </span>
        <p className="text-xs text-muted-foreground">
          {totals.running > 0 ? m.live_active_runs() : m.live_no_running()}
        </p>
      </div>

      <div className="flex flex-col justify-between gap-2 p-4 sm:border-b lg:border-b-0">
        <span className="text-xs font-medium text-muted-foreground">
          {m.status_queued()}
        </span>
        <span
          className={cn(
            'text-3xl font-semibold tracking-tight tabular-nums',
            totals.queued > 0 ? 'text-foreground' : 'text-muted-foreground',
          )}
        >
          {formatNumber(totals.queued)}
        </span>
        <p className="text-xs text-muted-foreground">
          {totals.queued > 0 ? m.live_waiting_worker() : m.live_queue_empty()}
        </p>
      </div>

      <div
        className={cn(
          'flex flex-col justify-between gap-2 p-4 sm:border-r sm:border-b lg:border-r-0 lg:border-b-0',
          hasHeld && 'bg-status-warn/8',
        )}
      >
        <div className="flex items-center justify-between gap-2">
          <span
            className={cn(
              'text-xs font-medium',
              hasHeld ? 'text-status-warn' : 'text-muted-foreground',
            )}
          >
            {m.status_held()}
          </span>
          {hasHeld ? (
            <span
              aria-hidden="true"
              className="size-2 rounded-full bg-status-warn"
            />
          ) : null}
        </div>
        <span
          className={cn(
            'text-3xl font-semibold tracking-tight tabular-nums',
            hasHeld ? 'text-status-warn' : 'text-muted-foreground',
          )}
        >
          {formatNumber(totals.held)}
        </span>
        <p
          className={cn(
            'text-xs',
            hasHeld ? 'text-status-warn/90' : 'text-muted-foreground',
          )}
        >
          {hasHeld
            ? m.live_reasons({ count: String(totals.heldReasons.length) })
            : m.live_no_blocked()}
        </p>
      </div>

      <div
        className={cn(
          'flex flex-col justify-between gap-2 p-4 sm:border-b lg:border-b-0',
          hasAttention && 'bg-destructive/8',
        )}
      >
        <div className="flex items-center justify-between gap-2">
          <span
            className={cn(
              'inline-flex items-center gap-1.5 text-xs font-medium',
              hasAttention ? 'text-destructive' : 'text-muted-foreground',
            )}
          >
            {hasAttention ? (
              <AlertTriangleIcon aria-hidden="true" className="size-3.5" />
            ) : null}
            {m.live_attention()}
          </span>
          {hasAttention ? (
            <Button
              variant="link"
              size="xs"
              asChild
              className="h-auto p-0 text-xs text-destructive"
            >
              <Link to="/runs" search={{ status: 'needs_attention' }}>
                {m.common_review()}
                <ArrowUpRightIcon data-icon="inline-end" />
              </Link>
            </Button>
          ) : null}
        </div>
        <span
          className={cn(
            'text-3xl font-semibold tracking-tight tabular-nums',
            hasAttention ? 'text-destructive' : 'text-muted-foreground',
          )}
        >
          {formatNumber(totals.needsAttention)}
        </span>
        <p
          className={cn(
            'text-xs',
            hasAttention ? 'text-destructive/90' : 'text-muted-foreground',
          )}
        >
          {hasAttention ? m.live_decision() : m.live_no_decisions()}
        </p>
      </div>

      <div className="flex flex-col justify-between gap-2 p-4 sm:col-span-2 lg:col-span-1">
        <span className="text-xs font-medium text-muted-foreground">
          {m.live_last_five()}
        </span>
        <dl className="grid grid-cols-3 gap-2">
          <div className="flex flex-col gap-0.5">
            <dt className="text-[11px] text-muted-foreground">
              {m.status_succeeded()}
            </dt>
            <dd
              className={cn(
                'text-xl font-semibold tracking-tight tabular-nums',
                finished.succeeded > 0
                  ? 'text-status-live'
                  : 'text-muted-foreground',
              )}
            >
              {formatNumber(finished.succeeded)}
            </dd>
          </div>
          <div className="flex flex-col gap-0.5">
            <dt className="text-[11px] text-muted-foreground">
              {m.status_failed()}
            </dt>
            <dd
              className={cn(
                'text-xl font-semibold tracking-tight tabular-nums',
                finished.failed > 0
                  ? 'text-destructive'
                  : 'text-muted-foreground',
              )}
            >
              {formatNumber(finished.failed)}
            </dd>
          </div>
          <div className="flex flex-col gap-0.5">
            <dt className="text-[11px] text-muted-foreground">
              {m.live_cancelled()}
            </dt>
            <dd
              className={cn(
                'text-xl font-semibold tracking-tight tabular-nums',
                finished.cancelled > 0
                  ? 'text-foreground'
                  : 'text-muted-foreground',
              )}
            >
              {formatNumber(finished.cancelled)}
            </dd>
          </div>
        </dl>
        <p className="text-xs text-muted-foreground tabular-nums">
          {m.live_completed({
            count: formatNumber(
              finished.succeeded + finished.failed + finished.cancelled,
            ),
          })}
        </p>
      </div>
    </section>
  );
}
