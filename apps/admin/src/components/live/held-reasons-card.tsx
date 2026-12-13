import { m } from '@/paraglide/messages';
import type {
  ApplicationId,
  LiveApplication,
  LiveHeldCount,
  LiveHeldReason,
} from '@sezzlee/patina-contracts/admin';
import { CheckCircle2Icon, FilterXIcon } from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Card,
  CardAction,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card';
import { formatNumber } from '@/lib/format';
import { cn } from '@/lib/utils';
import { describeHeldReason } from './live-format';

export function HeldReasonsCard({
  heldReasons,
  applicationsAtLimit,
  selectedReason,
  selectedApplicationId,
  nowMs,
  onSelectReason,
  onSelectApplication,
}: {
  heldReasons: readonly LiveHeldCount[];
  applicationsAtLimit: readonly LiveApplication[];
  selectedReason: LiveHeldReason | undefined;
  selectedApplicationId: ApplicationId | undefined;
  nowMs: number;
  onSelectReason: (reason: LiveHeldReason | undefined) => void;
  onSelectApplication: (applicationId: ApplicationId | undefined) => void;
}) {
  const ranked = heldReasons.toSorted(
    (left, right) => right.count - left.count,
  );
  const maxCount = ranked[0]?.count ?? 0;

  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">{m.live_why()}</CardTitle>
        <CardDescription>{m.live_why_hint()}</CardDescription>
        {selectedReason === undefined ? null : (
          <CardAction>
            <Button
              type="button"
              variant="ghost"
              size="xs"
              onClick={() => onSelectReason(undefined)}
            >
              <FilterXIcon data-icon="inline-start" />
              {m.common_clear()}
            </Button>
          </CardAction>
        )}
      </CardHeader>
      <CardContent className="flex flex-col gap-3">
        {ranked.length === 0 ? (
          <div className="flex items-center gap-2.5 rounded-lg border border-dashed bg-muted/20 px-3.5 py-3 text-sm text-muted-foreground">
            <CheckCircle2Icon
              aria-hidden="true"
              className="size-4 shrink-0 text-status-live"
            />
            <span>{m.live_no_holds()}</span>
          </div>
        ) : (
          <ul className="flex flex-col gap-1.5">
            {ranked.map((item) => {
              const selected = selectedReason === item.reason;
              const { title, description } = describeHeldReason(
                item.reason,
                item.latestUntil,
                nowMs,
              );
              const sharePercent =
                maxCount > 0
                  ? Math.max(6, Math.round((item.count / maxCount) * 100))
                  : 0;

              return (
                <li key={item.reason}>
                  <button
                    type="button"
                    aria-pressed={selected}
                    aria-label={m.live_hold_summary({
                      title,
                      count: formatNumber(item.count),
                      description,
                    })}
                    onClick={() =>
                      onSelectReason(selected ? undefined : item.reason)
                    }
                    className={cn(
                      'group relative flex w-full flex-col gap-1.5 overflow-hidden rounded-lg border px-3 py-2.5 text-left transition-colors focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none',
                      selected
                        ? 'border-status-warn bg-status-warn/10'
                        : 'border-border bg-background hover:bg-muted/50',
                    )}
                  >
                    <div className="flex items-center justify-between gap-2">
                      <span className="text-sm font-medium text-foreground">
                        {title}
                      </span>
                      <Badge
                        variant={selected ? 'default' : 'secondary'}
                        className="font-mono-literal text-xs tabular-nums"
                      >
                        {formatNumber(item.count)}
                      </Badge>
                    </div>
                    <div className="flex items-center justify-between gap-3">
                      <span
                        className="text-xs text-muted-foreground tabular-nums"
                        suppressHydrationWarning
                      >
                        {description}
                      </span>
                    </div>
                    <div
                      aria-hidden="true"
                      className="h-1 w-full overflow-hidden rounded-full bg-muted"
                    >
                      <div
                        className="h-full rounded-full bg-status-warn transition-all motion-reduce:transition-none"
                        style={{ width: `${String(sharePercent)}%` }}
                      />
                    </div>
                  </button>
                </li>
              );
            })}
          </ul>
        )}

        {applicationsAtLimit.length === 0 ? null : (
          <div className="flex flex-col gap-2 rounded-lg border border-destructive/30 bg-destructive/6 px-3 py-2.5">
            <div className="flex items-center justify-between gap-2">
              <span className="text-xs font-medium text-destructive">
                {m.live_application_limit()}
              </span>
              <Badge
                variant="destructive"
                className="font-mono-literal text-[11px] tabular-nums"
              >
                {m.live_limited_apps({ count: applicationsAtLimit.length })}
              </Badge>
            </div>
            <p className="text-xs text-muted-foreground">
              {m.live_limit_hint()}
            </p>
            <div className="flex flex-wrap gap-1.5">
              {applicationsAtLimit.map((app) => {
                const selected = selectedApplicationId === app.applicationId;
                return (
                  <Button
                    key={app.applicationId}
                    type="button"
                    size="xs"
                    variant={selected ? 'destructive' : 'outline'}
                    aria-pressed={selected}
                    onClick={() =>
                      onSelectApplication(
                        selected ? undefined : app.applicationId,
                      )
                    }
                  >
                    <span>{app.applicationName}</span>
                    <span className="font-mono-literal tabular-nums">
                      {app.activeRuns}/{app.maxActiveRuns}
                    </span>
                  </Button>
                );
              })}
            </div>
          </div>
        )}
      </CardContent>
    </Card>
  );
}
