import { m } from '@/paraglide/messages';
import type {
  ApplicationId,
  LiveApplication,
} from '@sezzlee/patina-contracts/admin';
import { FilterXIcon } from 'lucide-react';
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
import {
  Table,
  TableBody,
  TableCaption,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { formatAgeSeconds, formatNumber } from '@/lib/format';
import { cn } from '@/lib/utils';
import { CapacityBar } from './capacity-bar';
import { capacityTone } from './live-format';

export function ApplicationsCard({
  applications,
  selectedApplicationId,
  onSelectApplication,
}: {
  applications: readonly LiveApplication[];
  selectedApplicationId: ApplicationId | undefined;
  onSelectApplication: (applicationId: ApplicationId | undefined) => void;
}) {
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">{m.applications_title()}</CardTitle>
        <CardDescription>{m.live_apps_hint()}</CardDescription>
        {selectedApplicationId === undefined ? null : (
          <CardAction>
            <Button
              type="button"
              variant="ghost"
              size="xs"
              onClick={() => onSelectApplication(undefined)}
            >
              <FilterXIcon data-icon="inline-start" />
              {m.common_clear()}
            </Button>
          </CardAction>
        )}
      </CardHeader>
      <CardContent>
        {applications.length === 0 ? (
          <p className="py-4 text-sm text-muted-foreground">
            {m.live_apps_empty()}
          </p>
        ) : (
          <Table>
            <TableCaption className="sr-only">
              {m.live_apps_table()}
            </TableCaption>
            <TableHeader>
              <TableRow>
                <TableHead scope="col">{m.common_application()}</TableHead>
                <TableHead scope="col" className="text-right">
                  {m.status_running()}
                </TableHead>
                <TableHead scope="col" className="text-right">
                  {m.status_queued()}
                </TableHead>
                <TableHead scope="col" className="text-right">
                  {m.status_held()}
                </TableHead>
                <TableHead scope="col">{m.live_active_limit()}</TableHead>
                <TableHead scope="col">{m.live_queue_limit()}</TableHead>
                <TableHead scope="col" className="text-right">
                  {m.live_oldest_wait()}
                </TableHead>
                <TableHead scope="col" className="text-right">
                  {m.live_wait_percentiles()}
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {applications.map((app) => {
                const selected = selectedApplicationId === app.applicationId;
                const tone = capacityTone(
                  app.activeRuns,
                  app.maxActiveRuns,
                  app.atActiveRunLimit,
                );
                const queueTone = capacityTone(
                  app.waitingRuns,
                  app.maxQueuedRuns,
                  app.atQueueLimit,
                );
                const toggle = () =>
                  onSelectApplication(selected ? undefined : app.applicationId);

                return (
                  <TableRow
                    key={app.applicationId}
                    data-state={selected ? 'selected' : undefined}
                    className="cursor-pointer"
                    onClick={toggle}
                  >
                    <TableCell>
                      <div className="flex items-center gap-2">
                        <button
                          type="button"
                          aria-pressed={selected}
                          onClick={(event) => {
                            event.stopPropagation();
                            toggle();
                          }}
                          className={cn(
                            'rounded text-left font-medium underline-offset-4 hover:underline focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none',
                            selected && 'text-primary underline',
                          )}
                        >
                          {app.applicationName}
                        </button>
                        {app.atActiveRunLimit ? (
                          <Badge
                            variant="destructive"
                            className="h-4 px-1.5 text-[10px]"
                          >
                            {m.live_at_limit()}
                          </Badge>
                        ) : null}
                      </div>
                    </TableCell>
                    <TableCell className="text-right font-mono-literal text-xs tabular-nums">
                      <span
                        className={
                          app.running > 0
                            ? 'font-medium text-foreground'
                            : 'text-muted-foreground'
                        }
                      >
                        {formatNumber(app.running)}
                      </span>
                    </TableCell>
                    <TableCell className="text-right font-mono-literal text-xs tabular-nums">
                      <span
                        className={
                          app.queued > 0
                            ? 'font-medium text-foreground'
                            : 'text-muted-foreground'
                        }
                      >
                        {formatNumber(app.queued)}
                      </span>
                    </TableCell>
                    <TableCell className="text-right font-mono-literal text-xs tabular-nums">
                      <span
                        className={
                          app.held > 0
                            ? 'font-medium text-status-warn'
                            : 'text-muted-foreground'
                        }
                      >
                        {formatNumber(app.held)}
                      </span>
                    </TableCell>
                    <TableCell>
                      <div className="flex min-w-28 items-center gap-2">
                        <CapacityBar
                          used={app.activeRuns}
                          limit={app.maxActiveRuns}
                          atLimit={app.atActiveRunLimit}
                          label={m.live_active_capacity({
                            name: app.applicationName,
                            active: String(app.activeRuns),
                            max: String(app.maxActiveRuns),
                          })}
                          className="w-16 shrink-0"
                        />
                        <span
                          className={cn(
                            'font-mono-literal text-xs tabular-nums',
                            tone === 'full'
                              ? 'font-medium text-destructive'
                              : tone === 'warn'
                                ? 'font-medium text-status-warn'
                                : 'text-muted-foreground',
                          )}
                        >
                          {app.activeRuns}/{app.maxActiveRuns}
                        </span>
                      </div>
                    </TableCell>
                    <TableCell>
                      <div className="flex min-w-28 items-center gap-2">
                        <CapacityBar
                          used={app.waitingRuns}
                          limit={app.maxQueuedRuns}
                          atLimit={app.atQueueLimit}
                          label={m.live_queue_capacity({
                            name: app.applicationName,
                            waiting: String(app.waitingRuns),
                            max: String(app.maxQueuedRuns),
                          })}
                          className="w-16 shrink-0"
                        />
                        <span
                          className={cn(
                            'font-mono-literal text-xs tabular-nums',
                            queueTone === 'full'
                              ? 'font-medium text-destructive'
                              : queueTone === 'warn'
                                ? 'font-medium text-status-warn'
                                : 'text-muted-foreground',
                          )}
                        >
                          {app.waitingRuns}/{app.maxQueuedRuns}
                        </span>
                      </div>
                    </TableCell>
                    <TableCell className="text-right font-mono-literal text-xs text-muted-foreground tabular-nums">
                      {app.oldestQueuedAgeSeconds === null
                        ? '—'
                        : formatAgeSeconds(app.oldestQueuedAgeSeconds)}
                    </TableCell>
                    <TableCell
                      className="text-right font-mono-literal text-xs text-muted-foreground tabular-nums"
                      title={m.live_wait_window({
                        count: String(app.queueWait.startedRuns),
                      })}
                    >
                      {app.queueWait.p50Seconds === null ||
                      app.queueWait.p95Seconds === null
                        ? '—'
                        : `${formatAgeSeconds(app.queueWait.p50Seconds)} / ${formatAgeSeconds(app.queueWait.p95Seconds)}`}
                    </TableCell>
                  </TableRow>
                );
              })}
            </TableBody>
          </Table>
        )}
      </CardContent>
    </Card>
  );
}
