import { m } from '@/paraglide/messages';
import type {
  ApplicationId,
  LiveHeldReason,
  LiveRun,
} from '@sezzlee/patina-contracts/admin';
import { Link } from '@tanstack/react-router';
import { ArrowUpRightIcon, XIcon } from 'lucide-react';
import {
  ProviderLogo,
  providerFamilyForModel,
} from '@/components/providers/provider-logo';
import { RunStatusBadge } from '@/components/run-status-badge';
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
import { formatAgeSeconds } from '@/lib/format';
import { formatCooldownOpensIn, heldReasonTitle } from './live-format';

export function LiveRunsTables({
  oldestQueuedRuns,
  longestRunningRuns,
  selectedApplicationId,
  selectedApplicationName,
  selectedReason,
  nowMs,
  onClearApplication,
  onClearReason,
  onClearAll,
}: {
  oldestQueuedRuns: readonly LiveRun[];
  longestRunningRuns: readonly LiveRun[];
  selectedApplicationId: ApplicationId | undefined;
  selectedApplicationName: string | undefined;
  selectedReason: LiveHeldReason | undefined;
  nowMs: number;
  onClearApplication: () => void;
  onClearReason: () => void;
  onClearAll: () => void;
}) {
  const hasFilters =
    selectedApplicationId !== undefined || selectedReason !== undefined;

  return (
    <section aria-label={m.live_runs()} className="flex flex-col gap-3">
      {hasFilters ? (
        <div className="flex flex-wrap items-center gap-2 rounded-lg border bg-muted/30 px-3 py-2 text-xs">
          <span className="font-medium text-muted-foreground">
            {m.live_filter()}
          </span>
          {selectedApplicationId === undefined ? null : (
            <Badge variant="secondary" className="gap-1 pr-1">
              <span>
                {m.common_app_label()}{' '}
                {selectedApplicationName ?? selectedApplicationId}
              </span>
              <button
                type="button"
                aria-label={m.live_remove_application()}
                onClick={onClearApplication}
                className="rounded-sm p-0.5 hover:bg-muted focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
              >
                <XIcon aria-hidden="true" className="size-3" />
              </button>
            </Badge>
          )}
          {selectedReason === undefined ? null : (
            <Badge variant="secondary" className="gap-1 pr-1">
              <span>
                {m.live_reason()} {heldReasonTitle(selectedReason)}
              </span>
              <button
                type="button"
                aria-label={m.live_remove_reason()}
                onClick={onClearReason}
                className="rounded-sm p-0.5 hover:bg-muted focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
              >
                <XIcon aria-hidden="true" className="size-3" />
              </button>
            </Badge>
          )}
          <Button
            type="button"
            variant="ghost"
            size="xs"
            onClick={onClearAll}
            className="ml-auto"
          >
            {m.common_clear_all()}
          </Button>
        </div>
      ) : null}

      <div className="grid items-start gap-5 xl:grid-cols-2">
        <LiveRunTableCard
          title={m.live_oldest()}
          description={m.live_oldest_help()}
          caption={m.live_oldest_table()}
          runs={oldestQueuedRuns}
          nowMs={nowMs}
          emptyMessage={
            hasFilters ? m.live_no_matching() : m.live_none_queued()
          }
          onClearFilters={hasFilters ? onClearAll : undefined}
        />

        <LiveRunTableCard
          title={m.live_longest()}
          description={m.live_longest_help()}
          caption={m.live_longest_table()}
          runs={longestRunningRuns}
          nowMs={nowMs}
          emptyMessage={
            selectedReason !== undefined
              ? m.live_running_hint()
              : hasFilters
                ? m.live_no_active_app()
                : m.live_no_active()
          }
          onClearFilters={
            selectedReason !== undefined
              ? onClearReason
              : hasFilters
                ? onClearAll
                : undefined
          }
          clearLabel={
            selectedReason !== undefined
              ? m.live_clear_reason()
              : m.common_clear_filter()
          }
        />
      </div>
    </section>
  );
}

function LiveRunTableCard({
  title,
  description,
  caption,
  runs,
  nowMs,
  emptyMessage,
  onClearFilters,
  clearLabel = m.common_clear_filter(),
}: {
  title: string;
  description: string;
  caption: string;
  runs: readonly LiveRun[];
  nowMs: number;
  emptyMessage: string;
  onClearFilters?: (() => void) | undefined;
  clearLabel?: string | undefined;
}) {
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">{title}</CardTitle>
        <CardDescription>{description}</CardDescription>
        <CardAction>
          <Badge
            variant="secondary"
            className="font-mono-literal text-[11px] tabular-nums"
          >
            {runs.length}
          </Badge>
        </CardAction>
      </CardHeader>
      <CardContent>
        {runs.length === 0 ? (
          <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-dashed bg-muted/20 px-3.5 py-3 text-sm text-muted-foreground">
            <span>{emptyMessage}</span>
            {onClearFilters === undefined ? null : (
              <Button
                type="button"
                variant="outline"
                size="xs"
                onClick={onClearFilters}
              >
                {clearLabel}
              </Button>
            )}
          </div>
        ) : (
          <Table>
            <TableCaption className="sr-only">{caption}</TableCaption>
            <TableHeader>
              <TableRow>
                <TableHead scope="col">{m.common_app_profile()}</TableHead>
                <TableHead scope="col">{m.common_model()}</TableHead>
                <TableHead scope="col">{m.common_status()}</TableHead>
                <TableHead scope="col" className="text-right">
                  {m.common_duration()}
                </TableHead>
                <TableHead scope="col">{m.live_hold_reason()}</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {runs.map((run) => {
                const family =
                  run.model === null
                    ? undefined
                    : providerFamilyForModel(run.model);
                const opensIn = formatCooldownOpensIn(run.heldUntil, nowMs);

                return (
                  <TableRow key={run.runId} className="group">
                    <TableCell>
                      <Link
                        to="/runs/$runId"
                        params={{ runId: run.runId }}
                        className="flex flex-col gap-0.5 rounded focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                      >
                        <span className="inline-flex items-center gap-1 font-medium text-foreground underline-offset-4 group-hover:underline">
                          <span className="max-w-36 truncate">
                            {run.applicationName}
                          </span>
                          <ArrowUpRightIcon
                            aria-hidden="true"
                            className="size-3 shrink-0 text-muted-foreground opacity-0 transition-opacity group-hover:opacity-100 motion-reduce:transition-none"
                          />
                        </span>
                        <span className="max-w-40 truncate font-mono-literal text-[11px] text-muted-foreground">
                          {run.profileId ?? m.live_gateway_step()}
                        </span>
                      </Link>
                    </TableCell>
                    <TableCell>
                      {run.model === null ? (
                        <span className="text-xs text-muted-foreground">—</span>
                      ) : (
                        <span className="inline-flex max-w-40 items-center gap-1.5 font-mono-literal text-xs">
                          {family === undefined ? null : (
                            <ProviderLogo
                              provider={family}
                              className="size-3.5 shrink-0"
                            />
                          )}
                          <span className="truncate">{run.model}</span>
                        </span>
                      )}
                    </TableCell>
                    <TableCell>
                      <RunStatusBadge status={run.status} />
                    </TableCell>
                    <TableCell className="text-right font-mono-literal text-xs tabular-nums">
                      {formatAgeSeconds(run.ageSeconds)}
                    </TableCell>
                    <TableCell>
                      {run.heldReason === null ? (
                        <span className="text-xs text-muted-foreground">—</span>
                      ) : (
                        <div className="flex flex-col gap-0.5">
                          <span className="text-xs font-medium text-status-warn">
                            {heldReasonTitle(run.heldReason)}
                          </span>
                          {opensIn === undefined ? null : (
                            <span
                              className="text-[11px] text-muted-foreground tabular-nums"
                              suppressHydrationWarning
                            >
                              {opensIn}
                            </span>
                          )}
                        </div>
                      )}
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
