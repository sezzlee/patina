import { m } from '@/paraglide/messages';
import type { CostReportQuery, RunId } from '@sezzlee/patina-contracts/admin';
import { useQuery } from '@tanstack/react-query';
import { Link } from '@tanstack/react-router';
import { ArrowUpRightIcon } from 'lucide-react';
import { topCostRunsQuery } from '@/components/costs/cost-queries';
import { ProviderLogo } from '@/components/providers/provider-logo';
import { RunStatusBadge } from '@/components/run-status-badge';
import { Button } from '@/components/ui/button';
import {
  Card,
  CardAction,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card';
import { Skeleton } from '@/components/ui/skeleton';
import { formatTimestamp, formatUsdPrecise, shortId } from '@/lib/format';

export function ExpensiveRunsCard({
  filter,
  applications,
  onSelectRun,
}: {
  filter: CostReportQuery;
  applications: ReadonlyMap<string, string>;
  onSelectRun: (runId: RunId) => void;
}) {
  const query = useQuery(topCostRunsQuery(filter));
  const pricedRuns = query.data?.runs ?? [];
  const showRunsLink =
    filter.provider === undefined &&
    filter.credentialId === undefined &&
    filter.tenantId === undefined &&
    filter.feature === undefined &&
    filter.service === undefined;

  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">{m.costs_expensive()}</CardTitle>
        <CardDescription>{m.costs_expensive_description()}</CardDescription>
        {showRunsLink && (
          <CardAction>
            <Button variant="ghost" size="xs" asChild>
              <Link
                to="/runs"
                search={{
                  applicationId: filter.applicationId,
                  model: filter.model,
                  createdFrom: `${filter.from}T00:00:00Z`,
                  createdTo: `${filter.to}T00:00:00Z`,
                }}
              >
                {m.costs_created()}
                <ArrowUpRightIcon data-icon="inline-end" />
              </Link>
            </Button>
          </CardAction>
        )}
      </CardHeader>
      <CardContent>
        {filter.service !== undefined ? (
          <p className="rounded-lg border border-dashed px-3 py-6 text-center text-xs text-muted-foreground">
            {m.costs_service_filter_hint()}
          </p>
        ) : query.isPending ? (
          <div className="flex flex-col gap-2">
            <Skeleton className="h-11 w-full" />
            <Skeleton className="h-11 w-full" />
            <Skeleton className="h-11 w-full" />
            <Skeleton className="h-11 w-full" />
          </div>
        ) : query.isError ? (
          <p className="rounded-lg border border-dashed px-3 py-6 text-center text-xs text-muted-foreground">
            {m.costs_runs_failed()}
          </p>
        ) : pricedRuns.length === 0 ? (
          <p className="rounded-lg border border-dashed px-3 py-6 text-center text-xs text-muted-foreground">
            {m.costs_no_runs()}
          </p>
        ) : (
          <ul className="divide-y rounded-lg border">
            {pricedRuns.map((run) => (
              <li key={run.id}>
                <button
                  type="button"
                  onClick={() => onSelectRun(run.id)}
                  className="flex w-full items-center justify-between gap-3 px-3 py-2.5 text-left transition-colors outline-none hover:bg-muted/50 focus-visible:ring-2 focus-visible:ring-ring"
                >
                  <div className="flex min-w-0 flex-1 flex-col gap-1">
                    <div className="flex flex-wrap items-center gap-1.5">
                      <span className="truncate text-xs font-medium">
                        {applications.get(run.applicationId) ??
                          run.applicationId}
                      </span>
                      <span className="font-mono-literal text-[11px] text-muted-foreground">
                        {shortId(run.id)}
                      </span>
                      <RunStatusBadge status={run.status} />
                    </div>
                    <div className="flex flex-wrap items-center gap-x-2 gap-y-0.5 text-[11px] text-muted-foreground tabular-nums">
                      <ProviderLogo
                        provider={run.provider}
                        className="size-3.5"
                      />
                      <span className="max-w-44 truncate font-mono-literal">
                        {run.model}
                      </span>
                      <time dateTime={run.createdAt}>
                        {formatTimestamp(run.createdAt)}
                      </time>
                    </div>
                  </div>
                  <span className="shrink-0 font-mono-literal text-sm font-semibold tabular-nums">
                    {formatUsdPrecise(run.costUsd)}
                  </span>
                </button>
              </li>
            ))}
          </ul>
        )}
      </CardContent>
    </Card>
  );
}
