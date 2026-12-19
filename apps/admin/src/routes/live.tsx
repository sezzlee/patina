import { m } from '@/paraglide/messages';
import {
  applicationIdSchema,
  zLiveHeldReason,
  type ApplicationId,
  type LiveHeldReason,
} from '@sezzlee/patina-contracts/admin';
import { noop, useQuery, useSuspenseQuery } from '@tanstack/react-query';
import { createFileRoute, useNavigate } from '@tanstack/react-router';
import {
  ActivityIcon,
  AlertTriangleIcon,
  PauseIcon,
  PlayIcon,
  RefreshCwIcon,
} from 'lucide-react';
import { useMemo, useState } from 'react';
import { z } from 'zod';
import { LiveView } from '@/components/live/live-view';
import { ApplicationsCard } from '@/components/live/applications-card';
import { SandboxCapacity } from '@/components/live/sandbox-capacity';
import { CapacitySection } from '@/components/live/capacity-section';
import { HeldReasonsCard } from '@/components/live/held-reasons-card';
import { formatLastUpdated } from '@/components/live/live-format';
import { LiveRunsTables } from '@/components/live/live-runs-tables';
import { LiveSummaryStrip } from '@/components/live/live-summary-strip';
import { PageBody, PageHeader } from '@/components/page-header';
import type { ProviderFamily } from '@/components/providers/provider-logo';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import {
  Empty,
  EmptyDescription,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from '@/components/ui/empty';
import { useDocumentVisible, useLiveNow } from '@/hooks/use-live-clock';
import { formatNumber, formatTimestampWithSeconds } from '@/lib/format';
import { cn } from '@/lib/utils';
import { liveSnapshotQuery, providerKeysQuery } from '@/queries';

const LIVE_REFRESH_MS = 2_500;

const liveSearchSchema = z.object({
  applicationId: applicationIdSchema.optional().catch(undefined),
  reason: zLiveHeldReason.optional().catch(undefined),
});

export const Route = createFileRoute('/live')({
  head: () => ({ meta: [{ title: m.nav_live() }] }),
  validateSearch: liveSearchSchema,
  loaderDeps: ({ search }) => search,
  loader: async ({ context: { queryClient }, deps }) => {
    await queryClient.query({
      ...liveSnapshotQuery(deps),
      staleTime: 'static',
    });
    void queryClient
      .query({ ...providerKeysQuery, staleTime: 'static' })
      .catch(noop);
  },
  component: LivePage,
});

function lastFiveMinutesSummary(
  succeeded: number,
  failed: number,
  cancelled: number,
): string {
  const total = succeeded + failed + cancelled;
  if (total === 0) {
    return m.live_no_finished();
  }
  const parts: string[] = [];
  if (succeeded > 0) {
    parts.push(m.live_succeeded({ count: formatNumber(succeeded) }));
  }
  if (failed > 0) {
    parts.push(m.live_failed({ count: formatNumber(failed) }));
  }
  if (cancelled > 0) {
    parts.push(m.live_canceled({ count: formatNumber(cancelled) }));
  }
  return m.live_recent({ summary: parts.join(', ') });
}

function LivePage() {
  const search = Route.useSearch();
  const navigate = useNavigate({ from: Route.fullPath });
  const isVisible = useDocumentVisible();
  const [paused, setPaused] = useState(false);

  const liveQuery = useSuspenseQuery({
    ...liveSnapshotQuery(search),
    refetchInterval: paused ? false : LIVE_REFRESH_MS,
    refetchIntervalInBackground: false,
    retry: false,
  });

  const providerKeys = useQuery(providerKeysQuery);

  const nowMs = useLiveNow(isVisible);
  const snapshot = liveQuery.data;
  const refreshFailed = liveQuery.isError;
  const isPolling = isVisible && !paused;

  const lastUpdatedMs =
    liveQuery.dataUpdatedAt > 0
      ? liveQuery.dataUpdatedAt
      : Date.parse(snapshot.snapshotAt);

  const apiKeyProviderByName = useMemo(() => {
    const map = new Map<string, ProviderFamily>();
    if (providerKeys.data?.kind === 'available') {
      for (const key of providerKeys.data.keys) {
        map.set(key.name, key.provider);
      }
    }
    return map;
  }, [providerKeys.data]);

  const applicationsAtLimit = useMemo(
    () => snapshot.applications.filter((app) => app.atActiveRunLimit),
    [snapshot.applications],
  );

  const selectedApplicationName = useMemo(() => {
    if (search.applicationId === undefined) return undefined;
    return snapshot.applications.find(
      (app) => app.applicationId === search.applicationId,
    )?.applicationName;
  }, [snapshot.applications, search.applicationId]);

  function setApplicationFilter(applicationId: ApplicationId | undefined) {
    void navigate({
      search: (previous) => ({ ...previous, applicationId }),
      replace: true,
    });
  }

  function setReasonFilter(reason: LiveHeldReason | undefined) {
    void navigate({
      search: (previous) => ({ ...previous, reason }),
      replace: true,
    });
  }

  function clearAllFilters() {
    void navigate({
      search: {},
      replace: true,
    });
  }

  const isQuiet =
    snapshot.totals.running === 0 &&
    snapshot.totals.queued === 0 &&
    snapshot.totals.held === 0;
  const { finishedLastFiveMinutes: finished } = snapshot.totals;

  return (
    <>
      <PageHeader
        title={m.nav_live()}
        description={m.live_description()}
        actions={
          <div className="flex flex-wrap items-center gap-2">
            <div
              className={cn(
                'inline-flex h-8 items-center gap-2 rounded-lg border px-2.5 text-xs',
                refreshFailed
                  ? 'border-status-warn/40 bg-status-warn/10 text-status-warn'
                  : 'bg-card text-muted-foreground',
              )}
              aria-live="polite"
            >
              <span
                aria-hidden="true"
                className={cn(
                  'size-2 shrink-0 rounded-full',
                  refreshFailed
                    ? 'bg-status-warn'
                    : isPolling
                      ? 'animate-pulse bg-status-live motion-reduce:animate-none'
                      : 'bg-muted-foreground/50',
                )}
              />
              <span className="tabular-nums" suppressHydrationWarning>
                {paused ? m.live_paused() : ''}
                {formatLastUpdated(lastUpdatedMs, nowMs)}
              </span>
            </div>

            <Button
              type="button"
              variant="outline"
              size="sm"
              aria-pressed={paused}
              onClick={() => setPaused((value) => !value)}
            >
              {paused ? (
                <>
                  <PlayIcon data-icon="inline-start" />
                  {m.live_resume()}
                </>
              ) : (
                <>
                  <PauseIcon data-icon="inline-start" />
                  {m.live_pause()}
                </>
              )}
            </Button>

            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={liveQuery.isFetching}
              onClick={() => void liveQuery.refetch()}
            >
              <RefreshCwIcon
                data-icon="inline-start"
                className={
                  liveQuery.isFetching
                    ? 'animate-spin motion-reduce:animate-none'
                    : undefined
                }
              />
              {m.common_refresh()}
            </Button>
          </div>
        }
      />

      <PageBody>
        <LiveView
          onCapacity={() => {
            if (isPolling) void liveQuery.refetch({ cancelRefetch: false });
          }}
        />
        {refreshFailed ? (
          <Alert
            variant="destructive"
            className="border-status-warn/50 bg-status-warn/10 text-foreground [&>svg]:text-status-warn"
          >
            <AlertTriangleIcon />
            <AlertTitle>{m.live_refresh_failed()}</AlertTitle>
            <AlertDescription className="flex flex-wrap items-center justify-between gap-2">
              <span className="tabular-nums" suppressHydrationWarning>
                {liveQuery.error instanceof Error
                  ? liveQuery.error.message
                  : m.common_unreachable()}{' '}
                {m.live_last_success()}{' '}
                {formatTimestampWithSeconds(snapshot.snapshotAt)}.
              </span>
              <Button
                type="button"
                variant="outline"
                size="xs"
                disabled={liveQuery.isFetching}
                onClick={() => void liveQuery.refetch()}
              >
                {m.common_retry()}
              </Button>
            </AlertDescription>
          </Alert>
        ) : null}

        <LiveSummaryStrip totals={snapshot.totals} />

        {isQuiet ? (
          <Empty className="rounded-xl border border-dashed bg-card py-8">
            <EmptyHeader>
              <EmptyMedia variant="icon">
                <ActivityIcon />
              </EmptyMedia>
              <EmptyTitle>{m.live_no_active_title()}</EmptyTitle>
              <EmptyDescription className="tabular-nums">
                {lastFiveMinutesSummary(
                  finished.succeeded,
                  finished.failed,
                  finished.cancelled,
                )}
              </EmptyDescription>
            </EmptyHeader>
          </Empty>
        ) : null}

        <div className="grid items-start gap-5 xl:grid-cols-12">
          <div className="xl:col-span-5">
            <HeldReasonsCard
              heldReasons={snapshot.totals.heldReasons}
              applicationsAtLimit={applicationsAtLimit}
              selectedReason={search.reason}
              selectedApplicationId={search.applicationId}
              nowMs={nowMs}
              onSelectReason={setReasonFilter}
              onSelectApplication={setApplicationFilter}
            />
          </div>
          <div className="xl:col-span-7">
            <ApplicationsCard
              applications={snapshot.applications}
              selectedApplicationId={search.applicationId}
              onSelectApplication={setApplicationFilter}
            />
          </div>
        </div>

        <LiveRunsTables
          oldestQueuedRuns={snapshot.oldestQueuedRuns}
          longestRunningRuns={snapshot.longestRunningRuns}
          selectedApplicationId={search.applicationId}
          selectedApplicationName={selectedApplicationName}
          selectedReason={search.reason}
          nowMs={nowMs}
          onClearApplication={() => setApplicationFilter(undefined)}
          onClearReason={() => setReasonFilter(undefined)}
          onClearAll={clearAllFilters}
        />

        <SandboxCapacity snapshot={snapshot} />
        <CapacitySection
          workers={snapshot.workers}
          providerLimitScopes={snapshot.providerLimitScopes}
          apiKeyProviderByName={apiKeyProviderByName}
          nowMs={nowMs}
        />
      </PageBody>
    </>
  );
}
