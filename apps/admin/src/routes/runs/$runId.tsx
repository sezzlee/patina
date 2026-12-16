import { m } from '@/paraglide/messages';
import {
  runIdSchema,
  type AdminRunAttempt,
  type AdminRunAttemptOutcome,
  type AdminRunDetail,
  type RunId,
} from '@sezzlee/patina-contracts/admin';
import {
  useQuery,
  useQueryClient,
  useSuspenseQuery,
} from '@tanstack/react-query';
import { Link, createFileRoute, notFound } from '@tanstack/react-router';
import { useServerFn } from '@tanstack/react-start';
import {
  AlertTriangleIcon,
  ArrowLeftIcon,
  BanIcon,
  CheckCircle2Icon,
  CircleAlertIcon,
  ClockIcon,
  LoaderCircleIcon,
  RefreshCwIcon,
  ShieldAlertIcon,
  XCircleIcon,
  type LucideIcon,
} from 'lucide-react';
import { useCallback, useMemo, useState } from 'react';
import { CopyButton } from '@/components/copy-button';
import { runCostQuery } from '@/components/costs/cost-queries';
import { PageBody, PageHeader } from '@/components/page-header';
import { RunStatusBadge } from '@/components/run-status-badge';
import { CancelRunButton } from '@/components/runs/cancel-run-button';
import {
  RunCostQuerySection,
  RunUsageSection,
  computeElapsedMs,
  summarizeRunTotal,
} from '@/components/runs/run-cost-section';
import {
  computeEventsPagination,
  highestContiguousSeq,
  isStreamableRunStatus,
  mergeEvents,
} from '@/components/runs/run-event-sync';
import { RunPayloadPanels } from '@/components/runs/run-payload-panels';
import {
  RunTimelineView,
  StreamStateBadge,
} from '@/components/runs/run-timeline-view';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import {
  Breadcrumb,
  BreadcrumbItem,
  BreadcrumbLink,
  BreadcrumbList,
  BreadcrumbPage,
  BreadcrumbSeparator,
} from '@/components/ui/breadcrumb';
import { Button } from '@/components/ui/button';
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card';
import {
  Empty,
  EmptyContent,
  EmptyDescription,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from '@/components/ui/empty';
import { Separator } from '@/components/ui/separator';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from '@/components/ui/tooltip';
import { listRunEvents } from '@/functions/runs.functions';
import { useDocumentVisible, useLiveNow } from '@/hooks/use-live-clock';
import { useRunDetailSync } from '@/hooks/use-run-detail-sync';
import {
  useRunEventStream,
  type StreamConnectionState,
} from '@/hooks/use-run-event-stream';
import {
  formatElapsedMs,
  formatRelativeTime,
  formatTimestampWithSeconds,
  formatTokens,
  formatUsdTotal,
  shortId,
} from '@/lib/format';
import { runDetailQuery, runEventsInitialQuery } from '@/queries';

export const Route = createFileRoute('/runs/$runId')({
  loader: async ({ context, params }) => {
    const parsed = runIdSchema.safeParse(params.runId);
    if (!parsed.success) {
      throw notFound();
    }
    const runId = parsed.data;
    await Promise.all([
      context.queryClient.query({
        ...runDetailQuery(runId),
        staleTime: 'static',
      }),
      context.queryClient.query({
        ...runEventsInitialQuery(runId),
        staleTime: 'static',
      }),
      context.queryClient
        .query({
          ...runCostQuery(runId),
          staleTime: 'static',
        })
        .catch(() => undefined),
    ]);
  },
  notFoundComponent: RunNotFound,
  component: RunDetailRoute,
});

function RunNotFound() {
  const { runId } = Route.useParams();
  return (
    <Empty>
      <EmptyHeader>
        <EmptyMedia variant="icon">
          <CircleAlertIcon />
        </EmptyMedia>
        <EmptyTitle>{m.runs_not_found()}</EmptyTitle>
        <EmptyDescription>
          <span className="font-mono">{runId}</span>{' '}
          {m.runs_missing_description()}
        </EmptyDescription>
      </EmptyHeader>
      <EmptyContent>
        <Button variant="outline" asChild>
          <Link to="/runs">
            <ArrowLeftIcon data-icon="inline-start" />
            {m.runs_back()}
          </Link>
        </Button>
      </EmptyContent>
    </Empty>
  );
}

function RunDetailRoute() {
  const { runId } = Route.useParams();
  return <RunDetailView key={runId} runId={runId} />;
}

function RunDetailView({ runId }: { runId: RunId }) {
  const queryClient = useQueryClient();
  const isVisible = useDocumentVisible();
  const fetchEventsPage = useServerFn(listRunEvents);

  const detailQuery = useSuspenseQuery({
    ...runDetailQuery(runId),
    retry: false,
  });
  const run = detailQuery.data;
  const { isFetching, refetch: refetchDetailQuery } = detailQuery;
  const { data: initialEventsLookup } = useSuspenseQuery(
    runEventsInitialQuery(runId),
  );

  const initialEvents = useMemo(
    () =>
      initialEventsLookup.kind === 'ok' ? initialEventsLookup.page.events : [],
    [initialEventsLookup],
  );
  const initialExpired =
    initialEventsLookup.kind === 'cursor_expired'
      ? initialEventsLookup.message
      : null;

  const refetchDetail = useCallback(async () => {
    const result = await refetchDetailQuery({ cancelRefetch: false });
    return { data: result.data, isError: result.isError };
  }, [refetchDetailQuery]);

  const invalidateSideQueries = useCallback(() => {
    void queryClient.invalidateQueries({ queryKey: ['run-cost', runId] });
    void queryClient.invalidateQueries({
      predicate: (query) =>
        query.queryKey[0] === 'runs' &&
        query.queryKey[1] !== 'detail' &&
        query.queryKey[1] !== 'events',
    });
  }, [queryClient, runId]);

  const refreshRun = useCallback(() => {
    void queryClient.invalidateQueries({ queryKey: ['runs', 'detail', runId] });
    invalidateSideQueries();
  }, [queryClient, runId, invalidateSideQueries]);

  const handleUnexpectedStreamClose = useCallback(() => {
    void refetchDetail();
  }, [refetchDetail]);

  const { events, connection, syncState, appendEvents, retry } =
    useRunEventStream({
      runId,
      runStatus: run.status,
      runLastEventSeq: run.lastEventSeq,
      initialEvents,
      initialExpired,
      onStreamClosed: handleUnexpectedStreamClose,
    });

  useRunDetailSync({
    runId,
    events,
    syncState,
    isVisible,
    refetchDetail,
    onReconciled: invalidateSideQueries,
  });

  const costQuery = useQuery({
    ...runCostQuery(runId),
    refetchInterval: isVisible && syncState.isActive ? 5_000 : false,
    refetchIntervalInBackground: false,
  });

  const nowMs = useLiveNow(isVisible && syncState.isActive);

  const [loadedNextAfter, setLoadedNextAfter] = useState<
    number | null | undefined
  >(undefined);
  const [exhaustedAt, setExhaustedAt] = useState<{
    after: number;
    lastEventSeq: number;
  } | null>(null);
  const [loadMoreExpiredMessage, setLoadMoreExpiredMessage] = useState<
    string | null
  >(null);
  const [loadingMore, setLoadingMore] = useState(false);

  const effectiveConnection: StreamConnectionState =
    loadMoreExpiredMessage !== null
      ? { kind: 'cursor_expired', message: loadMoreExpiredMessage }
      : connection;

  const initialNextAfter =
    initialEventsLookup.kind === 'ok'
      ? initialEventsLookup.page.nextAfter
      : null;
  const knownNextAfter =
    loadedNextAfter === undefined ? initialNextAfter : loadedNextAfter;

  const pagination = useMemo(
    () =>
      computeEventsPagination({
        events,
        runLastEventSeq: run.lastEventSeq,
        eventsPurged: run.eventsPurged,
        isActive: syncState.isActive,
        cursorExpired: effectiveConnection.kind === 'cursor_expired',
        knownNextAfter,
        exhaustedAt,
      }),
    [
      events,
      run.lastEventSeq,
      run.eventsPurged,
      syncState.isActive,
      effectiveConnection.kind,
      knownNextAfter,
      exhaustedAt,
    ],
  );

  async function handleLoadMore() {
    if (!pagination.hasMorePages || loadingMore) return;
    const after = pagination.nextAfter;
    setLoadingMore(true);
    try {
      const result = await fetchEventsPage({
        data: { runId, after, limit: 100 },
      });
      if (result.kind === 'ok') {
        appendEvents(result.page.events);
        setLoadedNextAfter(result.page.nextAfter);
        const nextContiguous = highestContiguousSeq(
          mergeEvents(events, result.page.events),
        );
        if (result.page.nextAfter === null && nextContiguous <= after) {
          setExhaustedAt({ after, lastEventSeq: run.lastEventSeq });
        }
      } else {
        setLoadMoreExpiredMessage(result.message);
      }
    } finally {
      setLoadingMore(false);
    }
  }

  const queueWaitDisplay = computeQueueWaitDisplay(run, nowMs);
  const durationDisplay = computeDurationDisplay(run, nowMs);
  const costDisplay = computeCostSummary(run, costQuery.data);

  return (
    <>
      <PageHeader
        title={
          <div className="flex flex-col gap-2">
            <Breadcrumb>
              <BreadcrumbList>
                <BreadcrumbItem>
                  <BreadcrumbLink asChild>
                    <Link to="/runs">{m.common_runs()}</Link>
                  </BreadcrumbLink>
                </BreadcrumbItem>
                <BreadcrumbSeparator />
                <BreadcrumbItem>
                  <BreadcrumbPage className="font-mono">
                    {shortId(run.id)}
                  </BreadcrumbPage>
                </BreadcrumbItem>
              </BreadcrumbList>
            </Breadcrumb>
            <div className="flex flex-wrap items-center gap-2">
              <Tooltip>
                <TooltipTrigger asChild>
                  <span className="font-mono">{shortId(run.id)}</span>
                </TooltipTrigger>
                <TooltipContent>
                  <span className="font-mono">{run.id}</span>
                </TooltipContent>
              </Tooltip>
              <CopyButton
                value={run.id}
                label={m.runs_copy_full()}
                size="icon-xs"
              />
              <RunStatusBadge status={run.status} />
              {syncState.isActive ||
              effectiveConnection.kind === 'cursor_expired' ? (
                <StreamStateBadge
                  connection={effectiveConnection}
                  onRetry={retry}
                />
              ) : null}
            </div>
          </div>
        }
        description={
          <span className="flex flex-wrap items-center gap-x-2 gap-y-1">
            <Link
              to="/applications/$applicationId"
              params={{ applicationId: run.applicationId }}
              className="font-medium text-foreground underline-offset-4 hover:underline"
            >
              {run.applicationName}
            </Link>
            <span aria-hidden="true">/</span>
            <span className="font-mono">
              {run.profileId} r{run.profileRevision}
            </span>
            <span aria-hidden="true">/</span>
            <span className="font-mono">{run.model ?? 'bilinmiyor'}</span>
            <span aria-hidden="true">·</span>
            <time dateTime={run.createdAt} suppressHydrationWarning>
              {formatRelativeTime(run.createdAt, nowMs)}
            </time>
          </span>
        }
        actions={
          <div className="flex flex-wrap items-center gap-2">
            {syncState.isTerminal ? null : <CancelRunButton run={run} />}
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={isFetching}
              onClick={refreshRun}
            >
              <RefreshCwIcon
                data-icon="inline-start"
                className={isFetching ? 'animate-spin' : undefined}
              />
              {m.common_refresh()}
            </Button>
          </div>
        }
      />

      <PageBody>
        <RunAlertsBanner run={run} />

        <RunSummaryStrip
          run={run}
          queueWaitDisplay={queueWaitDisplay}
          durationDisplay={durationDisplay}
          costDisplay={costDisplay}
        />

        <div className="grid items-start gap-6 xl:grid-cols-[minmax(0,1.4fr)_minmax(360px,1fr)]">
          <div className="flex min-w-0 flex-col gap-6">
            <RunTimelineView
              run={run}
              events={events}
              connection={effectiveConnection}
              nowMs={nowMs}
              hasMorePages={pagination.hasMorePages}
              loadingMore={loadingMore}
              onLoadMore={() => void handleLoadMore()}
              onRetryStream={retry}
            />
            <AttemptsCard attempts={run.attempts} nowMs={nowMs} />
          </div>

          <div className="flex min-w-0 flex-col gap-6">
            <RunPayloadPanels run={run} />

            <Card>
              <CardContent className="flex flex-col gap-5 pt-6">
                <RunCostQuerySection
                  runId={run.id}
                  live={isVisible && syncState.isActive}
                  nowMs={nowMs}
                />
                <Separator />
                <RunUsageSection run={run} />
              </CardContent>
            </Card>
          </div>
        </div>
      </PageBody>
    </>
  );
}

function computeQueueWaitDisplay(
  run: AdminRunDetail,
  nowMs: number,
): { primary: string; secondary?: string | undefined } {
  if (run.startedAt !== null) {
    const ms = Math.max(
      0,
      new Date(run.startedAt).getTime() - new Date(run.createdAt).getTime(),
    );
    return { primary: formatElapsedMs(ms) };
  }
  if (run.status === 'queued') {
    const ms = Math.max(0, nowMs - new Date(run.createdAt).getTime());
    return { primary: formatElapsedMs(ms), secondary: 'kuyrukta' };
  }
  return { primary: 'bilinmiyor', secondary: m.runs_not_started() };
}

function computeDurationDisplay(
  run: AdminRunDetail,
  nowMs: number,
): { primary: string; secondary?: string | undefined } {
  const active = isStreamableRunStatus(run.status);
  if (active) {
    const base = run.startedAt ?? run.createdAt;
    const ms = Math.max(0, nowMs - new Date(base).getTime());
    return {
      primary: formatElapsedMs(ms),
      secondary: run.startedAt === null ? m.runs_in_queue() : m.runs_live(),
    };
  }
  if (run.durationMs !== null) {
    return { primary: formatElapsedMs(run.durationMs) };
  }
  if (run.finishedAt !== null) {
    const base = run.startedAt ?? run.createdAt;
    const ms = Math.max(
      0,
      new Date(run.finishedAt).getTime() - new Date(base).getTime(),
    );
    return { primary: formatElapsedMs(ms) };
  }
  return { primary: 'bilinmiyor' };
}

function computeCostSummary(
  run: AdminRunDetail,
  costLookup:
    | {
        kind: 'found';
        report: { totals: Parameters<typeof summarizeRunTotal>[0] };
      }
    | { kind: 'not_found' }
    | undefined,
): { primary: string; secondary?: string | undefined } {
  if (costLookup?.kind === 'found') {
    return summarizeRunTotal(costLookup.report.totals);
  }
  if (run.totalCostUsd !== null) {
    return { primary: formatUsdTotal(run.totalCostUsd) };
  }
  return { primary: 'bilinmiyor' };
}

function RunAlertsBanner({ run }: { run: AdminRunDetail }) {
  const hasAny =
    run.failureCode !== null ||
    run.failureMessage !== null ||
    run.attention !== null ||
    run.pendingInputs.length > 0 ||
    run.cancelRequestedAt !== null;
  if (!hasAny) return null;

  return (
    <div className="flex flex-col gap-2.5">
      {run.failureCode !== null || run.failureMessage !== null ? (
        <Alert variant="destructive">
          <CircleAlertIcon />
          <AlertTitle className="flex flex-wrap items-center gap-2">
            <span>{m.runs_failed()}</span>
            {run.failureCode === null ? null : (
              <Badge variant="destructive" className="font-mono">
                {run.failureCode}
              </Badge>
            )}
          </AlertTitle>
          <AlertDescription className="mt-1 font-mono text-xs leading-relaxed whitespace-pre-wrap break-words">
            {run.failureMessage ?? m.runs_no_error()}
          </AlertDescription>
        </Alert>
      ) : null}

      {run.attention === null ? null : (
        <Alert variant="destructive">
          <AlertTriangleIcon />
          <AlertTitle className="flex flex-wrap items-center gap-2">
            <span>{m.runs_attention()}</span>
            <Badge variant="destructive" className="font-mono">
              {run.attention}
            </Badge>
          </AlertTitle>
          <AlertDescription>
            {run.attentionAt === null
              ? m.runs_no_retry()
              : m.runs_attention_since({
                  time: formatTimestampWithSeconds(run.attentionAt),
                })}
          </AlertDescription>
        </Alert>
      )}

      {run.pendingInputs.map((input) => (
        <Alert key={input.inputId}>
          <ShieldAlertIcon />
          <AlertTitle>
            {m.runs_input()} · {input.source} · {input.kind}
          </AlertTitle>
          <AlertDescription className="font-mono text-xs">
            {input.inputId} · {m.timeline_expires()}{' '}
            {formatTimestampWithSeconds(input.expiresAt)}
          </AlertDescription>
        </Alert>
      ))}

      {run.cancelRequestedAt === null ? null : (
        <Alert>
          <ClockIcon />
          <AlertTitle>{m.runs_cancel_pending()}</AlertTitle>
          <AlertDescription className="tabular-nums">
            {formatTimestampWithSeconds(run.cancelRequestedAt)}
          </AlertDescription>
        </Alert>
      )}
    </div>
  );
}

function RunSummaryStrip({
  run,
  queueWaitDisplay,
  durationDisplay,
  costDisplay,
}: {
  run: AdminRunDetail;
  queueWaitDisplay: { primary: string; secondary?: string | undefined };
  durationDisplay: { primary: string; secondary?: string | undefined };
  costDisplay: { primary: string; secondary?: string | undefined };
}) {
  return (
    <div className="flex flex-col gap-3">
      <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
        <KpiTile
          label={m.nav_costs()}
          value={costDisplay.primary}
          hint={costDisplay.secondary}
        />
        <KpiTile
          label={m.runs_total_tokens()}
          value={formatTokens(run.totalTokens)}
          hint={m.runs_token_summary({
            input: formatTokens(run.tokenTotals.inputTokens),
            output: formatTokens(run.tokenTotals.outputTokens),
          })}
        />
        <KpiTile
          label={m.runs_runtime()}
          value={durationDisplay.primary}
          hint={durationDisplay.secondary}
          suppressHydrationWarning
        />
        <KpiTile
          label={m.runs_queue_wait()}
          value={queueWaitDisplay.primary}
          hint={queueWaitDisplay.secondary}
          suppressHydrationWarning
        />
      </div>

      <dl className="grid grid-cols-1 gap-x-6 gap-y-3 rounded-xl border bg-card p-4 text-xs sm:grid-cols-2 lg:grid-cols-4">
        <MetaItem label={m.common_application()}>
          <Link
            to="/applications/$applicationId"
            params={{ applicationId: run.applicationId }}
            className="truncate font-medium underline-offset-4 hover:underline"
          >
            {run.applicationName}
          </Link>
        </MetaItem>

        <MetaItem label={m.runs_model_profile()}>
          <span className="truncate font-mono">
            {run.model ?? 'bilinmiyor'}
          </span>
          <span className="truncate font-mono text-[11px] text-muted-foreground">
            {run.profileId
              ? [run.profileId, m.runs_revision(), run.profileRevision].join(
                  ' ',
                )
              : 'Gateway'}
          </span>
        </MetaItem>

        {run.team && (
          <MetaItem label={m.team_member()}>
            <div className="break-all">
              {run.team.member} · {run.team.id}
            </div>
            <div className="break-all font-mono text-xs">
              {m.team_root()} · {run.team.rootId}
            </div>
            <div>
              {m.team_limits({
                turns: run.team.turnsLeft,
                max: run.team.limits.maxTurns,
                parallel: run.team.limits.maxParallel,
              })}
            </div>
            {run.team.creditsLeft != null && (
              <div>{m.team_credits({ credits: run.team.creditsLeft })}</div>
            )}
          </MetaItem>
        )}
        {run.snapshotId && (
          <MetaItem label={m.catalog_snapshot()}>
            <div className="break-all font-mono text-xs">{run.snapshotId}</div>
            {run.agent?.type === 'catalog' && (
              <div className="break-all font-mono text-xs">
                {run.agent.id} v{run.agent.version}
              </div>
            )}
            <div className="break-all font-mono text-xs">
              {run.agent?.digest}
            </div>
          </MetaItem>
        )}
        <MetaItem label={m.profiles_credential()}>
          <span className="truncate font-mono">
            {run.credential === null
              ? 'bilinmiyor'
              : `${run.credential.kind}:${run.credential.name}`}
          </span>
          <span className="truncate font-mono text-[11px] text-muted-foreground">
            {run.tenantId} / {run.actorId}
          </span>
        </MetaItem>

        <MetaItem label={m.runs_session()}>
          <div className="flex items-center gap-1">
            <Link
              to="/runs"
              search={{ sessionId: run.sessionId }}
              className="truncate font-mono underline-offset-4 hover:underline"
              title={m.runs_filter_session()}
            >
              {shortId(run.sessionId)}
            </Link>
            <CopyButton
              value={run.sessionId}
              label={m.runs_copy_session()}
              size="icon-xs"
            />
          </div>
          <span className="truncate font-mono text-[11px] text-muted-foreground">
            {m.runs_attempt_count({
              count: run.attemptsCount,
              seq: run.lastEventSeq,
            })}
          </span>
        </MetaItem>

        <MetaItem label={m.common_created()}>
          <time dateTime={run.createdAt} className="tabular-nums">
            {formatTimestampWithSeconds(run.createdAt)}
          </time>
        </MetaItem>

        <MetaItem label={m.runs_started()}>
          <span className="tabular-nums">
            {run.startedAt === null
              ? 'bilinmiyor'
              : formatTimestampWithSeconds(run.startedAt)}
          </span>
        </MetaItem>

        <MetaItem label={m.runs_end()}>
          <span className="tabular-nums">
            {run.finishedAt === null
              ? isStreamableRunStatus(run.status)
                ? m.runs_ongoing()
                : 'bilinmiyor'
              : formatTimestampWithSeconds(run.finishedAt)}
          </span>
        </MetaItem>

        <MetaItem label={m.runs_cache_reasoning()}>
          <span className="font-mono tabular-nums">
            {m.runs_cache_tokens({
              read: formatTokens(run.tokenTotals.cacheReadTokens),
              write: formatTokens(run.tokenTotals.cacheWriteTokens),
            })}
          </span>
          <span className="font-mono text-[11px] text-muted-foreground tabular-nums">
            {m.runs_reasoning()} {formatTokens(run.tokenTotals.reasoningTokens)}
          </span>
        </MetaItem>
      </dl>
    </div>
  );
}

function KpiTile({
  label,
  value,
  hint,
  suppressHydrationWarning = false,
}: {
  label: string;
  value: string;
  hint?: string | undefined;
  suppressHydrationWarning?: boolean;
}) {
  return (
    <div className="flex flex-col gap-1 rounded-xl border bg-card p-3.5">
      <span className="text-xs text-muted-foreground">{label}</span>
      <span
        className="text-lg font-semibold tracking-tight tabular-nums"
        suppressHydrationWarning={suppressHydrationWarning}
      >
        {value}
      </span>
      {hint === undefined ? null : (
        <span className="truncate text-[11px] text-muted-foreground tabular-nums">
          {hint}
        </span>
      )}
    </div>
  );
}

function MetaItem({
  label,
  children,
}: {
  label: string;
  children: React.ReactNode;
}) {
  return (
    <div className="flex min-w-0 flex-col gap-0.5">
      <dt className="text-[11px] text-muted-foreground">{label}</dt>
      <dd className="flex min-w-0 flex-col">{children}</dd>
    </div>
  );
}

function attemptOutcomeMeta(outcome: AdminRunAttemptOutcome | null): {
  label: string;
  variant: 'default' | 'secondary' | 'destructive' | 'outline';
  icon: LucideIcon;
  spin?: boolean;
} {
  switch (outcome) {
    case 'succeeded':
      return {
        label: m.status_succeeded(),
        variant: 'default',
        icon: CheckCircle2Icon,
      };
    case 'failed':
      return {
        label: m.status_failed(),
        variant: 'destructive',
        icon: XCircleIcon,
      };
    case 'cancelled':
      return { label: m.status_cancelled(), variant: 'outline', icon: BanIcon };
    case 'superseded':
      return {
        label: m.runs_superseded(),
        variant: 'outline',
        icon: RefreshCwIcon,
      };
    case 'needs_attention':
      return {
        label: m.status_decision(),
        variant: 'destructive',
        icon: AlertTriangleIcon,
      };
    case null:
      return {
        label: m.status_running(),
        variant: 'secondary',
        icon: LoaderCircleIcon,
        spin: true,
      };
    default: {
      const _exhaustive: never = outcome;
      return _exhaustive;
    }
  }
}

function AttemptsCard({
  attempts,
  nowMs,
}: {
  attempts: AdminRunAttempt[];
  nowMs: number;
}) {
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">{m.runs_attempts()}</CardTitle>
        <CardDescription>
          {m.runs_attempts_hint({ count: attempts.length })}
        </CardDescription>
      </CardHeader>
      <CardContent>
        {attempts.length === 0 ? (
          <p className="rounded-lg border border-dashed px-3 py-4 text-center text-xs text-muted-foreground">
            {m.runs_attempts_empty()}
          </p>
        ) : (
          <div className="overflow-hidden rounded-lg border">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead scope="col">#</TableHead>
                  <TableHead scope="col">{m.runs_outcome()}</TableHead>
                  <TableHead scope="col">{m.runs_worker()}</TableHead>
                  <TableHead scope="col">{m.runs_started()}</TableHead>
                  <TableHead scope="col" className="text-right">
                    {m.common_duration()}
                  </TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {attempts.map((attempt, index) => {
                  const outcome = attemptOutcomeMeta(attempt.outcome);
                  const OutcomeIcon = outcome.icon;
                  const elapsedMs = computeElapsedMs(
                    attempt.startedAt,
                    attempt.endedAt,
                    nowMs,
                  );

                  return (
                    <TableRow key={attempt.id}>
                      <TableCell className="font-mono text-xs text-muted-foreground">
                        #{index + 1}
                      </TableCell>
                      <TableCell>
                        <Badge variant={outcome.variant}>
                          <OutcomeIcon
                            aria-hidden="true"
                            data-icon="inline-start"
                            className={
                              outcome.spin ? 'animate-spin' : undefined
                            }
                          />
                          {outcome.label}
                        </Badge>
                      </TableCell>
                      <TableCell className="font-mono text-xs">
                        {attempt.workerId}
                      </TableCell>
                      <TableCell className="text-xs text-muted-foreground tabular-nums">
                        {formatTimestampWithSeconds(attempt.startedAt)}
                      </TableCell>
                      <TableCell
                        className="text-right font-mono text-xs tabular-nums"
                        suppressHydrationWarning
                      >
                        {formatElapsedMs(elapsedMs)}
                        {attempt.endedAt === null ? m.runs_live_suffix() : ''}
                      </TableCell>
                    </TableRow>
                  );
                })}
              </TableBody>
            </Table>
          </div>
        )}
      </CardContent>
    </Card>
  );
}
