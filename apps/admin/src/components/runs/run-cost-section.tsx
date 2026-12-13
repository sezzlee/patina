import { m } from '@/paraglide/messages';
import type {
  AdminRun,
  CostTotals,
  ModelCallCost,
  ModelCostStatus,
  ModelPriceSource,
  RunCostReport,
  RunId,
  UsageObservation,
} from '@sezzlee/patina-contracts/admin';
import { useQuery } from '@tanstack/react-query';
import {
  AlertTriangleIcon,
  CheckCircle2Icon,
  CircleAlertIcon,
  ClockIcon,
  GlobeIcon,
  HelpCircleIcon,
  RefreshCwIcon,
  RepeatIcon,
  type LucideIcon,
} from 'lucide-react';
import { providerLabels } from '@/components/costs/cost-breakdown';
import { runCostQuery } from '@/components/costs/cost-queries';
import { ProviderLogo } from '@/components/providers/provider-logo';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Skeleton } from '@/components/ui/skeleton';
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from '@/components/ui/tooltip';
import type { getRunCostReport } from '@/functions/costs.functions';
import {
  formatNumber,
  formatElapsedMs,
  formatTimestampWithSeconds,
  formatTokens,
  formatUsdPrecise,
  formatUsdTotal,
  shortId,
} from '@/lib/format';

export type RunCostLookup = Awaited<ReturnType<typeof getRunCostReport>>;

type CallStatusMeta = {
  label: string;
  variant: 'default' | 'secondary' | 'destructive' | 'outline';
  icon: LucideIcon;
};

function callStatusMeta(status: ModelCostStatus): CallStatusMeta {
  switch (status) {
    case 'priced':
      return {
        label: m.runs_priced(),
        variant: 'secondary',
        icon: CheckCircle2Icon,
      };
    case 'subscription':
      return {
        label: m.common_subscription(),
        variant: 'outline',
        icon: RepeatIcon,
      };
    case 'unknown_price':
      return {
        label: m.runs_unknown_price(),
        variant: 'destructive',
        icon: AlertTriangleIcon,
      };
    case 'unknown_usage':
      return {
        label: m.runs_unknown_usage(),
        variant: 'destructive',
        icon: HelpCircleIcon,
      };
    case 'awaiting_usage':
      return {
        label: m.runs_pending_usage(),
        variant: 'outline',
        icon: ClockIcon,
      };
    default: {
      const _exhaustive: never = status;
      return _exhaustive;
    }
  }
}

function priceSourceLabel(source: ModelPriceSource | null): string {
  switch (source) {
    case 'operator':
      return m.runs_operator();
    case 'catalog':
      return m.runs_catalog();
    case null:
      return m.common_unknown();
    default: {
      const _exhaustive: never = source;
      return _exhaustive;
    }
  }
}

function observationTypeLabel(type: UsageObservation['type']): string {
  switch (type) {
    case 'measured':
      return m.runs_measured();
    case 'estimated':
      return m.runs_estimate();
    case 'unavailable':
      return m.runs_unavailable();
    default: {
      const _exhaustive: never = type;
      return _exhaustive;
    }
  }
}

function coverageLabel(coverage: UsageObservation['coverage']): string {
  switch (coverage) {
    case 'complete':
      return m.runs_complete();
    case 'partial':
      return m.runs_partial();
    case 'unknown':
      return m.common_unknown();
    default: {
      const _exhaustive: never = coverage;
      return _exhaustive;
    }
  }
}

function basisLabel(basis: UsageObservation['basis']): string {
  switch (basis) {
    case 'thread_cumulative':
      return m.runs_session_total();
    case 'run_cumulative':
      return m.runs_run_total();
    case 'request_delta':
      return m.runs_request_delta();
    default: {
      const _exhaustive: never = basis;
      return _exhaustive;
    }
  }
}

function finalityLabel(finality: UsageObservation['finality']): string {
  switch (finality) {
    case 'final':
      return m.runs_final();
    case 'interim':
      return m.runs_interim();
    default: {
      const _exhaustive: never = finality;
      return _exhaustive;
    }
  }
}

export function computeElapsedMs(
  startedAt: string,
  finishedAt: string | null,
  nowMs: number,
): number {
  const start = new Date(startedAt).getTime();
  const end = finishedAt === null ? nowMs : new Date(finishedAt).getTime();
  return Math.max(0, end - start);
}

export function RunUsageSection({ run }: { run: AdminRun }) {
  const obs = run.usage.observation;
  return (
    <section
      aria-labelledby="run-usage-heading"
      className="flex flex-col gap-2.5"
    >
      <div className="flex items-center justify-between gap-2">
        <h3
          id="run-usage-heading"
          className="text-xs font-medium text-muted-foreground"
        >
          {m.runs_observation()}
        </h3>
        {obs === undefined ? null : (
          <div className="flex flex-wrap items-center gap-1">
            <Badge variant="outline">{observationTypeLabel(obs.type)}</Badge>
            <Badge variant="secondary">{coverageLabel(obs.coverage)}</Badge>
            <Badge variant="outline">{finalityLabel(obs.finality)}</Badge>
          </div>
        )}
      </div>
      <div className="grid grid-cols-2 gap-2 text-xs sm:grid-cols-3">
        <MetricCell
          label={m.runs_input_tokens()}
          value={formatTokens(run.usage.inputTokens)}
        />
        <MetricCell
          label={m.runs_output_tokens()}
          value={formatTokens(run.usage.outputTokens)}
        />
        {obs === undefined ? null : (
          <MetricCell label={m.runs_scope()} value={basisLabel(obs.basis)} />
        )}
        {obs !== undefined && obs.type !== 'unavailable' ? (
          <>
            <MetricCell
              label={m.costs_uncached()}
              value={formatTokens(obs.inputUncachedTokens)}
            />
            <MetricCell
              label={m.runs_cache_read()}
              value={formatTokens(obs.cacheReadTokens)}
            />
            <MetricCell
              label={m.runs_cache_write()}
              value={formatTokens(obs.cacheWriteTokens)}
            />
            <MetricCell
              label={m.costs_reasoning()}
              value={formatTokens(obs.reasoningTokens)}
            />
          </>
        ) : null}
      </div>
      {obs === undefined ? null : (
        <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-muted-foreground">
          <span>
            {m.runs_source()}{' '}
            <span className="font-mono text-foreground">
              {obs.source.adapterId}
            </span>{' '}
            ({obs.source.protocolRevision})
          </span>
          <span className="tabular-nums">
            {m.runs_epoch({ epoch: obs.epoch })}
          </span>
          {obs.type === 'estimated' ? (
            <span>
              {m.runs_method()} {obs.method}
            </span>
          ) : null}
          {obs.type === 'unavailable' ? (
            <span className="text-destructive">
              {m.live_reason()} {obs.reason}
            </span>
          ) : null}
        </div>
      )}
    </section>
  );
}

function MetricCell({ label, value }: { label: string; value: string }) {
  return (
    <div className="flex flex-col gap-0.5 rounded-md border bg-background px-2.5 py-2">
      <span className="text-[11px] text-muted-foreground">{label}</span>
      <span className="font-medium tabular-nums">{value}</span>
    </div>
  );
}

export function RunCostQuerySection({
  runId,
  live,
  nowMs,
}: {
  runId: RunId;
  live: boolean;
  nowMs: number;
}) {
  const costQuery = useQuery({
    ...runCostQuery(runId),
    refetchInterval: live ? 5_000 : false,
    refetchIntervalInBackground: false,
  });

  return (
    <RunCostSection
      isLoading={costQuery.isPending}
      isError={costQuery.isError}
      errorMessage={
        costQuery.error instanceof Error
          ? costQuery.error.message
          : m.runs_load_error()
      }
      data={costQuery.data}
      nowMs={nowMs}
      onRetry={() => void costQuery.refetch()}
    />
  );
}

function RunCostSection({
  isLoading,
  isError,
  errorMessage,
  data,
  nowMs,
  onRetry,
}: {
  isLoading: boolean;
  isError: boolean;
  errorMessage: string;
  data: RunCostLookup | undefined;
  nowMs: number;
  onRetry: () => void;
}) {
  return (
    <section aria-labelledby="run-cost-heading" className="flex flex-col gap-3">
      <div className="flex items-center justify-between gap-2">
        <h3
          id="run-cost-heading"
          className="text-xs font-medium text-muted-foreground"
        >
          {m.runs_breakdown()}
        </h3>
        <Button
          type="button"
          variant="ghost"
          size="xs"
          onClick={onRetry}
          disabled={isLoading}
        >
          <RefreshCwIcon data-icon="inline-start" />
          {m.common_refresh()}
        </Button>
      </div>

      {isLoading ? (
        <div className="flex flex-col gap-2">
          <div className="grid grid-cols-2 gap-2">
            <Skeleton className="h-14 w-full" />
            <Skeleton className="h-14 w-full" />
          </div>
          <Skeleton className="h-24 w-full" />
          <Skeleton className="h-24 w-full" />
        </div>
      ) : isError ? (
        <Alert variant="destructive">
          <CircleAlertIcon />
          <AlertTitle>{m.runs_cost_error()}</AlertTitle>
          <AlertDescription className="flex flex-col gap-2">
            <span>{errorMessage}</span>
            <div>
              <Button
                type="button"
                variant="outline"
                size="xs"
                onClick={onRetry}
              >
                {m.common_retry()}
              </Button>
            </div>
          </AlertDescription>
        </Alert>
      ) : data === undefined || data.kind === 'not_found' ? (
        <Alert>
          <HelpCircleIcon />
          <AlertTitle>{m.runs_no_cost()}</AlertTitle>
          <AlertDescription>{m.runs_no_record()}</AlertDescription>
        </Alert>
      ) : (
        <RunCostReportView report={data.report} nowMs={nowMs} />
      )}
    </section>
  );
}

export function summarizeRunTotal(totals: CostTotals): {
  primary: string;
  secondary?: string | undefined;
} {
  const missing =
    totals.unknownPriceCalls +
    totals.unknownUsageCalls +
    totals.awaitingUsageCalls;

  if (totals.modelCalls === 0) {
    return { primary: '—', secondary: m.runs_no_calls() };
  }
  if (totals.pricedCalls === 0) {
    if (missing > 0) {
      return {
        primary: m.common_unknown(),
        secondary: m.runs_unknown_calls({ count: missing }),
      };
    }
    if (totals.subscriptionCalls > 0) {
      return {
        primary: m.common_subscription(),
        secondary: m.runs_monthly({ count: totals.subscriptionCalls }),
      };
    }
    return { primary: m.common_unknown() };
  }

  const formatted = formatUsdTotal(totals.knownTokenCostUsd);
  const notes: string[] = [];
  if (missing > 0) notes.push(m.runs_unknown_count({ count: missing }));
  if (totals.subscriptionCalls > 0) {
    notes.push(m.runs_subscription_extra({ count: totals.subscriptionCalls }));
  }
  if (totals.webSearchRequests > 0) {
    notes.push(
      m.costs_includes_search({
        count: totals.webSearchRequests,
        cost: formatUsdPrecise(totals.webSearchCostUsd),
      }),
    );
  }
  return {
    primary: missing > 0 ? m.runs_partial_cost({ cost: formatted }) : formatted,
    secondary: notes.length > 0 ? notes.join(' · ') : undefined,
  };
}

function RunCostReportView({
  report,
  nowMs,
}: {
  report: RunCostReport;
  nowMs: number;
}) {
  const { totals, calls } = report;
  const totalSummary = summarizeRunTotal(totals);

  return (
    <div className="flex flex-col gap-3">
      <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
        <div className="flex flex-col gap-1 rounded-lg border bg-card p-3">
          <span className="text-[11px] text-muted-foreground">
            {m.runs_known()}
          </span>
          <span className="text-lg font-semibold tracking-tight tabular-nums">
            {totalSummary.primary}
          </span>
          {totalSummary.secondary === undefined ? null : (
            <span className="text-xs text-muted-foreground">
              {totalSummary.secondary}
            </span>
          )}
          {typeof totals.operatorTokenCostUsd === 'string' &&
          typeof totals.catalogTokenCostUsd === 'string' ? (
            <span className="text-[11px] text-muted-foreground tabular-nums">
              {m.costs_sources({
                operator: formatUsdPrecise(totals.operatorTokenCostUsd),
                catalog: formatUsdPrecise(totals.catalogTokenCostUsd),
              })}
            </span>
          ) : null}
        </div>
        <div className="flex flex-col gap-1 rounded-lg border bg-card p-3">
          <span className="text-[11px] text-muted-foreground">
            {m.runs_model_calls()}
          </span>
          <span className="text-lg font-semibold tracking-tight tabular-nums">
            {formatNumber(totals.modelCalls)}
          </span>
          <div className="flex flex-wrap gap-1 pt-0.5">
            {totals.pricedCalls > 0 ? (
              <Badge variant="secondary">
                {m.runs_priced_count({ count: totals.pricedCalls })}
              </Badge>
            ) : null}
            {totals.subscriptionCalls > 0 ? (
              <Badge variant="outline">
                {m.costs_subscription_count({
                  count: totals.subscriptionCalls,
                })}
              </Badge>
            ) : null}
            {totals.unknownPriceCalls > 0 ? (
              <Badge variant="destructive">
                {m.runs_missing_price({ count: totals.unknownPriceCalls })}
              </Badge>
            ) : null}
            {totals.unknownUsageCalls > 0 ? (
              <Badge variant="destructive">
                {m.runs_missing_usage({ count: totals.unknownUsageCalls })}
              </Badge>
            ) : null}
            {totals.awaitingUsageCalls > 0 ? (
              <Badge variant="outline">
                {m.runs_usage_pending({ count: totals.awaitingUsageCalls })}
              </Badge>
            ) : null}
          </div>
        </div>
      </div>

      {calls.length === 0 ? (
        <p className="rounded-lg border border-dashed px-3 py-4 text-center text-xs text-muted-foreground">
          {m.runs_no_recorded_calls()}
        </p>
      ) : (
        <ol className="flex flex-col gap-2.5">
          {calls.map((call, index) => (
            <ModelCallCard
              key={call.id}
              call={call}
              index={index}
              nowMs={nowMs}
            />
          ))}
        </ol>
      )}
    </div>
  );
}

function ModelCallCard({
  call,
  index,
  nowMs,
}: {
  call: ModelCallCost;
  index: number;
  nowMs: number;
}) {
  const status = callStatusMeta(call.status);
  const StatusIcon = status.icon;
  const durationMs = computeElapsedMs(call.startedAt, call.finishedAt, nowMs);

  const costDisplay =
    call.status === 'subscription'
      ? m.common_subscription()
      : call.costUsd === null
        ? m.common_unknown()
        : formatUsdPrecise(call.costUsd);

  return (
    <li className="flex flex-col gap-2.5 rounded-lg border bg-card p-3 text-xs">
      <div className="flex items-start justify-between gap-2">
        <div className="flex min-w-0 flex-col gap-1">
          <div className="flex flex-wrap items-center gap-1.5">
            <span className="font-mono text-[11px] text-muted-foreground">
              #{index + 1}
            </span>
            <ProviderLogo provider={call.provider} className="size-3.5" />
            <span className="font-medium">{providerLabels[call.provider]}</span>
            <span aria-hidden="true" className="text-muted-foreground">
              /
            </span>
            <span className="truncate font-mono font-medium">{call.model}</span>
          </div>
          <div className="flex flex-wrap items-center gap-1.5">
            <Badge variant={status.variant}>
              <StatusIcon aria-hidden="true" data-icon="inline-start" />
              {status.label}
            </Badge>
            <Badge variant="outline">
              {call.credentialKind === 'subscription'
                ? m.common_subscription()
                : m.common_api_key()}
            </Badge>
            <span className="truncate text-muted-foreground">
              {call.credentialName ?? call.credentialId ?? m.common_unknown()}
            </span>
          </div>
        </div>
        <div className="flex shrink-0 flex-col items-end gap-0.5">
          {call.costUsd !== null && call.status !== 'subscription' ? (
            <Tooltip>
              <TooltipTrigger asChild>
                <span className="font-semibold tabular-nums">
                  {costDisplay}
                </span>
              </TooltipTrigger>
              <TooltipContent>
                <span className="font-mono">${call.costUsd}</span>
              </TooltipContent>
            </Tooltip>
          ) : (
            <span className="font-semibold text-muted-foreground">
              {costDisplay}
            </span>
          )}
          <span className="text-[11px] text-muted-foreground">
            {m.runs_source()} {priceSourceLabel(call.priceSource)}
          </span>
        </div>
      </div>

      <div className="grid grid-cols-2 gap-1.5 rounded-md bg-muted/40 p-2 sm:grid-cols-5">
        <TokenMini label={m.runs_input()} value={call.usage.inputTokens} />
        <TokenMini
          label={m.runs_cache_read()}
          value={call.usage.cacheReadTokens}
        />
        <TokenMini
          label={m.runs_cache_write()}
          value={call.usage.cacheWriteTokens}
        />
        <TokenMini label={m.costs_output()} value={call.usage.outputTokens} />
        <TokenMini
          label={m.costs_reasoning()}
          value={call.usage.reasoningTokens}
        />
      </div>

      <div className="flex flex-wrap items-center justify-between gap-2 text-[11px] text-muted-foreground">
        <div className="flex flex-wrap items-center gap-x-2.5 gap-y-0.5 tabular-nums">
          <span>{formatTimestampWithSeconds(call.startedAt)}</span>
          <span>
            {m.runs_duration()}{' '}
            <span className="text-foreground">
              {call.finishedAt === null
                ? m.runs_live_time({ time: formatElapsedMs(durationMs) })
                : formatElapsedMs(durationMs)}
            </span>
          </span>
          <Tooltip>
            <TooltipTrigger asChild>
              <span className="font-mono">
                {m.runs_attempt()} {shortId(call.attemptId)}
              </span>
            </TooltipTrigger>
            <TooltipContent>
              <span className="font-mono">{call.attemptId}</span>
            </TooltipContent>
          </Tooltip>
        </div>

        {call.webSearchRequests !== null && call.webSearchRequests > 0 ? (
          <div className="flex items-center gap-1 text-foreground tabular-nums">
            <GlobeIcon
              aria-hidden="true"
              className="size-3 text-muted-foreground"
            />
            <span>
              {m.runs_search_count({ count: call.webSearchRequests })}
              {call.status === 'subscription'
                ? m.runs_subscription_note()
                : call.webSearchCostUsd === null
                  ? m.runs_unknown_note()
                  : ` (${formatUsdPrecise(call.webSearchCostUsd)})`}
            </span>
          </div>
        ) : null}
      </div>
    </li>
  );
}

function TokenMini({ label, value }: { label: string; value: number | null }) {
  return (
    <div className="flex flex-col">
      <span className="text-[10px] text-muted-foreground">{label}</span>
      <span className="font-mono text-[11px] font-medium tabular-nums">
        {formatTokens(value)}
      </span>
    </div>
  );
}
