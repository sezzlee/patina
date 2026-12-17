import { m } from '@/paraglide/messages';
import type {
  AdminRun,
  CostTotals,
  ModelCallCost,
  ModelCostStatus,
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
  ChevronDownIcon,
  GlobeIcon,
  HelpCircleIcon,
  RefreshCwIcon,
  RepeatIcon,
  type LucideIcon,
} from 'lucide-react';
import {
  Collapsible,
  CollapsibleTrigger,
  CollapsibleContent,
} from '@/components/ui/collapsible';
import {
  apiEstimate,
  missingCallsOf,
  providerLabels,
} from '@/components/costs/cost-breakdown';
import { RunCacheSummary } from '@/components/costs/cache-share';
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
import {
  formatElapsedMs,
  formatTimestampWithSeconds,
  formatTokens,
  formatUsdPrecise,
  formatUsdTotal,
  shortId,
} from '@/lib/format';

type CallStatusMeta = {
  label: string;
  variant: 'default' | 'secondary' | 'destructive' | 'outline';
  icon: LucideIcon;
};

function callStatusMeta(status: ModelCostStatus): CallStatusMeta {
  switch (status) {
    case 'priced':
      return {
        label: m.runs_api_key(),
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
        label: m.runs_cost_missing_price(),
        variant: 'destructive',
        icon: AlertTriangleIcon,
      };
    case 'unknown_usage':
      return {
        label: m.runs_cost_missing_usage(),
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
      <h3
        id="run-usage-heading"
        className="text-xs font-medium text-muted-foreground"
      >
        {m.costs_tokens()}
      </h3>
      <div className="flex flex-wrap gap-x-5 gap-y-1 text-sm tabular-nums">
        <span>
          {m.runs_input_tokens()} · {formatTokens(run.usage.inputTokens)}
        </span>
        <span>
          {m.runs_output_tokens()} · {formatTokens(run.usage.outputTokens)}
        </span>
        {obs && obs.type !== 'unavailable' && obs.cacheReadTokens !== null ? (
          <span>
            {m.runs_cache_read()} · {formatTokens(obs.cacheReadTokens)}
          </span>
        ) : null}
        {obs?.type === 'estimated' ? (
          <Badge variant="outline">{m.runs_estimate()}</Badge>
        ) : null}
      </div>
    </section>
  );
}

export function UsageDetails({ obs }: { obs: UsageObservation }) {
  return (
    <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-muted-foreground">
      <span>
        {observationTypeLabel(obs.type)} · {coverageLabel(obs.coverage)} ·{' '}
        {basisLabel(obs.basis)} · {finalityLabel(obs.finality)}
      </span>
      <span>
        {m.runs_source()}{' '}
        <span className="font-mono text-foreground">
          {obs.source.adapterId}
        </span>{' '}
        ({obs.source.protocolRevision})
      </span>
      <span className="tabular-nums">{m.runs_epoch({ epoch: obs.epoch })}</span>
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
  const costQuery = useRunCost(runId, live);
  return <RunCostSection costQuery={costQuery} nowMs={nowMs} />;
}

export function useRunCost(runId: RunId, live: boolean) {
  return useQuery({
    ...runCostQuery(runId),
    refetchInterval: live ? 5_000 : false,
    refetchIntervalInBackground: false,
  });
}

export function RunCostSection({
  costQuery,
  nowMs,
}: {
  costQuery: ReturnType<typeof useRunCost>;
  nowMs: number;
}) {
  const { data, isPending: isLoading, isError } = costQuery;
  const onRetry = () => void costQuery.refetch();
  return (
    <section aria-labelledby="run-cost-heading" className="flex flex-col gap-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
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
          disabled={costQuery.isFetching}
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
            <span>{m.runs_load_error()}</span>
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
  const missing = missingCallsOf(totals);
  const notes: string[] = [];
  if (totals.subscriptionCalls > 0) notes.push(apiEstimate(totals));
  if (totals.subscriptionUnpricedCalls > 0)
    notes.push(m.costs_unpriced({ count: totals.subscriptionUnpricedCalls }));
  if (missing > 0) notes.push(m.costs_incomplete({ count: missing }));
  if (totals.webSearchRequests > 0 && totals.subscriptionCalls === 0)
    notes.push(
      m.costs_includes_search({
        count: totals.webSearchRequests,
        cost: formatUsdPrecise(totals.webSearchCostUsd),
      }),
    );
  const primary =
    totals.pricedCalls > 0 || totals.knownTokenCostUsd !== '0'
      ? formatUsdTotal(totals.knownTokenCostUsd)
      : totals.subscriptionCalls > 0
        ? m.common_subscription()
        : '—';
  return { primary, secondary: notes.length ? notes.join(' · ') : undefined };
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
      {calls.length === 0 ? (
        <p className="text-sm text-muted-foreground">
          {m.runs_no_recorded_calls()}
        </p>
      ) : (
        <Collapsible className="flex flex-col gap-2">
          <div className="flex flex-wrap items-center justify-between gap-2 text-sm tabular-nums">
            <div className="flex flex-col gap-1">
              <span className="font-semibold">{totalSummary.primary}</span>
              {totalSummary.secondary ? (
                <span className="text-muted-foreground">
                  {totalSummary.secondary}
                </span>
              ) : null}
            </div>
            <CollapsibleTrigger asChild>
              <Button variant="outline" size="sm">
                {m.runs_cost_show_calls({ count: totals.modelCalls })}
                <ChevronDownIcon data-icon="inline-end" />
              </Button>
            </CollapsibleTrigger>
          </div>
          <CollapsibleContent>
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
          </CollapsibleContent>
        </Collapsible>
      )}
      <RunCacheSummary report={report} />
      {report.reportedUsage.map((usage) => (
        <div
          key={usage.id}
          className="flex justify-between gap-3 text-sm tabular-nums"
        >
          <span>{m.runs_cost_external({ name: usage.service })}</span>
          <span>{formatUsdPrecise(usage.costUsd)}</span>
        </div>
      ))}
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

  return (
    <li className="@container flex flex-col gap-2.5 rounded-lg border bg-card p-3 text-xs">
      <div className="flex flex-wrap items-start justify-between gap-2">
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
            {call.credentialName ? (
              <span className="truncate text-muted-foreground">
                {call.credentialName}
              </span>
            ) : null}
          </div>
        </div>
        <div className="flex shrink-0 flex-col items-end gap-0.5">
          {call.costUsd !== null && call.status !== 'subscription' ? (
            <Tooltip>
              <TooltipTrigger asChild>
                <span className="font-semibold tabular-nums">
                  {formatUsdPrecise(call.costUsd)}
                </span>
              </TooltipTrigger>
              <TooltipContent>
                <span className="font-mono">${call.costUsd}</span>
              </TooltipContent>
            </Tooltip>
          ) : null}
          {call.priceSource ? (
            <span className="text-[11px] text-muted-foreground">
              {call.priceSource === 'operator'
                ? m.runs_cost_your_price()
                : m.runs_cost_list_price()}
            </span>
          ) : null}
        </div>
      </div>

      <div className="grid grid-cols-2 gap-1.5 rounded-md bg-muted/40 p-2 @min-[34rem]:grid-cols-5">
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
