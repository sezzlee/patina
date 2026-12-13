import { m } from '@/paraglide/messages';
import type { CostReport } from '@sezzlee/patina-contracts/admin';
import {
  AlertTriangleIcon,
  ArrowDownRightIcon,
  ArrowRightIcon,
  ArrowUpRightIcon,
  RepeatIcon,
} from 'lucide-react';
import {
  computeSpendDelta,
  missingCallsOf,
  type SpendDelta,
} from '@/components/costs/cost-breakdown';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from '@/components/ui/tooltip';
import {
  formatNumber,
  formatPercent,
  formatUsd,
  formatUsdPrecise,
  formatUsdTotal,
} from '@/lib/format';
import { cn } from '@/lib/utils';

export function CostSummaryTiles({
  report,
  previousReport,
  previousRangeLabel,
  onOpenRates,
}: {
  report: CostReport;
  previousReport: CostReport | undefined;
  previousRangeLabel: string | undefined;
  onOpenRates: () => void;
}) {
  const { totals } = report;
  const missingCalls = missingCallsOf(totals);
  const modelSpendUnknown = totals.pricedCalls === 0 && missingCalls > 0;
  const knownCostLabel = modelSpendUnknown
    ? m.common_unknown()
    : totals.pricedCalls === 0
      ? formatUsd(0)
      : formatUsdTotal(totals.knownTokenCostUsd);

  const prevMissing =
    previousReport === undefined ? 0 : missingCallsOf(previousReport.totals);
  const prevModelUnknown =
    previousReport !== undefined &&
    previousReport.totals.pricedCalls === 0 &&
    prevMissing > 0;

  const modelDelta =
    previousReport === undefined || modelSpendUnknown || prevModelUnknown
      ? undefined
      : computeSpendDelta(
          totals.knownTokenCostUsd,
          previousReport.totals.knownTokenCostUsd,
        );

  const externalDelta =
    previousReport === undefined
      ? undefined
      : computeSpendDelta(
          report.reportedUsageTotalUsd,
          previousReport.reportedUsageTotalUsd,
        );

  const externalServices = new Set(
    report.reportedUsageGroups.map((group) => group.service),
  );
  const otherMissing = totals.unknownUsageCalls + totals.awaitingUsageCalls;

  return (
    <section
      aria-label={m.costs_period_summary()}
      className="grid divide-y overflow-hidden rounded-xl border bg-card sm:grid-cols-2 sm:divide-y-0 lg:grid-cols-4 lg:divide-x"
    >
      {/* 1. Model API Spend */}
      <div className="flex flex-col justify-between gap-2.5 p-4 sm:border-r sm:border-b lg:border-r-0 lg:border-b-0">
        <div className="flex items-center justify-between gap-2">
          <span className="text-xs font-medium text-muted-foreground">
            {m.costs_api_calls()}
          </span>
          {modelDelta === undefined ? null : (
            <DeltaBadge
              delta={modelDelta}
              previousLabel={
                previousReport === undefined
                  ? undefined
                  : m.costs_previous({
                      period: previousRangeLabel ?? '',
                      cost: formatUsdTotal(
                        previousReport.totals.knownTokenCostUsd,
                      ),
                    })
              }
            />
          )}
        </div>
        <div className="flex flex-wrap items-baseline gap-2">
          <span
            className={cn(
              'text-2xl font-semibold tracking-tight tabular-nums',
              modelSpendUnknown && 'text-status-warn',
            )}
          >
            {knownCostLabel}
          </span>
          {totals.pricedCalls > 0 && missingCalls > 0 ? (
            <Badge
              variant="outline"
              className="border-status-warn/40 bg-status-warn/10 text-status-warn"
            >
              {m.costs_partial()}
            </Badge>
          ) : null}
        </div>
        <p className="text-xs text-muted-foreground tabular-nums">
          {prevModelUnknown
            ? m.costs_previous_unpriced()
            : totals.webSearchRequests > 0
              ? m.costs_includes_search({
                  count: formatNumber(totals.webSearchRequests),
                  cost: formatUsdPrecise(totals.webSearchCostUsd),
                })
              : previousReport !== undefined && !modelSpendUnknown
                ? m.costs_previous_total({
                    cost: formatUsdTotal(
                      previousReport.totals.knownTokenCostUsd,
                    ),
                  })
                : m.costs_api_spend()}
        </p>
      </div>

      {/* 2. Reported External Services (distinct from token cost) */}
      <div className="flex flex-col justify-between gap-2.5 p-4 sm:border-b lg:border-b-0">
        <div className="flex items-center justify-between gap-2">
          <span className="inline-flex items-center gap-1.5 text-xs font-medium text-muted-foreground">
            <span
              aria-hidden="true"
              className="size-2 rounded-full bg-provider-external"
            />
            {m.costs_external_services()}
          </span>
          {externalDelta === undefined ? null : (
            <DeltaBadge
              delta={externalDelta}
              previousLabel={
                previousReport === undefined
                  ? undefined
                  : m.costs_previous({
                      period: previousRangeLabel ?? '',
                      cost: formatUsdTotal(
                        previousReport.reportedUsageTotalUsd,
                      ),
                    })
              }
            />
          )}
        </div>
        <span className="text-2xl font-semibold tracking-tight tabular-nums">
          {formatUsdTotal(report.reportedUsageTotalUsd)}
        </span>
        <p className="text-xs text-muted-foreground tabular-nums">
          {externalServices.size === 0
            ? m.costs_no_services()
            : m.costs_services({
                count: String(externalServices.size),
                names: Array.from(externalServices).slice(0, 3).join(', '),
              })}
        </p>
      </div>

      {/* 3. Fixed Monthly Subscriptions */}
      <div className="flex flex-col justify-between gap-2.5 p-4 sm:border-r lg:border-r-0">
        <div className="flex items-center justify-between gap-2">
          <span className="inline-flex items-center gap-1.5 text-xs font-medium text-muted-foreground">
            <RepeatIcon aria-hidden="true" className="size-3.5" />
            {m.costs_fixed()}
          </span>
          {totals.subscriptionCalls > 0 ? (
            <Badge
              variant="outline"
              className="font-mono-literal text-[10px] font-normal tabular-nums"
            >
              {m.costs_calls({ count: formatNumber(totals.subscriptionCalls) })}
            </Badge>
          ) : null}
        </div>
        <span className="text-2xl font-semibold tracking-tight tabular-nums">
          {formatUsdTotal(report.subscriptionFeeTotalUsd)}
        </span>
        <p className="text-xs text-muted-foreground">
          {m.costs_fixed_explanation()}
        </p>
      </div>

      {/* 4. Call Volume & Pricing Health */}
      <div className="flex flex-col justify-between gap-2.5 p-4">
        <div className="flex items-center justify-between gap-2">
          <span className="text-xs font-medium text-muted-foreground">
            {m.costs_coverage()}
          </span>
          {totals.unknownPriceCalls > 0 ? (
            <Badge variant="destructive" className="gap-1">
              <AlertTriangleIcon aria-hidden="true" className="size-3" />
              {m.costs_missing_prices({ count: totals.unknownPriceCalls })}
            </Badge>
          ) : null}
        </div>
        <div className="flex flex-wrap items-baseline gap-2">
          <span className="text-2xl font-semibold tracking-tight tabular-nums">
            {formatNumber(totals.modelCalls)}
          </span>
          <span className="text-xs text-muted-foreground tabular-nums">
            {m.costs_priced({ count: formatNumber(totals.pricedCalls) })}
          </span>
        </div>
        <div className="flex items-center justify-between gap-2 text-xs text-muted-foreground">
          {totals.unknownPriceCalls > 0 ? (
            <Button
              type="button"
              variant="link"
              size="xs"
              onClick={onOpenRates}
              className="h-auto p-0 text-xs text-destructive"
            >
              {m.costs_set_missing()}
            </Button>
          ) : otherMissing > 0 ? (
            <span className="tabular-nums">
              {m.costs_missing_usage({
                missing: totals.unknownUsageCalls,
                pending: totals.awaitingUsageCalls,
              })}
            </span>
          ) : (
            <span>{m.costs_complete()}</span>
          )}
        </div>
      </div>
    </section>
  );
}

function DeltaBadge({
  delta,
  previousLabel,
}: {
  delta: SpendDelta;
  previousLabel: string | undefined;
}) {
  const Icon =
    delta.direction === 'up'
      ? ArrowUpRightIcon
      : delta.direction === 'down'
        ? ArrowDownRightIcon
        : ArrowRightIcon;

  const text =
    delta.direction === 'flat'
      ? m.costs_unchanged()
      : delta.percent === null
        ? `${delta.diffUsd > 0 ? '+' : '-'}${formatUsdTotal(String(Math.abs(delta.diffUsd)))}`
        : `${delta.percent > 0 ? '+' : ''}${formatPercent(Math.round(delta.percent))}`;

  const tone =
    delta.direction === 'up'
      ? 'border-status-warn/40 bg-status-warn/10 text-status-warn'
      : delta.direction === 'down'
        ? 'border-status-live/35 bg-status-live/10 text-status-live'
        : 'text-muted-foreground';

  const badge = (
    <Badge
      variant="outline"
      className={cn(
        'h-5 gap-0.5 px-1.5 font-mono-literal text-[10px] font-medium tabular-nums',
        tone,
      )}
    >
      <Icon aria-hidden="true" className="size-3" />
      {text}
    </Badge>
  );

  if (previousLabel === undefined) return badge;
  return (
    <Tooltip>
      <TooltipTrigger asChild>{badge}</TooltipTrigger>
      <TooltipContent>{previousLabel}</TooltipContent>
    </Tooltip>
  );
}
