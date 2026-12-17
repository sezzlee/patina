import { CacheShareLine } from './cache-share';
import { m } from '@/paraglide/messages';
import type { CostReport } from '@sezzlee/patina-contracts/admin';
import { Button } from '@/components/ui/button';
import { formatPercent, formatUsdTotal, formatUsdPrecise } from '@/lib/format';
import {
  addUsd,
  apiEstimate,
  compactTokens,
  missingCallsOf,
  runCountLabel,
} from './cost-breakdown';

function actualSpend(report: CostReport) {
  return addUsd(report.totals.knownTokenCostUsd, report.reportedUsageTotalUsd);
}

export function CostSummaryTiles({
  report,
  previousReport,
  onOpenRates,
}: {
  report: CostReport;
  previousReport: CostReport | undefined;
  onOpenRates: () => void;
}) {
  const { totals, runCounts } = report;
  const missing = missingCallsOf(totals);
  const amount = actualSpend(report);
  const totalTokens = totals.inputTokens + totals.outputTokens;
  return (
    <section
      aria-label={m.costs_period_summary()}
      className="grid divide-y rounded-xl border bg-card text-sm tabular-nums md:grid-cols-3 md:divide-x md:divide-y-0"
    >
      <div className="flex flex-col items-start gap-1.5 p-5">
        <h2 className="font-medium">{m.costs_api_spend()}</h2>
        <span className="text-2xl font-semibold tracking-tight">
          {missing && amount === '0' ? '—' : formatUsdTotal(amount)}
        </span>
        <span>{runCountLabel(runCounts.apiKeyRuns)}</span>
        {report.reportedUsageGroups.length > 0 ? (
          <span className="text-xs text-muted-foreground">
            {m.costs_includes_reported({
              cost: formatUsdPrecise(report.reportedUsageTotalUsd),
            })}
          </span>
        ) : null}
        {previousReport &&
        !missing &&
        !missingCallsOf(previousReport.totals) ? (
          <span className="text-xs text-muted-foreground">
            {m.costs_previous_total({
              cost: formatUsdTotal(actualSpend(previousReport)),
            })}
          </span>
        ) : null}
        {missing > 0 ? (
          <span className="text-xs text-muted-foreground">
            {m.costs_incomplete({ count: missing })}
          </span>
        ) : null}
        {totals.unknownPriceCalls > 0 ? (
          <Button variant="link" size="sm" onClick={onOpenRates}>
            {m.costs_set_missing()}
          </Button>
        ) : null}
      </div>
      <div className="flex flex-col gap-1.5 p-5">
        <h2 className="font-medium">{m.costs_subscription_work()}</h2>
        <span className="text-2xl font-semibold tracking-tight">
          {runCountLabel(totals.subscriptionRuns)}
        </span>
        {totals.subscriptionCalls > 0 ? (
          <span>{apiEstimate(totals)}</span>
        ) : null}
        {totals.subscriptionUnpricedCalls > 0 ? (
          <span className="text-xs text-muted-foreground">
            {m.costs_unpriced({ count: totals.subscriptionUnpricedCalls })}
          </span>
        ) : null}
        <span className="text-xs text-muted-foreground">
          {report.subscriptionFees.length
            ? m.costs_fixed_fee({
                cost: formatUsdTotal(report.subscriptionFeeTotalUsd),
              })
            : m.costs_no_months()}
        </span>
      </div>
      <div className="flex flex-col gap-1.5 p-5">
        <h2 className="font-medium">{m.costs_tokens()}</h2>
        <span className="text-2xl font-semibold tracking-tight">
          {compactTokens(totalTokens)}
        </span>
        <span>
          {m.costs_token_pair({
            input: compactTokens(totals.inputTokens),
            output: compactTokens(totals.outputTokens),
          })}
        </span>
        {totals.inputTokens > 0 ? (
          <span className="text-xs text-muted-foreground">
            {m.costs_cached_share({
              percent: formatPercent(
                (100 * totals.cacheReadTokens) / totals.inputTokens,
                1,
              ),
            })}
          </span>
        ) : null}
        <CacheShareLine cache={totals.afterFirstCache} afterFirst />
        <p className="text-xs text-muted-foreground">{m.costs_cache_hint()}</p>
      </div>
    </section>
  );
}
