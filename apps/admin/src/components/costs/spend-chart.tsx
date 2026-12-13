import { m } from '@/paraglide/messages';
import type {
  CostGroup,
  CostPeriod,
  CostProvider,
  ReportedUsageGroup,
} from '@sezzlee/patina-contracts/admin';
import { cn } from 'cn';
import { TrendingUpIcon } from 'lucide-react';
import { useMemo, useState } from 'react';
import {
  addUsd,
  breakdownLabels,
  costDimension,
  type Breakdown,
} from '@/components/costs/cost-breakdown';
import { enumerateUtcDays } from '@/components/costs/cost-ranges';
import { PROVIDER_IDENTITY } from '@/components/providers/provider-logo';
import { Badge } from '@/components/ui/badge';
import {
  formatNumber,
  formatUsd,
  formatUsdPrecise,
  formatUsdTotal,
  parseUsdNumber,
} from '@/lib/format';

const SERIES_COLORS = [
  'var(--chart-1)',
  'var(--chart-2)',
  'var(--chart-3)',
  'var(--chart-4)',
  'var(--chart-5)',
] as const;

const EXTERNAL_COLORS = [
  'var(--provider-external)',
  'var(--chart-1)',
  'var(--chart-2)',
  'var(--chart-5)',
  'var(--chart-3)',
] as const;

const OTHER_COLOR =
  'color-mix(in oklch, var(--muted-foreground) 45%, transparent)';
const MAX_NAMED_SERIES = SERIES_COLORS.length;
const OTHER_SERIES_ID = '__other__';

type ChartSeries = {
  id: string;
  label: string;
  color: string;
  totalUsd: string;
  totalValue: number;
};

type PeriodSegment = {
  seriesId: string;
  label: string;
  color: string;
  amountUsd: string;
  value: number;
};

type PeriodBucket = {
  period: string;
  totalUsd: string;
  totalValue: number;
  segments: PeriodSegment[];
  unknownCalls: number;
  subscriptionCalls: number;
};

function niceCeiling(maxValue: number): number {
  if (maxValue <= 0) return 1;
  const exponent = Math.floor(Math.log10(maxValue));
  const magnitude = 10 ** exponent;
  const normalized = maxValue / magnitude;
  const step =
    normalized <= 1
      ? 1
      : normalized <= 2
        ? 2
        : normalized <= 2.5
          ? 2.5
          : normalized <= 5
            ? 5
            : 10;
  return step * magnitude;
}

function formatAxisLabel(period: string, periodUnit: CostPeriod): string {
  if (periodUnit === 'month') return period.slice(0, 7);
  return period.slice(5, 10);
}

function seriesColorFor(
  provider: CostProvider | undefined,
  breakdown: Breakdown,
  index: number,
): string {
  if (breakdown === 'service') {
    return EXTERNAL_COLORS[index] ?? OTHER_COLOR;
  }
  if (breakdown === 'provider' && provider !== undefined) {
    return PROVIDER_IDENTITY[provider].chartColor;
  }
  return SERIES_COLORS[index] ?? OTHER_COLOR;
}

function buildChartModel({
  groups,
  reportedUsageGroups,
  breakdown,
  applications,
  period,
  from,
  to,
}: {
  groups: CostGroup[];
  reportedUsageGroups: ReportedUsageGroup[];
  breakdown: Breakdown;
  applications: ReadonlyMap<string, string>;
  period: CostPeriod;
  from: string;
  to: string;
}): {
  series: ChartSeries[];
  buckets: PeriodBucket[];
  maxBucketValue: number;
  peakBucket: PeriodBucket | undefined;
  averageActiveBucket: number;
} {
  const seriesTotals = new Map<
    string,
    {
      label: string;
      totalUsd: string;
      totalValue: number;
      provider?: CostProvider | undefined;
    }
  >();

  if (breakdown === 'service') {
    for (const group of reportedUsageGroups) {
      const value = parseUsdNumber(group.costUsd);
      if (value <= 0) continue;
      const existing = seriesTotals.get(group.service);
      const nextUsd =
        existing === undefined
          ? group.costUsd
          : addUsd(existing.totalUsd, group.costUsd);
      seriesTotals.set(group.service, {
        label: group.service,
        totalUsd: nextUsd,
        totalValue: parseUsdNumber(nextUsd),
      });
    }
  } else {
    for (const group of groups) {
      const value = parseUsdNumber(group.totals.knownTokenCostUsd);
      if (value <= 0) continue;
      const dim = costDimension(group, breakdown, applications);
      const existing = seriesTotals.get(dim.id);
      const nextUsd =
        existing === undefined
          ? group.totals.knownTokenCostUsd
          : addUsd(existing.totalUsd, group.totals.knownTokenCostUsd);
      seriesTotals.set(dim.id, {
        label: dim.label,
        totalUsd: nextUsd,
        totalValue: parseUsdNumber(nextUsd),
        provider: dim.provider,
      });
    }
  }

  const ranked = Array.from(seriesTotals, ([id, info]) => ({
    id,
    ...info,
  })).toSorted((left, right) => right.totalValue - left.totalValue);

  const topIds = new Set(
    ranked.slice(0, MAX_NAMED_SERIES).map((item) => item.id),
  );
  const series: ChartSeries[] = ranked
    .slice(0, MAX_NAMED_SERIES)
    .map((item, index) => ({
      id: item.id,
      label: item.label,
      color: seriesColorFor(item.provider, breakdown, index),
      totalUsd: item.totalUsd,
      totalValue: item.totalValue,
    }));

  if (ranked.length > MAX_NAMED_SERIES) {
    let otherUsd = '0';
    for (const item of ranked.slice(MAX_NAMED_SERIES)) {
      otherUsd = addUsd(otherUsd, item.totalUsd);
    }
    series.push({
      id: OTHER_SERIES_ID,
      label: m.common_other(),
      color: OTHER_COLOR,
      totalUsd: otherUsd,
      totalValue: parseUsdNumber(otherUsd),
    });
  }

  const seriesById = new Map(series.map((item) => [item.id, item]));

  const enumerated = period === 'day' ? enumerateUtcDays(from, to) : null;
  const periodSet = new Set<string>(enumerated ?? []);
  if (breakdown === 'service') {
    for (const group of reportedUsageGroups) {
      periodSet.add(group.periodStart);
    }
  } else {
    for (const group of groups) {
      periodSet.add(group.periodStart);
    }
  }
  const sortedPeriods = Array.from(periodSet).toSorted();

  const bucketMap = new Map<
    string,
    {
      bySeries: Map<string, string>;
      totalUsd: string;
      unknownCalls: number;
      subscriptionCalls: number;
    }
  >();
  for (const periodKey of sortedPeriods) {
    bucketMap.set(periodKey, {
      bySeries: new Map(),
      totalUsd: '0',
      unknownCalls: 0,
      subscriptionCalls: 0,
    });
  }

  if (breakdown === 'service') {
    for (const group of reportedUsageGroups) {
      const entry = bucketMap.get(group.periodStart);
      if (entry === undefined) continue;
      const value = parseUsdNumber(group.costUsd);
      if (value <= 0) continue;
      const mappedId = topIds.has(group.service)
        ? group.service
        : OTHER_SERIES_ID;
      const prev = entry.bySeries.get(mappedId);
      entry.bySeries.set(
        mappedId,
        prev === undefined ? group.costUsd : addUsd(prev, group.costUsd),
      );
      entry.totalUsd = addUsd(entry.totalUsd, group.costUsd);
    }
  } else {
    for (const group of groups) {
      const entry = bucketMap.get(group.periodStart);
      if (entry === undefined) continue;
      entry.unknownCalls +=
        group.totals.unknownPriceCalls +
        group.totals.unknownUsageCalls +
        group.totals.awaitingUsageCalls;
      entry.subscriptionCalls += group.totals.subscriptionCalls;

      const value = parseUsdNumber(group.totals.knownTokenCostUsd);
      if (value <= 0) continue;
      const { id } = costDimension(group, breakdown, applications);
      const mappedId = topIds.has(id) ? id : OTHER_SERIES_ID;
      const prev = entry.bySeries.get(mappedId);
      entry.bySeries.set(
        mappedId,
        prev === undefined
          ? group.totals.knownTokenCostUsd
          : addUsd(prev, group.totals.knownTokenCostUsd),
      );
      entry.totalUsd = addUsd(entry.totalUsd, group.totals.knownTokenCostUsd);
    }
  }

  let maxBucketValue = 0;
  let peakBucket: PeriodBucket | undefined;
  let activeCount = 0;
  let activeSum = 0;

  const buckets: PeriodBucket[] = sortedPeriods.map((periodKey) => {
    const entry = bucketMap.get(periodKey);
    const totalUsd = entry?.totalUsd ?? '0';
    const totalValue = parseUsdNumber(totalUsd);

    const segments: PeriodSegment[] = [];
    if (entry !== undefined) {
      for (const item of series) {
        const amountUsd = entry.bySeries.get(item.id);
        if (amountUsd === undefined) continue;
        const value = parseUsdNumber(amountUsd);
        if (value <= 0) continue;
        const meta = seriesById.get(item.id);
        if (meta === undefined) continue;
        segments.push({
          seriesId: item.id,
          label: meta.label,
          color: meta.color,
          amountUsd,
          value,
        });
      }
    }

    const bucket: PeriodBucket = {
      period: periodKey,
      totalUsd,
      totalValue,
      segments,
      unknownCalls: entry?.unknownCalls ?? 0,
      subscriptionCalls: entry?.subscriptionCalls ?? 0,
    };

    if (totalValue > 0) {
      activeCount += 1;
      activeSum += totalValue;
    }
    if (totalValue > maxBucketValue) {
      maxBucketValue = totalValue;
      peakBucket = bucket;
    }
    return bucket;
  });

  const averageActiveBucket = activeCount > 0 ? activeSum / activeCount : 0;

  return { series, buckets, maxBucketValue, peakBucket, averageActiveBucket };
}

export function SpendStackedChart({
  groups,
  reportedUsageGroups,
  breakdown,
  applications,
  period,
  from,
  to,
}: {
  groups: CostGroup[];
  reportedUsageGroups: ReportedUsageGroup[];
  breakdown: Breakdown;
  applications: ReadonlyMap<string, string>;
  period: CostPeriod;
  from: string;
  to: string;
}) {
  const { series, buckets, maxBucketValue, peakBucket, averageActiveBucket } =
    useMemo(
      () =>
        buildChartModel({
          groups,
          reportedUsageGroups,
          breakdown,
          applications,
          period,
          from,
          to,
        }),
      [groups, reportedUsageGroups, breakdown, applications, period, from, to],
    );

  const [focusedPeriod, setFocusedPeriod] = useState<string | null>(null);

  const isEmpty =
    breakdown === 'service'
      ? reportedUsageGroups.length === 0
      : groups.length === 0;

  if (isEmpty) {
    return (
      <div className="rounded-lg border border-dashed px-4 py-8 text-center text-sm text-muted-foreground">
        {breakdown === 'service'
          ? m.costs_no_external()
          : m.costs_no_chart_calls()}
      </div>
    );
  }

  if (maxBucketValue <= 0 || series.length === 0) {
    return (
      <div className="rounded-lg border border-dashed px-4 py-8 text-center text-sm text-muted-foreground">
        {m.costs_unpriced_chart()}
      </div>
    );
  }

  const ceiling = niceCeiling(maxBucketValue);
  const activeBucket =
    focusedPeriod === null
      ? undefined
      : buckets.find((bucket) => bucket.period === focusedPeriod);
  const labelStride = Math.max(1, Math.ceil(buckets.length / 8));
  const spikeMultiple =
    peakBucket !== undefined && averageActiveBucket > 0
      ? peakBucket.totalValue / averageActiveBucket
      : 1;

  return (
    <div className="flex flex-col gap-3">
      <div
        aria-live="polite"
        className="flex min-h-9 flex-wrap items-center justify-between gap-2 rounded-lg border bg-muted/25 px-3 py-2 text-xs"
      >
        {activeBucket === undefined ? (
          <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
            {peakBucket !== undefined ? (
              <span className="inline-flex items-center gap-1.5">
                <TrendingUpIcon
                  aria-hidden="true"
                  className="size-3.5 text-muted-foreground"
                />
                <span className="text-muted-foreground">{m.costs_peak()}</span>
                <span className="font-mono-literal font-medium">
                  {period === 'month'
                    ? peakBucket.period.slice(0, 7)
                    : peakBucket.period}
                </span>
                <span className="font-semibold tabular-nums">
                  {formatUsdTotal(peakBucket.totalUsd)}
                </span>
                {spikeMultiple >= 1.5 ? (
                  <Badge
                    variant="outline"
                    className="h-5 border-status-warn/40 bg-status-warn/10 px-1.5 font-mono-literal text-[10px] text-status-warn"
                  >
                    {m.costs_average()}{' '}
                    {formatNumber(spikeMultiple, {
                      minimumFractionDigits: 1,
                      maximumFractionDigits: 1,
                    })}
                    ×
                  </Badge>
                ) : null}
              </span>
            ) : (
              <span className="text-muted-foreground">
                {m.costs_chart({
                  dimension: breakdownLabels[breakdown],
                  frequency:
                    period === 'day' ? m.costs_daily() : m.costs_monthly(),
                })}
              </span>
            )}
          </div>
        ) : (
          <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
            <span className="font-mono-literal font-medium">
              {period === 'month'
                ? activeBucket.period.slice(0, 7)
                : activeBucket.period}{' '}
              UTC
            </span>
            <span className="font-semibold tabular-nums">
              {formatUsdTotal(activeBucket.totalUsd)}
            </span>
            {activeBucket.segments.map((segment) => (
              <span
                key={segment.seriesId}
                className="inline-flex items-center gap-1 tabular-nums"
              >
                <span
                  aria-hidden="true"
                  className="size-2 shrink-0 rounded-xs"
                  style={{ backgroundColor: segment.color }}
                />
                <span className="max-w-32 truncate text-muted-foreground">
                  {segment.label}:
                </span>
                <span className="font-medium">
                  {formatUsdPrecise(segment.amountUsd)}
                </span>
              </span>
            ))}
            {activeBucket.unknownCalls > 0 ? (
              <span className="text-status-warn">
                {m.costs_unknown_extra({ count: activeBucket.unknownCalls })}
              </span>
            ) : null}
            {activeBucket.subscriptionCalls > 0 ? (
              <span className="text-muted-foreground">
                {m.costs_subscription_extra({
                  count: activeBucket.subscriptionCalls,
                })}
              </span>
            ) : null}
          </div>
        )}
      </div>

      <div className="flex items-stretch gap-3">
        <div
          aria-hidden="true"
          className="flex h-44 shrink-0 flex-col justify-between text-right font-mono-literal text-[11px] text-muted-foreground tabular-nums"
        >
          <span>{formatUsdTotal(String(ceiling))}</span>
          <span>{formatUsdTotal(String(ceiling / 2))}</span>
          <span>{formatUsd(0)}</span>
        </div>

        <div className="min-w-0 flex-1 overflow-x-auto">
          <fieldset className="flex min-w-64 flex-col gap-1.5 border-0 p-0">
            <legend className="sr-only">
              {m.costs_chart_legend({
                dimension: breakdownLabels[breakdown],
                frequency:
                  period === 'day' ? m.costs_daily() : m.costs_monthly(),
              })}
            </legend>
            <div className="relative h-44 border-b">
              <div
                aria-hidden="true"
                className="pointer-events-none absolute inset-x-0 top-0 border-t border-dashed border-border"
              />
              <div
                aria-hidden="true"
                className="pointer-events-none absolute inset-x-0 top-1/2 border-t border-dashed border-border"
              />

              <div className="relative flex h-full items-end gap-1 px-0.5">
                {buckets.map((bucket) => {
                  const isFocused = focusedPeriod === bucket.period;
                  return (
                    <button
                      key={bucket.period}
                      type="button"
                      aria-label={`${bucket.period} UTC: ${formatUsdTotal(bucket.totalUsd)}`}
                      className={cn(
                        'group relative flex h-full min-w-3 flex-1 flex-col justify-end rounded-t-sm px-0.5 transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
                        isFocused ? 'bg-muted/70' : 'hover:bg-muted/40',
                      )}
                      onMouseEnter={() => setFocusedPeriod(bucket.period)}
                      onMouseLeave={() =>
                        setFocusedPeriod((current) =>
                          current === bucket.period ? null : current,
                        )
                      }
                      onFocus={() => setFocusedPeriod(bucket.period)}
                      onBlur={() =>
                        setFocusedPeriod((current) =>
                          current === bucket.period ? null : current,
                        )
                      }
                    >
                      <span className="mx-auto flex h-full w-full max-w-7 flex-col-reverse justify-start overflow-hidden rounded-t-xs">
                        {bucket.segments.map((segment) => {
                          const heightPercent = Math.min(
                            100,
                            (segment.value / ceiling) * 100,
                          );
                          return (
                            <span
                              key={segment.seriesId}
                              style={{
                                height: `${heightPercent}%`,
                                minHeight: '2px',
                                backgroundColor: segment.color,
                              }}
                              className="w-full shrink-0"
                            />
                          );
                        })}
                      </span>
                    </button>
                  );
                })}
              </div>
            </div>

            <div
              aria-hidden="true"
              className="flex items-center gap-1 px-0.5 font-mono-literal text-[10px] text-muted-foreground tabular-nums"
            >
              {buckets.map((bucket, index) => {
                const show =
                  index % labelStride === 0 || index === buckets.length - 1;
                return (
                  <span
                    key={bucket.period}
                    className="min-w-3 flex-1 truncate text-center"
                  >
                    {show ? formatAxisLabel(bucket.period, period) : ''}
                  </span>
                );
              })}
            </div>
          </fieldset>
        </div>
      </div>

      <ul
        aria-label={m.costs_legend()}
        className="flex flex-wrap items-center gap-x-4 gap-y-1.5 text-xs"
      >
        {series.map((item) => (
          <li key={item.id} className="flex items-center gap-1.5">
            <span
              aria-hidden="true"
              className="size-2.5 shrink-0 rounded-xs"
              style={{ backgroundColor: item.color }}
            />
            <span className="max-w-44 truncate">{item.label}</span>
            <span className="font-mono-literal text-muted-foreground tabular-nums">
              {formatUsdTotal(item.totalUsd)}
            </span>
          </li>
        ))}
      </ul>
    </div>
  );
}
