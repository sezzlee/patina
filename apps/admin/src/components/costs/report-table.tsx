import { m } from '@/paraglide/messages';
import type {
  CostReport,
  CostReportQuery,
  CostTotals,
} from '@sezzlee/patina-contracts/admin';
import { Link } from '@tanstack/react-router';
import { ArrowUpRightIcon, FilterIcon } from 'lucide-react';
import {
  PROVIDER_IDENTITY,
  ProviderLogo,
} from '@/components/providers/provider-logo';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Table,
  TableBody,
  TableCell,
  TableFooter,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from '@/components/ui/tooltip';
import {
  formatNumber,
  formatPercent,
  formatUsdPrecise,
  formatUsdTotal,
} from '@/lib/format';
import { cn } from '@/lib/utils';
import {
  aggregateBreakdown,
  aggregateReportedServices,
  breakdownLabels,
  missingCallsOf,
  type Breakdown,
  type ModelBreakdown,
} from './cost-breakdown';

function TokenCost({
  total,
  isTotalRow = false,
}: {
  total: CostTotals;
  isTotalRow?: boolean;
}) {
  const missing = missingCallsOf(total);
  if (total.pricedCalls === 0) {
    if (missing > 0) {
      return (
        <span className="font-medium text-status-warn">
          {m.common_unknown()}
        </span>
      );
    }
    if (total.subscriptionCalls > 0) {
      return (
        <span className="text-muted-foreground">{m.common_subscription()}</span>
      );
    }
    return <span className="text-muted-foreground">—</span>;
  }
  const knownCost = isTotalRow
    ? formatUsdTotal(total.knownTokenCostUsd)
    : formatUsdPrecise(total.knownTokenCostUsd);
  return (
    <div className="flex flex-col items-end gap-0.5">
      <Tooltip>
        <TooltipTrigger asChild>
          <span className="font-medium">
            {knownCost}
            {missing > 0 ? (
              <span className="ml-1 text-[11px] font-normal text-status-warn">
                {m.costs_partial_note()}
              </span>
            ) : null}
          </span>
        </TooltipTrigger>
        <TooltipContent>
          <span className="font-mono-literal">${total.knownTokenCostUsd}</span>
        </TooltipContent>
      </Tooltip>
      {typeof total.operatorTokenCostUsd === 'string' &&
      typeof total.catalogTokenCostUsd === 'string' ? (
        <span className="text-[11px] text-muted-foreground">
          {m.costs_sources({
            operator: formatUsdPrecise(total.operatorTokenCostUsd),
            catalog: formatUsdPrecise(total.catalogTokenCostUsd),
          })}
        </span>
      ) : null}
    </div>
  );
}

export function ReportTable({
  report,
  breakdown,
  filter,
  applications,
  onFilterPatch,
}: {
  report: CostReport;
  breakdown: Breakdown;
  filter: CostReportQuery;
  applications: ReadonlyMap<string, string>;
  onFilterPatch: (patch: Partial<CostReportQuery>) => void;
}) {
  if (breakdown === 'service') {
    return (
      <ReportedServiceTable
        report={report}
        activeService={filter.service}
        applications={applications}
        onSelectService={(service) =>
          onFilterPatch({
            service: filter.service === service ? undefined : service,
          })
        }
      />
    );
  }

  return (
    <ModelBreakdownTable
      report={report}
      breakdown={breakdown}
      filter={filter}
      applications={applications}
      onFilterPatch={onFilterPatch}
    />
  );
}

function ModelBreakdownTable({
  report,
  breakdown,
  filter,
  applications,
  onFilterPatch,
}: {
  report: CostReport;
  breakdown: ModelBreakdown;
  filter: CostReportQuery;
  applications: ReadonlyMap<string, string>;
  onFilterPatch: (patch: Partial<CostReportQuery>) => void;
}) {
  const rows = aggregateBreakdown(report.groups, breakdown, applications);
  const createdFrom = `${filter.from}T00:00:00Z`;
  const createdTo = `${filter.to}T00:00:00Z`;

  return (
    <div className="flex flex-col gap-3">
      <Table>
        <TableHeader>
          <TableRow>
            <TableHead scope="col">{breakdownLabels[breakdown]}</TableHead>
            <TableHead scope="col" className="w-40">
              {m.costs_share()}
            </TableHead>
            <TableHead scope="col" className="text-right">
              {m.costs_known()}
            </TableHead>
            <TableHead scope="col" className="text-right">
              {m.common_calls()}
            </TableHead>
            <TableHead scope="col" className="text-right">
              {m.costs_missing()}
            </TableHead>
            <TableHead scope="col" className="text-right">
              {m.costs_search()}
            </TableHead>
            <TableHead scope="col" className="w-20 text-right">
              {m.common_runs()}
            </TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {rows.length === 0 ? (
            <TableRow>
              <TableCell
                colSpan={7}
                className="py-8 text-center text-sm text-muted-foreground"
              >
                {m.costs_no_calls()}
              </TableCell>
            </TableRow>
          ) : (
            rows.map((row) => {
              const barColor =
                row.provider === undefined
                  ? 'var(--chart-1)'
                  : PROVIDER_IDENTITY[row.provider].chartColor;
              const missing = missingCallsOf(row.total);
              const clickable = row.filterPatch !== undefined;
              const isMono =
                breakdown === 'model' ||
                breakdown === 'feature' ||
                breakdown === 'tenant';

              return (
                <TableRow
                  key={row.key}
                  className={cn(
                    clickable && 'cursor-pointer hover:bg-muted/50',
                  )}
                  onClick={() => {
                    if (row.filterPatch !== undefined) {
                      onFilterPatch(row.filterPatch);
                    }
                  }}
                >
                  <TableCell>
                    <div className="flex items-center gap-2">
                      {row.provider === undefined ? null : (
                        <ProviderLogo
                          provider={row.provider}
                          className="size-4"
                        />
                      )}
                      <div className="flex min-w-0 flex-col">
                        <div className="flex flex-wrap items-center gap-1.5">
                          <span
                            className={cn(
                              'max-w-64 truncate font-medium',
                              isMono && 'font-mono-literal text-xs',
                            )}
                          >
                            {row.label}
                          </span>
                          {row.kinds.has('subscription') &&
                          !row.kinds.has('api_key') ? (
                            <Badge
                              variant="outline"
                              className="h-5 px-1.5 text-[10px]"
                            >
                              {m.common_subscription()}
                            </Badge>
                          ) : null}
                          {clickable ? (
                            <FilterIcon
                              aria-hidden="true"
                              className="size-3 text-muted-foreground/60"
                            />
                          ) : null}
                        </div>
                        {row.secondary === undefined ? null : (
                          <span className="truncate text-[11px] text-muted-foreground">
                            {row.secondary}
                          </span>
                        )}
                      </div>
                    </div>
                  </TableCell>
                  <TableCell>
                    {row.sharePercent > 0 ? (
                      <div className="flex items-center gap-2">
                        <div className="h-1.5 flex-1 overflow-hidden rounded-full bg-muted">
                          <div
                            className="h-full rounded-full"
                            style={{
                              width: `${Math.max(2, Math.min(100, row.sharePercent))}%`,
                              backgroundColor: barColor,
                            }}
                          />
                        </div>
                        <span className="w-11 text-right font-mono-literal text-[11px] text-muted-foreground tabular-nums">
                          {formatPercent(
                            row.sharePercent,
                            row.sharePercent >= 10 ? 0 : 1,
                          )}
                        </span>
                      </div>
                    ) : (
                      <span className="text-xs text-muted-foreground">—</span>
                    )}
                  </TableCell>
                  <TableCell className="text-right tabular-nums">
                    <TokenCost total={row.total} />
                  </TableCell>
                  <TableCell className="text-right tabular-nums">
                    <div className="flex flex-col items-end">
                      <span>{formatNumber(row.total.modelCalls)}</span>
                      {row.total.subscriptionCalls > 0 ? (
                        <span className="text-[11px] text-muted-foreground">
                          {m.costs_subscription_count({
                            count: row.total.subscriptionCalls,
                          })}
                        </span>
                      ) : null}
                    </div>
                  </TableCell>
                  <TableCell className="text-right tabular-nums">
                    {row.total.unknownPriceCalls > 0 ? (
                      <Badge variant="destructive">
                        {m.costs_missing_prices({
                          count: row.total.unknownPriceCalls,
                        })}
                      </Badge>
                    ) : missing > 0 ? (
                      <span className="text-xs text-status-warn">
                        {m.costs_missing_count({ count: missing })}
                      </span>
                    ) : (
                      <span className="text-muted-foreground">—</span>
                    )}
                  </TableCell>
                  <TableCell className="text-right tabular-nums">
                    {row.total.webSearchRequests > 0 ? (
                      <div className="flex flex-col items-end">
                        <span>{row.total.webSearchRequests}</span>
                        <span className="text-[11px] text-muted-foreground">
                          {formatUsdPrecise(row.total.webSearchCostUsd)}
                        </span>
                      </div>
                    ) : (
                      <span className="text-muted-foreground">—</span>
                    )}
                  </TableCell>
                  <TableCell className="text-right">
                    {row.runsFilter === undefined ? (
                      <span className="text-xs text-muted-foreground">—</span>
                    ) : (
                      <Button
                        variant="ghost"
                        size="icon-xs"
                        asChild
                        onClick={(event) => event.stopPropagation()}
                      >
                        <Link
                          to="/runs"
                          search={{
                            applicationId:
                              row.runsFilter.applicationId ??
                              filter.applicationId,
                            model: row.runsFilter.model ?? filter.model,
                            createdFrom,
                            createdTo,
                          }}
                          aria-label={m.costs_open_runs({ name: row.label })}
                        >
                          <ArrowUpRightIcon />
                        </Link>
                      </Button>
                    )}
                  </TableCell>
                </TableRow>
              );
            })
          )}
        </TableBody>
        {rows.length > 0 ? (
          <TableFooter>
            <TableRow>
              <TableHead colSpan={2} scope="row">
                {m.costs_total_api()}
              </TableHead>
              <TableCell className="text-right tabular-nums">
                <TokenCost total={report.totals} isTotalRow />
              </TableCell>
              <TableCell className="text-right tabular-nums">
                {formatNumber(report.totals.modelCalls)}
              </TableCell>
              <TableCell className="text-right tabular-nums">
                {report.totals.unknownPriceCalls > 0 ? (
                  <Badge variant="destructive">
                    {m.costs_missing_prices({
                      count: report.totals.unknownPriceCalls,
                    })}
                  </Badge>
                ) : (
                  '—'
                )}
              </TableCell>
              <TableCell className="text-right tabular-nums">
                {report.totals.webSearchRequests > 0
                  ? formatUsdPrecise(report.totals.webSearchCostUsd)
                  : '—'}
              </TableCell>
              <TableCell />
            </TableRow>
          </TableFooter>
        ) : null}
      </Table>
      <p className="text-xs text-muted-foreground">{m.costs_table_hint()}</p>
    </div>
  );
}

function ReportedServiceTable({
  report,
  activeService,
  applications,
  onSelectService,
}: {
  report: CostReport;
  activeService: CostReportQuery['service'];
  applications: ReadonlyMap<string, string>;
  onSelectService: (service: NonNullable<CostReportQuery['service']>) => void;
}) {
  const rows = aggregateReportedServices(
    report.reportedUsageGroups,
    applications,
  );

  return (
    <div className="flex flex-col gap-3">
      <Table>
        <TableHeader>
          <TableRow>
            <TableHead scope="col">{m.costs_external_service()}</TableHead>
            <TableHead scope="col" className="w-40">
              {m.costs_share()}
            </TableHead>
            <TableHead scope="col">{m.applications_title()}</TableHead>
            <TableHead scope="col">{m.costs_features()}</TableHead>
            <TableHead scope="col" className="text-right">
              {m.costs_reported()}
            </TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {rows.length === 0 ? (
            <TableRow>
              <TableCell
                colSpan={5}
                className="py-8 text-center text-sm text-muted-foreground"
              >
                {m.costs_no_reported()}
              </TableCell>
            </TableRow>
          ) : (
            rows.map((row) => {
              const selected = activeService === row.service;
              return (
                <TableRow
                  key={row.service}
                  data-state={selected ? 'selected' : undefined}
                  className="cursor-pointer hover:bg-muted/50"
                  onClick={() => onSelectService(row.service)}
                >
                  <TableCell>
                    <div className="flex items-center gap-2">
                      <span
                        aria-hidden="true"
                        className="size-2 shrink-0 rounded-full bg-provider-external"
                      />
                      <span className="font-mono-literal text-xs font-medium">
                        {row.service}
                      </span>
                      <FilterIcon
                        aria-hidden="true"
                        className="size-3 text-muted-foreground/60"
                      />
                    </div>
                  </TableCell>
                  <TableCell>
                    <div className="flex items-center gap-2">
                      <div className="h-1.5 flex-1 overflow-hidden rounded-full bg-muted">
                        <div
                          className="h-full rounded-full bg-provider-external"
                          style={{
                            width: `${Math.max(2, Math.min(100, row.sharePercent))}%`,
                          }}
                        />
                      </div>
                      <span className="w-11 text-right font-mono-literal text-[11px] text-muted-foreground tabular-nums">
                        {formatPercent(
                          row.sharePercent,
                          row.sharePercent >= 10 ? 0 : 1,
                        )}
                      </span>
                    </div>
                  </TableCell>
                  <TableCell className="text-xs">
                    {row.applications.join(', ')}
                  </TableCell>
                  <TableCell className="font-mono-literal text-xs text-muted-foreground">
                    {row.features.length === 0 ? '—' : row.features.join(', ')}
                  </TableCell>
                  <TableCell className="text-right font-medium tabular-nums">
                    <Tooltip>
                      <TooltipTrigger asChild>
                        <span>{formatUsdPrecise(row.costUsd)}</span>
                      </TooltipTrigger>
                      <TooltipContent>
                        <span className="font-mono-literal">
                          ${row.costUsd}
                        </span>
                      </TooltipContent>
                    </Tooltip>
                  </TableCell>
                </TableRow>
              );
            })
          )}
        </TableBody>
        {rows.length > 0 ? (
          <TableFooter>
            <TableRow>
              <TableHead colSpan={4} scope="row">
                {m.costs_reported_total()}
              </TableHead>
              <TableCell className="text-right font-semibold tabular-nums">
                {formatUsdTotal(report.reportedUsageTotalUsd)}
              </TableCell>
            </TableRow>
          </TableFooter>
        ) : null}
      </Table>
      <p className="text-xs text-muted-foreground">{m.costs_reported_hint()}</p>
    </div>
  );
}

export function SubscriptionCharges({ report }: { report: CostReport }) {
  if (report.subscriptionFees.length === 0) {
    return (
      <p className="text-sm text-muted-foreground">{m.costs_no_months()}</p>
    );
  }
  return (
    <Table>
      <TableHeader>
        <TableRow>
          <TableHead scope="col">{m.costs_month_utc()}</TableHead>
          <TableHead scope="col">{m.costs_account()}</TableHead>
          <TableHead scope="col" className="text-right">
            {m.costs_fee()}
          </TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {report.subscriptionFees.map(({ month, revision }) => (
          <TableRow key={`${month}/${revision.accountId}`}>
            <TableCell className="font-mono-literal text-xs">
              {month.slice(0, 7)}
            </TableCell>
            <TableCell className="font-medium">
              {revision.accountName}
            </TableCell>
            <TableCell className="text-right tabular-nums">
              {formatUsdTotal(revision.monthlyFeeUsd)}
            </TableCell>
          </TableRow>
        ))}
      </TableBody>
      <TableFooter>
        <TableRow>
          <TableHead colSpan={2} scope="row">
            {m.costs_fixed_total()}
          </TableHead>
          <TableCell className="text-right font-semibold tabular-nums">
            {formatUsdTotal(report.subscriptionFeeTotalUsd)}
          </TableCell>
        </TableRow>
      </TableFooter>
    </Table>
  );
}
