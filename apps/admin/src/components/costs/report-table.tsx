import type {
  CostReport,
  CostReportQuery,
} from '@sezzlee/patina-contracts/admin';
import { ChevronDownIcon } from 'lucide-react';
import { Progress } from '@/components/ui/progress';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuGroup,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Empty, EmptyDescription } from '@/components/ui/empty';
import {
  Table,
  TableBody,
  TableRow,
  TableHead,
  TableCell,
  TableHeader,
} from '@/components/ui/table';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import {
  formatNumber,
  formatPercent,
  formatUsdPrecise,
  parseUsdNumber,
} from '@/lib/format';
import { m } from '@/paraglide/messages';
import {
  aggregateBreakdown,
  apiEstimate,
  breakdownLabels,
  breakdownSchema,
  type Breakdown,
  type BreakdownRow,
} from './cost-breakdown';

const primary: Breakdown[] = ['application', 'profile', 'model', 'credential'];
const more = breakdownSchema.options.filter(
  (value) => !primary.includes(value),
);

export function ReportTable({
  report,
  breakdown,
  applications,
  profiles,
  onFilterPatch,
  onBreakdown,
}: {
  report: CostReport;
  breakdown: Breakdown;
  applications: ReadonlyMap<string, string>;
  profiles: ReadonlyMap<string, string>;
  onFilterPatch: (patch: Partial<CostReportQuery>) => void;
  onBreakdown: (value: Breakdown) => void;
}) {
  const rows = aggregateBreakdown(report, breakdown, applications, profiles);
  const tabs = primary.includes(breakdown) ? primary : [...primary, breakdown];
  return (
    <Tabs
      value={breakdown}
      onValueChange={(value) => {
        const parsed = breakdownSchema.safeParse(value);
        if (parsed.success) onBreakdown(parsed.data);
      }}
    >
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="max-w-full overflow-x-auto pb-1">
          <TabsList variant="line" aria-label={m.costs_breakdown()}>
            {tabs.map((value) => (
              <TabsTrigger key={value} value={value}>
                {breakdownLabels[value]}
              </TabsTrigger>
            ))}
          </TabsList>
        </div>
        <DropdownMenu>
          <DropdownMenuTrigger asChild>
            <Button variant="ghost" size="sm">
              {m.costs_more()}
              <ChevronDownIcon data-icon="inline-end" />
            </Button>
          </DropdownMenuTrigger>
          <DropdownMenuContent align="end">
            <DropdownMenuGroup>
              {more.map((value) => (
                <DropdownMenuItem
                  key={value}
                  onSelect={() => onBreakdown(value)}
                >
                  {breakdownLabels[value]}
                </DropdownMenuItem>
              ))}
            </DropdownMenuGroup>
          </DropdownMenuContent>
        </DropdownMenu>
      </div>
      <TabsContent value={breakdown}>
        {rows.length === 0 ? (
          <Empty>
            <EmptyDescription>
              {breakdown === 'service'
                ? m.costs_no_reported()
                : m.costs_no_calls()}
            </EmptyDescription>
          </Empty>
        ) : (
          <Table className="tabular-nums">
            <TableHeader>
              <TableRow>
                <TableHead scope="col">{breakdownLabels[breakdown]}</TableHead>
                <TableHead scope="col" className="text-right">
                  {m.costs_spending()}
                </TableHead>
                <TableHead scope="col" className="text-right">
                  {m.costs_share()}
                </TableHead>
                {breakdown === 'service' ? null : (
                  <TableHead scope="col" className="text-right">
                    {m.costs_runs()}
                  </TableHead>
                )}
              </TableRow>
            </TableHeader>
            <TableBody>
              {rows.map((row) => {
                const patch = row.filterPatch;
                return (
                  <TableRow key={row.id} className="relative">
                    <TableCell className="max-w-56 whitespace-normal">
                      {patch ? (
                        <button
                          type="button"
                          onClick={() => onFilterPatch(patch)}
                          className="cursor-pointer text-left font-medium wrap-anywhere after:absolute after:inset-0 hover:underline focus-visible:underline"
                        >
                          {row.label}
                        </button>
                      ) : (
                        row.label
                      )}
                      {row.secondary ? (
                        <div className="text-xs text-muted-foreground">
                          {row.secondary}
                        </div>
                      ) : null}
                    </TableCell>
                    <TableCell className="text-right">
                      <RowSpend row={row} />
                    </TableCell>
                    <TableCell className="text-right">
                      {row.share > 0 ? (
                        <div className="flex items-center justify-end gap-2">
                          <Progress
                            aria-hidden
                            value={Math.min(row.share, 100)}
                            className="hidden w-14 lg:block"
                          />
                          {row.share < 0.1
                            ? '<' + formatPercent(0.1, 1)
                            : formatPercent(row.share, 1)}
                        </div>
                      ) : (
                        '—'
                      )}
                    </TableCell>
                    {breakdown === 'service' ? null : (
                      <TableCell className="text-right">
                        {row.runs > 0 ? formatNumber(row.runs) : '—'}
                      </TableCell>
                    )}
                  </TableRow>
                );
              })}
            </TableBody>
          </Table>
        )}
      </TabsContent>
    </Tabs>
  );
}

function RowSpend({ row }: { row: BreakdownRow }) {
  const hasSpend = parseUsdNumber(row.amount) > 0;
  return (
    <div className="flex flex-col gap-0.5 whitespace-normal">
      {hasSpend || (row.subscriptionCalls === 0 && !row.missing) ? (
        <span className="font-medium">{formatUsdPrecise(row.amount)}</span>
      ) : null}
      {row.missing > 0 ? (
        <span className="text-xs text-muted-foreground">
          {m.costs_incomplete({ count: row.missing })}
        </span>
      ) : null}
      {row.subscriptionCalls > 0 ? (
        <span className="text-xs text-muted-foreground">
          {apiEstimate(row)}
        </span>
      ) : null}
      {row.subscriptionUnpricedCalls > 0 &&
      row.subscriptionUnpricedCalls < row.subscriptionCalls ? (
        <span className="text-xs text-muted-foreground">
          {m.costs_partial_note()}
        </span>
      ) : null}
    </div>
  );
}
