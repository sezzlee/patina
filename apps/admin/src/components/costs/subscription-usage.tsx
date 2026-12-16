import type { CostReport } from '@sezzlee/patina-contracts/admin';
import { useQuery } from '@tanstack/react-query';
import {
  SUBSCRIPTION_PROVIDER_LABEL,
  subscriptionFamilyOf,
} from '@/components/providers/provider-logo';
import { SubscriptionState } from '@/components/providers/subscription-row';
import { subscriptionsQuery } from '@/queries';
import { m } from '@/paraglide/messages';
import { formatUsdTotal } from '@/lib/format';
import {
  Table,
  TableBody,
  TableRow,
  TableHead,
  TableCell,
  TableHeader,
  TableFooter,
} from '@/components/ui/table';
import { Button } from '@/components/ui/button';
import {
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
} from '@/components/ui/collapsible';
import { Empty, EmptyDescription } from '@/components/ui/empty';
import { ChevronDownIcon } from 'lucide-react';
import {
  aggregateBreakdown,
  compactTokens,
  apiEstimate,
  runCountLabel,
} from './cost-breakdown';

export function SubscriptionUsage({ report }: { report: CostReport }) {
  const accounts = useQuery(subscriptionsQuery);
  const rows = aggregateBreakdown(
    {
      ...report,
      groups: report.groups.filter(
        (group) => group.credentialKind === 'subscription',
      ),
    },
    'credential',
    new Map(),
    new Map(),
  );
  const byName = new Map(
    accounts.data?.map((account) => [account.name, account]),
  );
  return (
    <>
      {rows.length === 0 ? (
        <Empty>
          <EmptyDescription>{m.costs_no_subscriptions()}</EmptyDescription>
        </Empty>
      ) : (
        <ul className="divide-y rounded-xl border bg-card">
          {rows.map((row) => {
            const match = byName.get(row.label);
            const account =
              match && subscriptionFamilyOf(match.provider) === row.provider
                ? match
                : undefined;
            return (
              <li
                key={row.id}
                className="flex flex-col gap-4 p-4 text-sm tabular-nums"
              >
                <div className="flex flex-wrap items-start justify-between gap-2">
                  <div className="flex min-w-0 flex-col gap-1">
                    <span className="font-medium wrap-anywhere">
                      {account
                        ? SUBSCRIPTION_PROVIDER_LABEL[account.provider] + ' · '
                        : null}
                      {row.label}
                    </span>
                    <span className="text-muted-foreground">
                      {m.costs_run_tokens({
                        runs: runCountLabel(row.runs),
                        tokens: compactTokens(row.tokens),
                      })}
                    </span>
                  </div>
                  <div className="flex flex-col gap-1 sm:text-right">
                    <span>{apiEstimate(row)}</span>
                    {row.subscriptionUnpricedCalls > 0 ? (
                      <span className="text-xs text-muted-foreground">
                        {m.costs_unpriced({
                          count: row.subscriptionUnpricedCalls,
                        })}
                      </span>
                    ) : null}
                  </div>
                </div>
                {account?.status === 'active' ? (
                  <SubscriptionState account={account} />
                ) : null}
              </li>
            );
          })}
        </ul>
      )}
      {report.subscriptionFees.length > 0 ? (
        <Collapsible>
          <CollapsibleTrigger asChild>
            <Button variant="ghost" size="sm">
              {m.costs_monthly_fees()}
              <ChevronDownIcon data-icon="inline-end" />
            </Button>
          </CollapsibleTrigger>
          <CollapsibleContent>
            <SubscriptionCharges report={report} />
          </CollapsibleContent>
        </Collapsible>
      ) : null}
    </>
  );
}

function SubscriptionCharges({ report }: { report: CostReport }) {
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
