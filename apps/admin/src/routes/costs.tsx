import { m } from '@/paraglide/messages';
import {
  runIdSchema,
  type RunId,
  type CostReportQuery,
} from '@sezzlee/patina-contracts/admin';
import { costReportQuerySchema } from '@/lib/form-contracts';
import { useQuery, useSuspenseQuery } from '@tanstack/react-query';
import {
  createFileRoute,
  type SearchSchemaInput,
} from '@tanstack/react-router';
import { SearchIcon } from 'lucide-react';
import { useMemo, useState } from 'react';
import { z } from 'zod';
import {
  breakdownLabels,
  breakdownSchema,
  type Breakdown,
} from '@/components/costs/cost-breakdown';
import {
  costReportQuery,
  modelPricesQuery,
  subscriptionFeesQuery,
} from '@/components/costs/cost-queries';
import { previousPeriodRange } from '@/components/costs/cost-ranges';
import { CostToolbar } from '@/components/costs/cost-toolbar';
import { useFilterOptions } from '@/components/costs/filter-options';
import { LowCacheWarnings } from '@/components/costs/cache-share';
import { BudgetWarnings } from '@/components/costs/budget-warnings';
import { SubscriptionUsage } from '@/components/costs/subscription-usage';
import { PageSection } from '@/components/page-section';
import { CostSummaryTiles } from '@/components/costs/cost-summary-tiles';
import { ExpensiveRunsCard } from '@/components/costs/expensive-runs-card';

import {
  PriceHistory,
  PriceRevisionForm,
} from '@/components/costs/price-revisions';
import { ReportTable } from '@/components/costs/report-table';
import { SpendStackedChart } from '@/components/costs/spend-chart';
import {
  SubscriptionFeeForm,
  SubscriptionFeeHistory,
} from '@/components/costs/subscription-fees';
import { PageBody, PageHeader } from '@/components/page-header';

import { RunDetailSheet } from '@/components/runs/run-detail-sheet';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import {
  applicationsQuery,
  costBudgetsQuery,
  profilesQuery,
  subscriptionsQuery,
} from '@/queries';
const costTabSchema = z.enum(['spend', 'rates']);
type CostTab = z.infer<typeof costTabSchema>;

const reportFields = costReportQuerySchema.safeExtend({
  breakdown: breakdownSchema,
  tab: costTabSchema,
});

function currentMonth(): CostReportQuery {
  const now = new Date();
  return {
    period: 'day',
    from: new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), 1))
      .toISOString()
      .slice(0, 10),
    to: new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth() + 1, 1))
      .toISOString()
      .slice(0, 10),
  };
}

type CostSearch = Partial<CostReportQuery> & {
  breakdown?: Breakdown;
  tab?: CostTab;
};

export const Route = createFileRoute('/costs')({
  validateSearch: (search: CostSearch & SearchSchemaInput) => {
    const parsed = reportFields.safeParse({
      ...currentMonth(),
      ...search,
      breakdown: breakdownSchema.catch('application').parse(search.breakdown),
      tab: costTabSchema.catch('spend').parse(search.tab),
    });
    return parsed.success
      ? parsed.data
      : {
          ...currentMonth(),
          breakdown: breakdownSchema.enum.application,
          tab: costTabSchema.enum.spend,
        };
  },
  loaderDeps: ({ search: { breakdown: _breakdown, tab: _tab, ...filter } }) =>
    filter,
  loader: async ({ context: { queryClient }, deps: filter }) => {
    const prev = previousPeriodRange(filter.from, filter.to);
    void queryClient.prefetchQuery(costBudgetsQuery);
    void queryClient.prefetchQuery(subscriptionsQuery);
    if (prev)
      void queryClient.prefetchQuery(
        costReportQuery({ ...filter, from: prev.from, to: prev.to }),
      );
    await Promise.all([
      queryClient.ensureQueryData(profilesQuery),
      queryClient.ensureQueryData(costReportQuery(filter)),
      queryClient.ensureQueryData(applicationsQuery),
      queryClient.ensureQueryData(modelPricesQuery),
      queryClient.ensureQueryData(subscriptionFeesQuery),
    ]);
  },
  component: CostsPage,
});

function CostsPage() {
  const { breakdown, tab, ...filter } = Route.useSearch();
  const navigate = Route.useNavigate();
  const { data: report } = useSuspenseQuery(costReportQuery(filter));
  const { data: applicationList } = useSuspenseQuery(applicationsQuery);
  const { data: prices } = useSuspenseQuery(modelPricesQuery);
  const { data: fees } = useSuspenseQuery(subscriptionFeesQuery);

  const { data: profileList } = useSuspenseQuery(profilesQuery);
  const profiles = useMemo(
    () => new Map(profileList.map(({ id, displayName }) => [id, displayName])),
    [profileList],
  );
  const { rememberOptions, ...options } = useFilterOptions(
    report,
    filter,
    prices,
    fees,
  );
  const [selectedRun, setSelectedRun] = useState<RunId | null>(null);
  const prev = previousPeriodRange(filter.from, filter.to);
  const previous = useQuery({
    ...costReportQuery(
      prev ? { ...filter, from: prev.from, to: prev.to } : filter,
    ),
    enabled: prev !== null,
  });
  const applications = useMemo(
    () =>
      new Map(
        applicationList.map((application) => [
          application.id,
          application.name,
        ]),
      ),
    [applicationList],
  );

  function updateFilter(patch: Partial<CostReportQuery>) {
    rememberOptions();
    void navigate({
      search: {
        ...filter,
        ...patch,
        breakdown,
        tab,
      },
      resetScroll: false,
    });
  }

  function setTab(nextTab: CostTab) {
    void navigate({
      search: (previous) => ({ ...previous, tab: nextTab }),
      resetScroll: false,
    });
  }

  function setBreakdown(next: Breakdown) {
    void navigate({
      search: (previous) => ({ ...previous, breakdown: next }),
      resetScroll: false,
    });
  }

  return (
    <>
      <PageHeader
        title={m.nav_costs()}
        description={m.costs_description()}
        actions={<FindRunCostForm onFound={setSelectedRun} />}
      />
      <PageBody>
        <Tabs
          value={tab}
          onValueChange={(value) => {
            const parsed = costTabSchema.safeParse(value);
            if (parsed.success) setTab(parsed.data);
          }}
        >
          <div className="flex flex-wrap items-center justify-between gap-3">
            <TabsList>
              <TabsTrigger value="spend">{m.costs_spending()}</TabsTrigger>
              <TabsTrigger value="rates">
                <span>{m.costs_rates()}</span>
                {report.totals.unknownPriceCalls > 0 ? (
                  <Badge variant="destructive" className="h-4 px-1 text-[10px]">
                    {report.totals.unknownPriceCalls}
                  </Badge>
                ) : null}
              </TabsTrigger>
            </TabsList>
          </div>
          <TabsContent
            value="spend"
            className="mt-4 flex min-w-0 flex-col gap-4"
          >
            <BudgetWarnings />
            <LowCacheWarnings report={report} applications={applications} />
            <CostToolbar
              filter={filter}
              applications={applicationList}
              profiles={profiles}
              {...options}
              onUpdate={updateFilter}
            />
            <CostSummaryTiles
              report={report}
              previousReport={previous.data}
              onOpenRates={() => setTab('rates')}
            />
            <div className="divide-y">
              <PageSection
                title={m.costs_changes()}
                description={m.costs_trends({
                  dimension: breakdownLabels[breakdown],
                  frequency:
                    filter.period === 'day'
                      ? m.costs_daily()
                      : m.costs_monthly(),
                })}
              >
                <SpendStackedChart
                  groups={report.groups}
                  reportedUsageGroups={report.reportedUsageGroups}
                  breakdown={breakdown}
                  applications={applications}
                  profiles={profiles}
                  period={filter.period}
                  from={filter.from}
                  to={filter.to}
                />
              </PageSection>
              <PageSection
                title={m.costs_where()}
                description={
                  breakdown === 'service'
                    ? m.costs_external_hint()
                    : breakdown === 'application' || breakdown === 'feature'
                      ? m.costs_share_hint()
                      : m.costs_model_share_hint()
                }
              >
                <ReportTable
                  report={report}
                  breakdown={breakdown}
                  applications={applications}
                  profiles={profiles}
                  onFilterPatch={updateFilter}
                  onBreakdown={setBreakdown}
                />
              </PageSection>
              <PageSection
                title={m.costs_subscriptions()}
                description={m.costs_subscriptions_help()}
                actions={
                  <Button
                    variant="outline"
                    size="sm"
                    onClick={() => setTab('rates')}
                  >
                    {m.costs_edit_fees()}
                  </Button>
                }
              >
                <SubscriptionUsage report={report} />
              </PageSection>
              <ExpensiveRunsCard
                filter={filter}
                applications={applications}
                onSelectRun={setSelectedRun}
              />
            </div>
          </TabsContent>
          <TabsContent value="rates" className="mt-4 flex flex-col gap-5">
            <Card>
              <CardHeader>
                <CardTitle className="text-sm">
                  {m.costs_model_prices()}
                </CardTitle>
                <CardDescription>{m.costs_price_hint()}</CardDescription>
              </CardHeader>
              <CardContent className="flex flex-col gap-5">
                <PriceRevisionForm knownModels={options.models} />
                <PriceHistory revisions={prices} />
              </CardContent>
            </Card>

            <Card>
              <CardHeader>
                <CardTitle className="text-sm">{m.costs_fee_rates()}</CardTitle>
                <CardDescription>{m.costs_fee_hint()}</CardDescription>
              </CardHeader>
              <CardContent className="flex flex-col gap-5">
                <SubscriptionFeeForm revisions={fees} groups={report.groups} />
                <SubscriptionFeeHistory revisions={fees} />
              </CardContent>
            </Card>
          </TabsContent>
        </Tabs>
      </PageBody>

      <RunDetailSheet
        runId={selectedRun}
        open={selectedRun !== null}
        onOpenChange={(open) => {
          if (!open) setSelectedRun(null);
        }}
      />
    </>
  );
}

function FindRunCostForm({ onFound }: { onFound: (runId: RunId) => void }) {
  const [value, setValue] = useState('');
  const [invalid, setInvalid] = useState(false);

  return (
    <form
      className="flex flex-col items-end gap-1"
      onSubmit={(event) => {
        event.preventDefault();
        const parsed = runIdSchema.safeParse(value.trim());
        if (!parsed.success) {
          setInvalid(true);
          return;
        }
        setInvalid(false);
        onFound(parsed.data);
      }}
    >
      <div className="flex items-center gap-1.5">
        <Input
          type="search"
          value={value}
          onChange={(event) => {
            setValue(event.currentTarget.value);
            if (invalid) setInvalid(false);
          }}
          placeholder={m.costs_lookup()}
          aria-label={m.costs_lookup_label()}
          aria-invalid={invalid || undefined}
          className="h-8 w-52 font-mono-literal text-xs sm:w-60"
        />
        <Button type="submit" variant="outline" size="sm">
          <SearchIcon data-icon="inline-start" />
          {m.common_find()}
        </Button>
      </div>
      {invalid ? (
        <span role="alert" className="text-xs text-destructive">
          {m.costs_invalid_run()}
        </span>
      ) : null}
    </form>
  );
}
