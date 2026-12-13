import { m } from '@/paraglide/messages';
import {
  costProviderSchema,
  runIdSchema,
  type Application,
  type CostCredentialKind,
  type CostGroup,
  type CostPeriod,
  type CostReportQuery,
  type ModelPriceRevision,
  type ReportedUsageGroup,
  type RunId,
  type SubscriptionFeeRevision,
} from '@sezzlee/patina-contracts/admin';
import { costReportQuerySchema } from '@/lib/form-contracts';
import { useQuery, useSuspenseQuery } from '@tanstack/react-query';
import {
  createFileRoute,
  type SearchSchemaInput,
} from '@tanstack/react-router';
import {
  CalendarIcon,
  RepeatIcon,
  SearchIcon,
  SlidersHorizontalIcon,
  XIcon,
} from 'lucide-react';
import { useId, useMemo, useState } from 'react';
import { z } from 'zod';
import { Combobox, type ComboboxOption } from '@/components/combobox';
import {
  breakdownLabels,
  breakdownSchema,
  providerLabels,
  type Breakdown,
} from '@/components/costs/cost-breakdown';
import {
  costReportQuery,
  modelPricesQuery,
  subscriptionFeesQuery,
} from '@/components/costs/cost-queries';
import {
  buildUtcPresets,
  matchingPresetId,
  previousPeriodRange,
} from '@/components/costs/cost-ranges';
import { CostSummaryTiles } from '@/components/costs/cost-summary-tiles';
import { ExpensiveRunsCard } from '@/components/costs/expensive-runs-card';
import { CostInput, formText } from '@/components/costs/money-fields';
import {
  PriceHistory,
  PriceRevisionForm,
} from '@/components/costs/price-revisions';
import {
  ReportTable,
  SubscriptionCharges,
} from '@/components/costs/report-table';
import { SpendStackedChart } from '@/components/costs/spend-chart';
import {
  SubscriptionFeeForm,
  SubscriptionFeeHistory,
} from '@/components/costs/subscription-fees';
import { PageBody, PageHeader } from '@/components/page-header';
import { ProviderLogo } from '@/components/providers/provider-logo';
import { RunDetailSheet } from '@/components/runs/run-detail-sheet';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Card,
  CardAction,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card';
import { FieldError } from '@/components/ui/field';
import { Input } from '@/components/ui/input';
import {
  Popover,
  PopoverContent,
  PopoverTrigger,
} from '@/components/ui/popover';
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group';
import { compareLabels, formatUsdTotal, shortId } from '@/lib/format';
import { applicationsQuery } from '@/queries';

const ALL = '__all__';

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
    await Promise.all([
      queryClient.ensureQueryData(costReportQuery(filter)),
      prev === null
        ? Promise.resolve()
        : queryClient
            .ensureQueryData(
              costReportQuery({ ...filter, from: prev.from, to: prev.to }),
            )
            .catch(() => undefined),
      queryClient.ensureQueryData(applicationsQuery),
      queryClient.ensureQueryData(modelPricesQuery),
      queryClient.ensureQueryData(subscriptionFeesQuery),
    ]);
  },
  component: CostsPage,
});

type CredentialOption = {
  id: string;
  label: string;
  kind?: CostCredentialKind;
};

function CostsPage() {
  const { breakdown, tab, ...filter } = Route.useSearch();
  const navigate = Route.useNavigate();
  const { data: report } = useSuspenseQuery(costReportQuery(filter));
  const { data: applicationList } = useSuspenseQuery(applicationsQuery);
  const { data: prices } = useSuspenseQuery(modelPricesQuery);
  const { data: fees } = useSuspenseQuery(subscriptionFeesQuery);

  const prevRange = useMemo(
    () => previousPeriodRange(filter.from, filter.to),
    [filter.from, filter.to],
  );
  const prevFilter = useMemo(
    () =>
      prevRange === null
        ? undefined
        : { ...filter, from: prevRange.from, to: prevRange.to },
    [filter, prevRange],
  );
  const previousReportQuery = useQuery({
    ...(prevFilter === undefined
      ? costReportQuery(filter)
      : costReportQuery(prevFilter)),
    enabled: prevFilter !== undefined,
  });

  const [selectedRun, setSelectedRun] = useState<RunId | null>(null);

  const [rememberedModels, setRememberedModels] = useState<string[]>([]);
  const [rememberedCredentials, setRememberedCredentials] = useState<
    CredentialOption[]
  >([]);
  const [rememberedTenants, setRememberedTenants] = useState<string[]>([]);
  const [rememberedFeatures, setRememberedFeatures] = useState<string[]>([]);
  const [rememberedServices, setRememberedServices] = useState<string[]>([]);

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

  const modelOptions = useMemo(
    () => collectModels(report.groups, prices, filter.model, rememberedModels),
    [report.groups, prices, filter.model, rememberedModels],
  );
  const credentialOptions = useMemo(
    () =>
      collectCredentials(
        report.groups,
        fees,
        filter.credentialId,
        rememberedCredentials,
      ),
    [report.groups, fees, filter.credentialId, rememberedCredentials],
  );
  const tenantOptions = useMemo(
    () => collectTenants(report.groups, filter.tenantId, rememberedTenants),
    [report.groups, filter.tenantId, rememberedTenants],
  );
  const featureOptions = useMemo(
    () =>
      collectFeatures(
        report.groups,
        report.reportedUsageGroups,
        filter.feature,
        rememberedFeatures,
      ),
    [
      report.groups,
      report.reportedUsageGroups,
      filter.feature,
      rememberedFeatures,
    ],
  );
  const serviceOptions = useMemo(
    () =>
      collectServices(
        report.reportedUsageGroups,
        filter.service,
        rememberedServices,
      ),
    [report.reportedUsageGroups, filter.service, rememberedServices],
  );

  function rememberOptions() {
    setRememberedModels(modelOptions);
    setRememberedCredentials(credentialOptions);
    setRememberedTenants(tenantOptions);
    setRememberedFeatures(featureOptions);
    setRememberedServices(serviceOptions);
  }

  function updateFilter(patch: Partial<CostReportQuery>) {
    rememberOptions();
    void navigate({
      search: {
        ...filter,
        ...patch,
        breakdown,
        tab,
      },
    });
  }

  function setTab(nextTab: CostTab) {
    void navigate({
      search: (previous) => ({ ...previous, tab: nextTab }),
    });
  }

  function setBreakdown(next: Breakdown) {
    void navigate({
      search: (previous) => ({ ...previous, breakdown: next }),
    });
  }

  const prevRangeLabel =
    prevRange === null ? undefined : `${prevRange.from} – ${prevRange.to}`;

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
            <span className="font-mono-literal text-xs text-muted-foreground tabular-nums">
              {filter.from} → {filter.to} UTC
              {prevRange === null
                ? ''
                : m.costs_days({ count: String(prevRange.days) })}
            </span>
          </div>

          <TabsContent value="spend" className="mt-4 flex flex-col gap-5">
            {/* Compact Toolbar */}
            <CostToolbar
              filter={filter}
              applications={applicationList}
              models={modelOptions}
              credentials={credentialOptions}
              tenants={tenantOptions}
              features={featureOptions}
              services={serviceOptions}
              onUpdate={updateFilter}
            />

            {/* A. Period Total + Previous Equal-Length Period Comparison */}
            <CostSummaryTiles
              report={report}
              previousReport={previousReportQuery.data}
              previousRangeLabel={prevRangeLabel}
              onOpenRates={() => setTab('rates')}
            />

            {/* B. Where did it go? */}
            <Card>
              <CardHeader className="gap-3">
                <div className="flex flex-col gap-1">
                  <CardTitle className="text-sm">{m.costs_where()}</CardTitle>
                  <CardDescription>
                    {breakdown === 'service'
                      ? m.costs_external_hint()
                      : m.costs_share_hint()}
                  </CardDescription>
                </div>
                <CardAction>
                  <ToggleGroup
                    type="single"
                    variant="outline"
                    size="sm"
                    spacing={0}
                    value={breakdown}
                    onValueChange={(value) => {
                      const parsed = breakdownSchema.safeParse(value);
                      if (parsed.success) setBreakdown(parsed.data);
                    }}
                    aria-label={m.costs_breakdown()}
                    className="flex-wrap"
                  >
                    {breakdownSchema.options.map((option) => (
                      <ToggleGroupItem
                        key={option}
                        value={option}
                        className="text-xs data-[state=on]:bg-primary data-[state=on]:text-primary-foreground"
                      >
                        {breakdownLabels[option]}
                      </ToggleGroupItem>
                    ))}
                  </ToggleGroup>
                </CardAction>
              </CardHeader>
              <CardContent>
                <ReportTable
                  report={report}
                  breakdown={breakdown}
                  filter={filter}
                  applications={applications}
                  onFilterPatch={updateFilter}
                />
              </CardContent>
            </Card>

            {/* C. What changed or spiked & Most expensive runs */}
            <div className="grid items-start gap-5 xl:grid-cols-[minmax(0,1.35fr)_minmax(340px,1fr)]">
              <Card>
                <CardHeader>
                  <CardTitle className="text-sm">{m.costs_changes()}</CardTitle>
                  <CardDescription>
                    {m.costs_trends({
                      dimension: breakdownLabels[breakdown],
                      frequency:
                        filter.period === 'day'
                          ? m.costs_daily()
                          : m.costs_monthly(),
                    })}
                  </CardDescription>
                </CardHeader>
                <CardContent>
                  <SpendStackedChart
                    groups={report.groups}
                    reportedUsageGroups={report.reportedUsageGroups}
                    breakdown={breakdown}
                    applications={applications}
                    period={filter.period}
                    from={filter.from}
                    to={filter.to}
                  />
                </CardContent>
              </Card>

              <ExpensiveRunsCard
                filter={filter}
                applications={applications}
                onSelectRun={setSelectedRun}
              />
            </div>

            {/* D. Fixed Monthly Subscriptions (separate from per-call spend) */}
            <Card className="border-dashed bg-muted/15">
              <CardHeader>
                <div className="flex items-center gap-2">
                  <RepeatIcon
                    aria-hidden="true"
                    className="size-4 text-muted-foreground"
                  />
                  <CardTitle className="text-sm">
                    {m.costs_monthly_fees()}
                  </CardTitle>
                </div>
                <CardDescription>{m.costs_monthly_hint()}</CardDescription>
                <CardAction>
                  <div className="flex items-center gap-2">
                    <Badge
                      variant="outline"
                      className="font-mono-literal tabular-nums"
                    >
                      {formatUsdTotal(report.subscriptionFeeTotalUsd)}
                    </Badge>
                    <Button
                      type="button"
                      variant="outline"
                      size="xs"
                      onClick={() => setTab('rates')}
                    >
                      {m.costs_edit_fees()}
                    </Button>
                  </div>
                </CardAction>
              </CardHeader>
              <CardContent>
                <SubscriptionCharges report={report} />
              </CardContent>
            </Card>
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
                <PriceRevisionForm knownModels={modelOptions} />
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

function CostToolbar({
  filter,
  applications,
  models,
  credentials,
  tenants,
  features,
  services,
  onUpdate,
}: {
  filter: CostReportQuery;
  applications: Application[];
  models: string[];
  credentials: CredentialOption[];
  tenants: string[];
  features: string[];
  services: string[];
  onUpdate: (patch: Partial<CostReportQuery>) => void;
}) {
  const presets = useMemo(() => buildUtcPresets(), []);
  const activePreset = matchingPresetId(filter.from, filter.to, presets);
  const [dateOpen, setDateOpen] = useState(false);
  const [invalidRange, setInvalidRange] = useState(false);
  const providerSelectId = useId();

  const appOptions: ComboboxOption[] = useMemo(
    () =>
      applications.map(({ id, name }) => ({
        value: id,
        label: name,
      })),
    [applications],
  );
  const modelOptions: ComboboxOption[] = useMemo(
    () => models.map((model) => ({ value: model, label: model, mono: true })),
    [models],
  );
  const credentialOptions: ComboboxOption[] = useMemo(
    () =>
      credentials.map((credential) => ({
        value: credential.id,
        label: credential.label,
        description:
          credential.kind === 'subscription'
            ? m.common_subscription()
            : credential.kind === 'api_key'
              ? m.common_api_key()
              : undefined,
      })),
    [credentials],
  );
  const tenantOptions: ComboboxOption[] = useMemo(
    () =>
      tenants.map((tenant) => ({ value: tenant, label: tenant, mono: true })),
    [tenants],
  );
  const featureOptions: ComboboxOption[] = useMemo(
    () =>
      features.map((feature) => ({
        value: feature,
        label: feature,
        mono: true,
      })),
    [features],
  );
  const serviceOptions: ComboboxOption[] = useMemo(
    () =>
      services.map((service) => ({
        value: service,
        label: service,
        mono: true,
      })),
    [services],
  );

  const activeDimensionCount = [
    filter.applicationId,
    filter.provider,
    filter.model,
    filter.credentialId,
    filter.tenantId,
    filter.feature,
    filter.service,
  ].filter((value) => value !== undefined).length;

  return (
    <div className="flex flex-col gap-2.5 rounded-xl border bg-card p-3">
      {/* Row 1: Date presets + Custom UTC Popover + Period granularity */}
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2">
          <ToggleGroup
            type="single"
            variant="outline"
            size="sm"
            spacing={0}
            value={activePreset ?? ''}
            onValueChange={(value) => {
              const preset = presets.find((item) => item.id === value);
              if (preset !== undefined) {
                onUpdate({
                  from: preset.from,
                  to: preset.to,
                  period: preset.period,
                });
              }
            }}
            aria-label={m.costs_presets()}
          >
            {presets.map((preset) => (
              <ToggleGroupItem
                key={preset.id}
                value={preset.id}
                className="text-xs data-[state=on]:bg-primary data-[state=on]:text-primary-foreground"
              >
                {preset.label}
              </ToggleGroupItem>
            ))}
          </ToggleGroup>

          <Popover open={dateOpen} onOpenChange={setDateOpen}>
            <PopoverTrigger asChild>
              <Button
                type="button"
                variant={activePreset === undefined ? 'default' : 'outline'}
                size="sm"
                className="h-7 gap-1.5 font-mono-literal text-xs tabular-nums"
              >
                <CalendarIcon data-icon="inline-start" />
                {filter.from} – {filter.to}
              </Button>
            </PopoverTrigger>
            <PopoverContent align="start" className="w-80">
              <form
                key={`${filter.from}/${filter.to}`}
                className="flex flex-col gap-3"
                onSubmit={(event) => {
                  event.preventDefault();
                  const form = new FormData(event.currentTarget);
                  const parsed = costReportQuerySchema.safeParse({
                    ...filter,
                    from: formText(form, 'from'),
                    to: formText(form, 'to'),
                  });
                  setInvalidRange(!parsed.success);
                  if (parsed.success) {
                    onUpdate({ from: parsed.data.from, to: parsed.data.to });
                    setDateOpen(false);
                  }
                }}
              >
                <div className="grid grid-cols-2 gap-2.5">
                  <CostInput
                    label={m.costs_start()}
                    name="from"
                    type="date"
                    defaultValue={filter.from}
                    required
                  />
                  <CostInput
                    label={m.costs_end()}
                    name="to"
                    type="date"
                    defaultValue={filter.to}
                    required
                  />
                </div>
                {invalidRange ? (
                  <FieldError>{m.costs_invalid_dates()}</FieldError>
                ) : null}
                <Button type="submit" size="sm">
                  {m.costs_apply()}
                </Button>
              </form>
            </PopoverContent>
          </Popover>
        </div>

        <div className="flex items-center gap-2">
          <ToggleGroup
            type="single"
            variant="outline"
            size="sm"
            spacing={0}
            value={filter.period}
            onValueChange={(value) => {
              if (value === 'day' || value === 'month') {
                onUpdate({ period: value as CostPeriod });
              }
            }}
            aria-label={m.costs_interval()}
          >
            <ToggleGroupItem
              value="day"
              className="text-xs data-[state=on]:bg-primary data-[state=on]:text-primary-foreground"
            >
              {m.costs_daily()}
            </ToggleGroupItem>
            <ToggleGroupItem
              value="month"
              className="text-xs data-[state=on]:bg-primary data-[state=on]:text-primary-foreground"
            >
              {m.costs_monthly()}
            </ToggleGroupItem>
          </ToggleGroup>

          {activeDimensionCount > 0 ? (
            <Button
              type="button"
              variant="ghost"
              size="sm"
              className="h-7 gap-1 px-2 text-xs text-muted-foreground"
              onClick={() =>
                onUpdate({
                  applicationId: undefined,
                  provider: undefined,
                  model: undefined,
                  credentialId: undefined,
                  tenantId: undefined,
                  feature: undefined,
                  service: undefined,
                })
              }
            >
              <XIcon data-icon="inline-start" />
              {m.costs_clear({ count: activeDimensionCount })}
            </Button>
          ) : null}
        </div>
      </div>

      {/* Row 2: Compact dimension pickers */}
      <div className="grid gap-2 border-t pt-2.5 sm:grid-cols-2 md:grid-cols-4 xl:grid-cols-7">
        <Combobox
          ariaLabel={m.runs_application_filter()}
          value={filter.applicationId ?? ''}
          onValueChange={(value) =>
            onUpdate({
              applicationId:
                value === ''
                  ? undefined
                  : applications.find(({ id }) => id === value)?.id,
            })
          }
          options={appOptions}
          placeholder={m.common_application()}
          searchPlaceholder={m.common_search_apps()}
          clearLabel={m.common_all_apps()}
        />

        <Select
          value={filter.provider ?? ALL}
          onValueChange={(value) => {
            const parsed = costProviderSchema.safeParse(value);
            onUpdate({
              provider: parsed.success ? parsed.data : undefined,
            });
          }}
        >
          <SelectTrigger
            id={providerSelectId}
            aria-label={m.costs_provider_filter()}
            className="h-8 w-full text-xs"
          >
            <SelectValue placeholder={m.common_provider()} />
          </SelectTrigger>
          <SelectContent>
            <SelectGroup>
              <SelectItem value={ALL}>{m.common_all_providers()}</SelectItem>
              {costProviderSchema.options.map((provider) => (
                <SelectItem key={provider} value={provider}>
                  <span className="inline-flex items-center gap-2">
                    <ProviderLogo provider={provider} className="size-3.5" />
                    <span>{providerLabels[provider]}</span>
                  </span>
                </SelectItem>
              ))}
            </SelectGroup>
          </SelectContent>
        </Select>

        <Combobox
          ariaLabel={m.costs_model_filter()}
          value={filter.model ?? ''}
          onValueChange={(value) =>
            onUpdate({ model: value === '' ? undefined : value })
          }
          options={modelOptions}
          placeholder={m.common_model()}
          searchPlaceholder={m.common_search_models()}
          clearLabel={m.common_all_models()}
          allowCustom
          mono
        />

        <Combobox
          ariaLabel={m.costs_connection_filter()}
          value={filter.credentialId ?? ''}
          onValueChange={(value) =>
            onUpdate({ credentialId: value === '' ? undefined : value })
          }
          options={credentialOptions}
          placeholder={m.common_connection()}
          searchPlaceholder={m.common_search_connections()}
          clearLabel={m.common_all_connections()}
        />

        <Combobox
          ariaLabel={m.costs_feature_filter()}
          value={filter.feature ?? ''}
          onValueChange={(value) =>
            onUpdate({ feature: value === '' ? undefined : value })
          }
          options={featureOptions}
          placeholder={m.costs_feature()}
          searchPlaceholder={m.costs_search_features()}
          clearLabel={m.costs_all_features()}
          allowCustom
          mono
        />

        <Combobox
          ariaLabel={m.costs_tenant_filter()}
          value={filter.tenantId ?? ''}
          onValueChange={(value) =>
            onUpdate({ tenantId: value === '' ? undefined : value })
          }
          options={tenantOptions}
          placeholder={m.common_tenant()}
          searchPlaceholder={m.costs_search_tenants()}
          clearLabel={m.costs_all_tenants()}
          allowCustom
          mono
        />

        <Combobox
          ariaLabel={m.costs_external_filter()}
          value={filter.service ?? ''}
          onValueChange={(value) => {
            if (value === '') {
              onUpdate({ service: undefined });
              return;
            }
            const parsed = costReportQuerySchema.shape.service.safeParse(value);
            if (parsed.success) onUpdate({ service: parsed.data });
          }}
          options={serviceOptions}
          placeholder={m.costs_external_service()}
          searchPlaceholder={m.costs_search_services()}
          clearLabel={m.costs_all_services()}
          allowCustom
          mono
        />
      </div>

      {activeDimensionCount === 0 ? null : (
        <div className="flex flex-wrap items-center gap-1.5 text-xs">
          <SlidersHorizontalIcon
            aria-hidden="true"
            className="size-3.5 text-muted-foreground"
          />
          {filter.applicationId === undefined ? null : (
            <FilterChip
              label={m.costs_app_label({
                name:
                  applications.find(({ id }) => id === filter.applicationId)
                    ?.name ?? filter.applicationId,
              })}
              onRemove={() => onUpdate({ applicationId: undefined })}
            />
          )}
          {filter.provider === undefined ? null : (
            <FilterChip
              label={m.costs_provider_label({
                name: providerLabels[filter.provider],
              })}
              onRemove={() => onUpdate({ provider: undefined })}
            />
          )}
          {filter.model === undefined ? null : (
            <FilterChip
              label={m.costs_model_label({ name: filter.model })}
              onRemove={() => onUpdate({ model: undefined })}
            />
          )}
          {filter.credentialId === undefined ? null : (
            <FilterChip
              label={m.costs_connection_label({
                name:
                  credentials.find(({ id }) => id === filter.credentialId)
                    ?.label ?? shortId(filter.credentialId),
              })}
              onRemove={() => onUpdate({ credentialId: undefined })}
            />
          )}
          {filter.feature === undefined ? null : (
            <FilterChip
              label={m.costs_feature_label({ name: filter.feature })}
              onRemove={() => onUpdate({ feature: undefined })}
            />
          )}
          {filter.tenantId === undefined ? null : (
            <FilterChip
              label={m.costs_tenant_label({ name: filter.tenantId })}
              onRemove={() => onUpdate({ tenantId: undefined })}
            />
          )}
          {filter.service === undefined ? null : (
            <FilterChip
              label={m.costs_service_label({ name: filter.service })}
              onRemove={() => onUpdate({ service: undefined })}
            />
          )}
        </div>
      )}
    </div>
  );
}

function FilterChip({
  label,
  onRemove,
}: {
  label: string;
  onRemove: () => void;
}) {
  return (
    <Badge variant="secondary" className="gap-1 pr-1 font-normal">
      <span className="max-w-48 truncate">{label}</span>
      <button
        type="button"
        onClick={onRemove}
        aria-label={m.costs_remove_filter({ name: label })}
        className="rounded-xs p-0.5 text-muted-foreground hover:bg-foreground/10 hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
      >
        <XIcon aria-hidden="true" className="size-3" />
      </button>
    </Badge>
  );
}

function collectModels(
  groups: CostGroup[],
  prices: ModelPriceRevision[],
  activeModel: string | undefined,
  remembered: readonly string[],
): string[] {
  const seen = new Set<string>(remembered);
  for (const group of groups) seen.add(group.model);
  for (const revision of prices) seen.add(revision.model);
  if (activeModel !== undefined) seen.add(activeModel);
  return Array.from(seen).toSorted();
}

function collectCredentials(
  groups: CostGroup[],
  fees: SubscriptionFeeRevision[],
  activeCredentialId: string | undefined,
  remembered: readonly CredentialOption[],
): CredentialOption[] {
  const seen = new Map<string, CredentialOption>(
    remembered.map((item) => [item.id, item]),
  );
  for (const fee of fees) {
    if (!seen.has(fee.accountId)) {
      seen.set(fee.accountId, {
        id: fee.accountId,
        label: fee.accountName,
        kind: 'subscription',
      });
    }
  }
  for (const group of groups) {
    if (group.credentialId === null) continue;
    seen.set(group.credentialId, {
      id: group.credentialId,
      label: group.credentialName ?? shortId(group.credentialId),
      kind: group.credentialKind,
    });
  }
  if (activeCredentialId !== undefined && !seen.has(activeCredentialId)) {
    seen.set(activeCredentialId, {
      id: activeCredentialId,
      label: shortId(activeCredentialId),
    });
  }
  return Array.from(seen.values()).toSorted((left, right) =>
    compareLabels(left.label, right.label),
  );
}

function collectTenants(
  groups: CostGroup[],
  activeTenant: string | undefined,
  remembered: readonly string[],
): string[] {
  const seen = new Set<string>(remembered);
  for (const group of groups) {
    if (group.tenantId.length > 0) seen.add(group.tenantId);
  }
  if (activeTenant !== undefined && activeTenant.length > 0) {
    seen.add(activeTenant);
  }
  return Array.from(seen).toSorted();
}

function collectFeatures(
  groups: CostGroup[],
  reportedGroups: ReportedUsageGroup[],
  activeFeature: string | undefined,
  remembered: readonly string[],
): string[] {
  const seen = new Set<string>(remembered);
  for (const group of groups) {
    if (group.feature !== null && group.feature.length > 0) {
      seen.add(group.feature);
    }
  }
  for (const group of reportedGroups) {
    if (group.feature !== null && group.feature.length > 0) {
      seen.add(group.feature);
    }
  }
  if (activeFeature !== undefined && activeFeature.length > 0) {
    seen.add(activeFeature);
  }
  return Array.from(seen).toSorted();
}

function collectServices(
  reportedGroups: ReportedUsageGroup[],
  activeService: string | undefined,
  remembered: readonly string[],
): string[] {
  const seen = new Set<string>(remembered);
  for (const group of reportedGroups) {
    if (group.service.length > 0) seen.add(group.service);
  }
  if (activeService !== undefined && activeService.length > 0) {
    seen.add(activeService);
  }
  return Array.from(seen).toSorted();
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
