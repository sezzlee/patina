import { m } from '@/paraglide/messages';
import type {
  CostGroup,
  CostProvider,
  CostReportQuery,
  CostTotals,
  CostReport,
  ReportedUsageGroup,
} from '@sezzlee/patina-contracts/admin';
import { z } from 'zod';
import { formatNumber, formatUsdPrecise, parseUsdNumber } from '@/lib/format';

export const breakdownSchema = z.enum([
  'application',
  'profile',
  'feature',
  'model',
  'credential',
  'service',
  'provider',
  'tenant',
]);
export type Breakdown = z.infer<typeof breakdownSchema>;

export type ModelBreakdown = Exclude<Breakdown, 'service'>;

export const breakdownLabels = {
  get application() {
    return m.common_application();
  },
  get profile() {
    return m.costs_profile();
  },
  get feature() {
    return m.costs_feature();
  },
  get model() {
    return m.common_model();
  },
  get credential() {
    return m.common_connection();
  },
  get service() {
    return m.costs_external_service();
  },
  get provider() {
    return m.common_provider();
  },
  get tenant() {
    return m.common_tenant();
  },
} as const satisfies Record<Breakdown, string>;

export const providerLabels = {
  openai: 'OpenAI',
  anthropic: 'Anthropic',
  gemini: 'Gemini',
  get openai_compatible() {
    return m.providers_compatible_name();
  },
} as const satisfies Record<CostProvider, string>;

const decimalPlaces = 15;
const usdScale = 10n ** BigInt(decimalPlaces);

function usdSubunits(amount: string) {
  const [whole = '0', fraction = ''] = amount.split('.');
  return (
    BigInt(whole) * usdScale +
    BigInt(fraction.slice(0, decimalPlaces).padEnd(decimalPlaces, '0'))
  );
}

// Compare in decimal subunits so an exact 80% never rounds below the threshold.
export function budgetPercent(spent: string, budget: string) {
  return Number((usdSubunits(spent) * 100n) / usdSubunits(budget));
}

export function addUsd(left: string, right: string): string {
  const sum = usdSubunits(left) + usdSubunits(right);
  const fraction = String(sum % usdScale)
    .padStart(decimalPlaces, '0')
    .replace(/0+$/, '');
  return fraction === ''
    ? String(sum / usdScale)
    : `${sum / usdScale}.${fraction}`;
}

export function missingCallsOf(total: CostTotals): number {
  return (
    total.unknownPriceCalls + total.unknownUsageCalls + total.awaitingUsageCalls
  );
}

export function runCountLabel(count: number) {
  return count === 1
    ? m.costs_one_run()
    : m.costs_run_count({ count: formatNumber(count) });
}

export function compactTokens(count: number) {
  return formatNumber(count, { notation: 'compact', maximumFractionDigits: 1 });
}

type Estimate = Pick<
  CostTotals,
  'subscriptionEstimateUsd' | 'subscriptionUnpricedCalls' | 'subscriptionCalls'
>;

export function apiEstimate(total: Estimate) {
  if (
    total.subscriptionCalls > 0 &&
    total.subscriptionCalls === total.subscriptionUnpricedCalls
  )
    return m.costs_no_estimate();
  return m.costs_api_equivalent({
    cost: formatUsdPrecise(total.subscriptionEstimateUsd),
  });
}

interface Dimension {
  id: string;
  label: string;
  secondary?: string | undefined;
  provider?: CostProvider;
  filterPatch?: Partial<CostReportQuery> | undefined;
}

function dimension(
  group: CostGroup,
  breakdown: ModelBreakdown,
  applications: ReadonlyMap<string, string>,
  profiles: ReadonlyMap<string, string>,
): Dimension {
  const application =
    applications.get(group.applicationId) ?? group.applicationId;
  const provider = providerLabels[group.provider];
  switch (breakdown) {
    case 'application':
      return {
        id: group.applicationId,
        label: application,
        filterPatch: { applicationId: group.applicationId },
      };
    case 'profile':
      return group.profileId === null
        ? { id: '', label: m.costs_profile_missing() }
        : {
            id: group.profileId,
            label: profiles.get(group.profileId) ?? group.profileId,
            filterPatch: { profileId: group.profileId },
          };
    case 'feature':
      return {
        id: group.feature ?? '',
        label: group.feature ?? m.costs_feature_missing(),
        filterPatch:
          group.feature === null ? undefined : { feature: group.feature },
      };
    case 'tenant':
      return {
        id: group.applicationId + '/' + group.tenantId,
        label: group.tenantId,
        secondary: application,
        filterPatch: {
          applicationId: group.applicationId,
          tenantId: group.tenantId,
        },
      };
    case 'provider':
      return {
        id: group.provider,
        label: provider,
        provider: group.provider,
        filterPatch: { provider: group.provider },
      };
    case 'model':
      return {
        id: `${group.provider}/${group.model}`,
        label: group.model,
        secondary: provider,
        provider: group.provider,
        filterPatch: { provider: group.provider, model: group.model },
      };
    case 'credential':
      return {
        id: group.credentialId ?? group.credentialName ?? '',
        label:
          group.credentialName ??
          group.credentialId ??
          m.costs_connection_unknown(),
        secondary:
          group.credentialKind === 'subscription'
            ? m.common_subscription()
            : m.common_api_key(),
        provider: group.provider,
        filterPatch:
          group.credentialId === null
            ? undefined
            : { credentialId: group.credentialId },
      };
    default: {
      const _exhaustive: never = breakdown;
      return _exhaustive;
    }
  }
}

type SpendEntry = Dimension & {
  periodStart: string;
  amount: string;
  totals?: CostTotals;
};

// External charges have no model, profile or connection. Only attribute them
// where the application actually supplied the dimension.
export function* spendEntries(
  groups: CostGroup[],
  reported: ReportedUsageGroup[],
  breakdown: Breakdown,
  applications: ReadonlyMap<string, string>,
  profiles: ReadonlyMap<string, string>,
): Generator<SpendEntry> {
  if (breakdown !== 'service') {
    for (const group of groups) {
      yield {
        ...dimension(group, breakdown, applications, profiles),
        periodStart: group.periodStart,
        amount: group.totals.knownTokenCostUsd,
        totals: group.totals,
      };
    }
  }
  for (const {
    applicationId,
    feature,
    service,
    periodStart,
    costUsd: amount,
  } of reported) {
    switch (breakdown) {
      case 'application':
        yield {
          id: applicationId,
          label: applications.get(applicationId) ?? applicationId,
          filterPatch: { applicationId },
          periodStart,
          amount,
        };
        break;
      case 'feature':
        yield {
          id: feature ?? '',
          label: feature ?? m.costs_feature_missing(),
          filterPatch: feature === null ? undefined : { feature },
          periodStart,
          amount,
        };
        break;
      case 'service':
        yield {
          id: service,
          label: service,
          filterPatch: { service },
          periodStart,
          amount,
        };
        break;
    }
  }
}

export type BreakdownRow = Dimension &
  Estimate & {
    amount: string;
    runs: number;
    tokens: number;
    missing: number;
    share: number;
  };

export function aggregateBreakdown(
  report: CostReport,
  breakdown: Breakdown,
  applications: ReadonlyMap<string, string>,
  profiles: ReadonlyMap<string, string>,
): BreakdownRow[] {
  const byId = new Map<string, BreakdownRow>();
  let total = 0;
  for (const { amount, totals, ...dim } of spendEntries(
    report.groups,
    report.reportedUsageGroups,
    breakdown,
    applications,
    profiles,
  )) {
    const row = byId.get(dim.id) ?? {
      ...dim,
      amount: '0',
      tokens: 0,
      share: 0,
      missing: 0,
      runs:
        breakdown === 'service'
          ? 0
          : (report.runCounts[breakdown][dim.id] ?? 0),
      subscriptionEstimateUsd: '0',
      subscriptionUnpricedCalls: 0,
      subscriptionCalls: 0,
    };
    row.amount = addUsd(row.amount, amount);
    total += parseUsdNumber(amount);
    if (totals) {
      row.tokens += totals.inputTokens + totals.outputTokens;
      row.missing += missingCallsOf(totals);
      row.subscriptionEstimateUsd = addUsd(
        row.subscriptionEstimateUsd,
        totals.subscriptionEstimateUsd,
      );
      row.subscriptionUnpricedCalls += totals.subscriptionUnpricedCalls;
      row.subscriptionCalls += totals.subscriptionCalls;
    }
    byId.set(dim.id, row);
  }
  const rows = Array.from(byId.values());
  for (const row of rows)
    row.share = total > 0 ? (100 * parseUsdNumber(row.amount)) / total : 0;
  return rows.toSorted(
    (a, b) =>
      parseUsdNumber(b.amount) - parseUsdNumber(a.amount) || b.runs - a.runs,
  );
}
