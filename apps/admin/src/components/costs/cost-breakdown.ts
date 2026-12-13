import { m } from '@/paraglide/messages';
import type {
  CostGroup,
  CostProvider,
  CostReportQuery,
  CostTotals,
  ReportedUsageGroup,
} from '@sezzlee/patina-contracts/admin';
import { z } from 'zod';
import { compareLabels, formatUsdPrecise, parseUsdNumber } from '@/lib/format';

export const breakdownSchema = z.enum([
  'application',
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
} as const satisfies Record<CostProvider, string>;

export function formatUsd(amount: string): string {
  return formatUsdPrecise(amount);
}

const decimalPlaces = 15;
const usdScale = 10n ** BigInt(decimalPlaces);

export function addUsd(left: string, right: string): string {
  function subunits(amount: string) {
    const [whole = '0', fraction = ''] = amount.split('.');
    return (
      BigInt(whole) * usdScale +
      BigInt(fraction.slice(0, decimalPlaces).padEnd(decimalPlaces, '0'))
    );
  }

  const sum = subunits(left) + subunits(right);
  const fraction = String(sum % usdScale)
    .padStart(decimalPlaces, '0')
    .replace(/0+$/, '');
  return fraction === ''
    ? String(sum / usdScale)
    : `${sum / usdScale}.${fraction}`;
}

function addSourceUsd(
  left?: string | null,
  right?: string | null,
): string | null {
  if (typeof left !== 'string') return right ?? null;
  return typeof right === 'string' ? addUsd(left, right) : left;
}

export function addTotals(left: CostTotals, right: CostTotals): CostTotals {
  return {
    knownTokenCostUsd: addUsd(left.knownTokenCostUsd, right.knownTokenCostUsd),
    operatorTokenCostUsd: addSourceUsd(
      left.operatorTokenCostUsd,
      right.operatorTokenCostUsd,
    ),
    catalogTokenCostUsd: addSourceUsd(
      left.catalogTokenCostUsd,
      right.catalogTokenCostUsd,
    ),
    modelCalls: left.modelCalls + right.modelCalls,
    pricedCalls: left.pricedCalls + right.pricedCalls,
    subscriptionCalls: left.subscriptionCalls + right.subscriptionCalls,
    unknownPriceCalls: left.unknownPriceCalls + right.unknownPriceCalls,
    unknownUsageCalls: left.unknownUsageCalls + right.unknownUsageCalls,
    awaitingUsageCalls: left.awaitingUsageCalls + right.awaitingUsageCalls,
    webSearchRequests: left.webSearchRequests + right.webSearchRequests,
    webSearchCostUsd: addUsd(left.webSearchCostUsd, right.webSearchCostUsd),
  };
}

export function missingCallsOf(total: CostTotals): number {
  return (
    total.unknownPriceCalls + total.unknownUsageCalls + total.awaitingUsageCalls
  );
}

export function costDimension(
  group: CostGroup,
  breakdown: ModelBreakdown,
  applications: ReadonlyMap<string, string>,
): {
  id: string;
  label: string;
  secondary?: string | undefined;
  provider?: CostProvider | undefined;
  filterPatch?: Partial<CostReportQuery> | undefined;
  runsFilter?:
    | {
        applicationId?: CostGroup['applicationId'];
        model?: string;
      }
    | undefined;
} {
  const application =
    applications.get(group.applicationId) ?? group.applicationId;
  const provider = providerLabels[group.provider];
  switch (breakdown) {
    case 'application':
      return {
        id: group.applicationId,
        label: application,
        filterPatch: { applicationId: group.applicationId },
        runsFilter: { applicationId: group.applicationId },
      };
    case 'feature':
      return {
        id: group.feature ?? '__none__',
        label: group.feature ?? m.costs_feature_missing(),
        filterPatch:
          group.feature === null ? undefined : { feature: group.feature },
      };
    case 'tenant':
      return {
        id: JSON.stringify([group.applicationId, group.tenantId]),
        label: group.tenantId,
        secondary: application,
        filterPatch: {
          applicationId: group.applicationId,
          tenantId: group.tenantId,
        },
        runsFilter: { applicationId: group.applicationId },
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
        runsFilter: { model: group.model },
      };
    case 'credential':
      return {
        id: group.credentialId ?? group.credentialName ?? '__unknown__',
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

export interface BreakdownRow {
  key: string;
  id: string;
  label: string;
  secondary?: string | undefined;
  provider?: CostProvider | undefined;
  kinds: ReadonlySet<CostGroup['credentialKind']>;
  total: CostTotals;
  costValue: number;
  sharePercent: number;
  filterPatch?: Partial<CostReportQuery> | undefined;
  runsFilter?:
    | {
        applicationId?: CostGroup['applicationId'];
        model?: string;
      }
    | undefined;
}

export function aggregateBreakdown(
  groups: CostGroup[],
  breakdown: ModelBreakdown,
  applications: ReadonlyMap<string, string>,
): BreakdownRow[] {
  const byKey = new Map<
    string,
    {
      id: string;
      label: string;
      secondary?: string | undefined;
      provider?: CostProvider | undefined;
      kinds: Set<CostGroup['credentialKind']>;
      total: CostTotals;
      filterPatch?: Partial<CostReportQuery> | undefined;
      runsFilter?:
        | {
            applicationId?: CostGroup['applicationId'];
            model?: string;
          }
        | undefined;
    }
  >();

  let totalKnownUsd = 0;
  for (const group of groups) {
    const dim = costDimension(group, breakdown, applications);
    const existing = byKey.get(dim.id);
    totalKnownUsd += parseUsdNumber(group.totals.knownTokenCostUsd);
    if (existing === undefined) {
      byKey.set(dim.id, {
        id: dim.id,
        label: dim.label,
        secondary: dim.secondary,
        provider: dim.provider,
        kinds: new Set([group.credentialKind]),
        total: group.totals,
        filterPatch: dim.filterPatch,
        runsFilter: dim.runsFilter,
      });
    } else {
      existing.kinds.add(group.credentialKind);
      existing.total = addTotals(existing.total, group.totals);
    }
  }

  return Array.from(byKey.entries())
    .map(([key, entry]) => {
      const costValue = parseUsdNumber(entry.total.knownTokenCostUsd);
      return {
        key,
        ...entry,
        costValue,
        sharePercent: totalKnownUsd > 0 ? (costValue / totalKnownUsd) * 100 : 0,
      };
    })
    .toSorted((left, right) => {
      if (right.costValue !== left.costValue) {
        return right.costValue - left.costValue;
      }
      const rightMissing = missingCallsOf(right.total);
      const leftMissing = missingCallsOf(left.total);
      if (rightMissing !== leftMissing) return rightMissing - leftMissing;
      return right.total.modelCalls - left.total.modelCalls;
    });
}

export interface ReportedServiceRow {
  service: ReportedUsageGroup['service'];
  costUsd: string;
  costValue: number;
  sharePercent: number;
  applications: string[];
  features: string[];
  entries: number;
}

export function aggregateReportedServices(
  groups: ReportedUsageGroup[],
  applications: ReadonlyMap<string, string>,
): ReportedServiceRow[] {
  const map = new Map<
    ReportedUsageGroup['service'],
    {
      costUsd: string;
      applications: Set<string>;
      features: Set<string>;
      entries: number;
    }
  >();

  let totalUsd = 0;
  for (const group of groups) {
    totalUsd += parseUsdNumber(group.costUsd);
    const existing = map.get(group.service);
    const appName =
      applications.get(group.applicationId) ?? group.applicationId;
    if (existing === undefined) {
      map.set(group.service, {
        costUsd: group.costUsd,
        applications: new Set([appName]),
        features: group.feature === null ? new Set() : new Set([group.feature]),
        entries: 1,
      });
    } else {
      existing.costUsd = addUsd(existing.costUsd, group.costUsd);
      existing.applications.add(appName);
      if (group.feature !== null) existing.features.add(group.feature);
      existing.entries += 1;
    }
  }

  return Array.from(map.entries())
    .map(([service, entry]) => {
      const costValue = parseUsdNumber(entry.costUsd);
      return {
        service,
        costUsd: entry.costUsd,
        costValue,
        sharePercent: totalUsd > 0 ? (costValue / totalUsd) * 100 : 0,
        applications: Array.from(entry.applications).toSorted((a, b) =>
          compareLabels(a, b),
        ),
        features: Array.from(entry.features).toSorted(),
        entries: entry.entries,
      };
    })
    .toSorted((left, right) => right.costValue - left.costValue);
}

export type SpendDelta = {
  direction: 'up' | 'down' | 'flat';
  diffUsd: number;
  percent: number | null;
};

export function computeSpendDelta(
  currentUsd: string,
  previousUsd: string,
): SpendDelta {
  const current = parseUsdNumber(currentUsd);
  const previous = parseUsdNumber(previousUsd);
  const diffUsd = current - previous;
  if (Math.abs(diffUsd) < 0.000_000_5) {
    return { direction: 'flat', diffUsd: 0, percent: 0 };
  }
  const direction = diffUsd > 0 ? 'up' : 'down';
  const percent = previous > 0 ? (diffUsd / previous) * 100 : null;
  return { direction, diffUsd, percent };
}
