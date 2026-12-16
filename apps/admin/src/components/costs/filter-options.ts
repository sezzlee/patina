import type {
  CostCredentialKind,
  CostGroup,
  CostReport,
  CostReportQuery,
  ModelPriceRevision,
  ReportedUsageGroup,
  SubscriptionFeeRevision,
} from '@sezzlee/patina-contracts/admin';
import { useMemo, useState } from 'react';
import { compareLabels, shortId } from '@/lib/format';
export type CredentialOption = {
  id: string;
  label: string;
  kind?: CostCredentialKind;
};

export function useFilterOptions(
  report: CostReport,
  filter: CostReportQuery,
  prices: ModelPriceRevision[],
  fees: SubscriptionFeeRevision[],
) {
  const [rememberedModels, setRememberedModels] = useState<string[]>([]);
  const [rememberedCredentials, setRememberedCredentials] = useState<
    CredentialOption[]
  >([]);
  const [rememberedTenants, setRememberedTenants] = useState<string[]>([]);
  const [rememberedFeatures, setRememberedFeatures] = useState<string[]>([]);
  const [rememberedServices, setRememberedServices] = useState<string[]>([]);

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

  return {
    models: modelOptions,
    credentials: credentialOptions,
    tenants: tenantOptions,
    features: featureOptions,
    services: serviceOptions,
    rememberOptions,
  };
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
