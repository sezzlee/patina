import type { CostReportQuery, RunId } from '@sezzlee/patina-contracts/admin';
import { queryOptions } from '@tanstack/react-query';
import {
  getCostReport,
  getRunCostReport,
  getTopCostRuns,
  listModelPriceRevisions,
  listSubscriptionFeeRevisions,
} from '@/functions/costs.functions';

export const costReportKey = ['cost-report'];

export function costReportQuery(filter: CostReportQuery) {
  return queryOptions({
    queryKey: [...costReportKey, filter],
    queryFn: () => getCostReport({ data: filter }),
  });
}

export function topCostRunsQuery(filter: CostReportQuery) {
  return queryOptions({
    queryKey: ['top-cost-runs', filter],
    queryFn: () => getTopCostRuns({ data: filter }),
    enabled: filter.service === undefined,
  });
}

export function runCostQuery(runId: RunId) {
  return queryOptions({
    queryKey: ['run-cost', runId],
    queryFn: () => getRunCostReport({ data: { runId } }),
  });
}

export const modelPricesQuery = queryOptions({
  queryKey: ['model-prices'],
  queryFn: () => listModelPriceRevisions(),
});

export const subscriptionFeesQuery = queryOptions({
  queryKey: ['subscription-fees'],
  queryFn: () => listSubscriptionFeeRevisions(),
});
