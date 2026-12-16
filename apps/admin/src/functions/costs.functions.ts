import { runIdSchema } from '@sezzlee/patina-contracts/admin';
import {
  costReportQuerySchema,
  createModelPriceRevisionRequestSchema,
  createSubscriptionFeeRevisionRequestSchema,
} from '@/lib/form-contracts';
import { createServerFn } from '@tanstack/react-start';
import { z } from 'zod';

export const getCostBudgets = createServerFn().handler(async () => {
  const { readAdmin } = await import('../server/admin.server');
  return readAdmin((admin) => admin.getCostBudgets());
});

export const getCostReport = createServerFn()
  .validator(costReportQuerySchema)
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin((admin) => admin.getCostReport(data));
  });

export const getTopCostRuns = createServerFn()
  .validator(costReportQuerySchema)
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin((admin) => admin.getTopCostRuns(data));
  });

export const getRunCostReport = createServerFn()
  .validator(z.strictObject({ runId: runIdSchema }))
  .handler(async ({ data }) => {
    const { readRunCostReport } = await import('../server/admin.server');
    return readRunCostReport(data.runId);
  });

export const listModelPriceRevisions = createServerFn().handler(async () => {
  const { readAdmin } = await import('../server/admin.server');
  return readAdmin((admin) => admin.listModelPriceRevisions());
});

export const addModelPriceRevision = createServerFn({ method: 'POST' })
  .validator(createModelPriceRevisionRequestSchema)
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) => admin.createModelPriceRevision(data));
  });

export const listSubscriptionFeeRevisions = createServerFn().handler(
  async () => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin((admin) => admin.listSubscriptionFeeRevisions());
  },
);

export const addSubscriptionFeeRevision = createServerFn({ method: 'POST' })
  .validator(createSubscriptionFeeRevisionRequestSchema)
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) => admin.createSubscriptionFeeRevision(data));
  });
