export { safeJsonNumber, UnsafeJsonNumberError } from './safe-json.js';
export * from './generated/admin/types.gen.js';
export * from './generated/admin/zod.gen.js';
export * from './credential-references.js';
export { isTerminalRunStatus } from './terminal.js';

export type {
  CreateModelPriceRevision as CreateModelPriceRevisionRequest,
  CreateProviderKeyRequestWritable as CreateProviderKeyRequest,
  CreateSubscriptionFeeRevision as CreateSubscriptionFeeRevisionRequest,
  ErrorCode as ApiErrorCode,
  SubscriptionModel as ProviderModel,
} from './generated/admin/types.gen.js';

export {
  zApplication as applicationSchema,
  zApplicationEnvelope as applicationEnvelopeSchema,
  zApplicationId as applicationIdSchema,
  zApplicationRetention as applicationRetentionSchema,
  zCostPeriod as costPeriodSchema,
  zCostProvider as costProviderSchema,
  zCreateApplicationRequest as createApplicationRequestSchema,
  zCreateSubscriptionAccountRequest as createSubscriptionAccountRequestSchema,
  zModelPriceRevision as modelPriceRevisionSchema,
  zProfileId as profileIdSchema,
  zProviderKeyProvider as providerSchema,
  zRunId as runIdSchema,
  zRunStatus as runStatusSchema,
  zSubscriptionFeeRevision as subscriptionFeeRevisionSchema,
  zSubscriptionProvider as subscriptionProviderSchema,
  zUpdateApplicationLimits as applicationLimitsSchema,
} from './generated/admin/zod.gen.js';

import type {
  ListAdminProblemsData,
  ListAdminRunsData,
} from './generated/admin/types.gen.js';

export type ListAdminProblemsQuery = NonNullable<
  ListAdminProblemsData['query']
>;
export type ListAdminRunsQuery = NonNullable<ListAdminRunsData['query']>;
