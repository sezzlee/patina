import {
  zConfigureServerOAuth,
  zCostReportQuery,
  zCreateApiKeyRequest,
  zCreateModelPriceRevision,
  zCreateProviderKeyRequestWritable,
  zCreateSubscriptionFeeRevision,
  zListAdminRunsQuery,
  zNewExternalServer,
  zNewReturnUri,
  zPatchExternalServer,
  zProbeMcpServerRequestWritable,
  zProviderKeySecret,
  zPublishProfileRevisionRequest,
  zPublishSettings,
  zPutSecretHeadersRequestWritable,
  zReplaceProviderKeySecretRequestWritable,
  zToolGateway,
  zUpdateApplicationRequest,
} from '@sezzlee/patina-contracts/admin';
import { zAgentDefinition } from '@sezzlee/patina-contracts/v1';
import { z } from 'zod';
import { m } from '@/paraglide/messages';
import { credentialKindOf, RUST_ADAPTER } from './adapters';

const providerKeySecret = zProviderKeySecret
  .trim()
  .min(20)
  .max(512)
  .regex(/^[!-~]+$/);
const feeDate = zCreateSubscriptionFeeRevision.shape.effectiveMonth
  .refine((date) => !date.startsWith('0000'))
  .refine((date) => date.endsWith('-01'));
const costDate = zCostReportQuery.shape.from.refine(
  (date) => !date.startsWith('0000'),
);

export const createApiKeyRequestSchema = zCreateApiKeyRequest.safeExtend({
  label: zCreateApiKeyRequest.shape.label.trim().min(1).max(80),
});
export const createProviderKeyRequestSchema =
  zCreateProviderKeyRequestWritable.safeExtend({
    secret: providerKeySecret,
  });
export const replaceProviderKeySecretRequestSchema =
  zReplaceProviderKeySecretRequestWritable.safeExtend({
    secret: providerKeySecret,
  });
export const createModelPriceRevisionRequestSchema =
  zCreateModelPriceRevision.safeExtend({
    effectiveFrom: zCreateModelPriceRevision.shape.effectiveFrom.refine(
      (time) => {
        const year = new Date(time).getUTCFullYear();
        return year >= 1 && year <= 9999;
      },
    ),
  });
export const createSubscriptionFeeRevisionRequestSchema =
  zCreateSubscriptionFeeRevision.safeExtend({
    effectiveMonth: feeDate,
  });
export const costReportQuerySchema = zCostReportQuery
  .safeExtend({ from: costDate, to: costDate })
  .refine(({ from, to }) => from < to, {
    path: ['to'],
    error: () => m.costs_invalid_dates(),
  });
export const listAdminRunsQuerySchema = zListAdminRunsQuery;
export const toolGatewayRegistrationSchema = zToolGateway.safeExtend({
  url: zToolGateway.shape.url
    .pipe(z.url({ protocol: /^https?$/ }).max(2048))
    .pipe(
      z.string().refine((value) => {
        const { username, password } = new URL(value);
        return username === '' && password === '';
      }),
    ),
});
export const updateApplicationRequestSchema = zUpdateApplicationRequest
  .safeExtend({
    toolGateway: toolGatewayRegistrationSchema.nullish(),
  })
  .refine((patch) => Object.keys(patch).length > 0);

export const profileModelNameSchema = zAgentDefinition.shape.model.unwrap();
export const profileSettingsSchema = zPublishSettings.catchall(z.json());

export const publishProfileRevisionRequestSchema =
  zPublishProfileRevisionRequest.safeExtend({
    adapter: z.literal(RUST_ADAPTER),
    adapterKind: z.literal('agent'),
    displayName: zPublishProfileRevisionRequest.shape.displayName
      .trim()
      .min(1)
      .max(120),
    credentialRef: z
      .string()
      .refine((ref) => credentialKindOf(ref) !== undefined),
    allowedModels: zPublishProfileRevisionRequest.shape.allowedModels
      .unwrap()
      .refine((models) =>
        models.every(
          (model) => profileModelNameSchema.safeParse(model).success,
        ),
      )
      .refine((models) => new Set(models).size === models.length)
      .optional(),
    settings: profileSettingsSchema.safeExtend({
      model: profileModelNameSchema,
    }),
  });

const mcpServerUrl = z
  .string()
  .trim()
  .max(2048)
  .regex(/^https:\/\/[^\s@#]+$/, { error: () => m.validation_https() });
export const newMcpServerSchema = zNewExternalServer.safeExtend({
  url: mcpServerUrl,
});
export const patchMcpServerSchema = zPatchExternalServer.safeExtend({
  url: mcpServerUrl.nullish(),
});
export const probeMcpServerSchema = zProbeMcpServerRequestWritable.safeExtend({
  url: mcpServerUrl,
});
export const putMcpSecretHeadersSchema = zPutSecretHeadersRequestWritable;
export const configureMcpOAuthSchema = zConfigureServerOAuth;
export const newMcpReturnUriSchema = zNewReturnUri.safeExtend({
  uri: mcpServerUrl,
});
