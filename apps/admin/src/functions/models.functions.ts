import { createServerFn } from '@tanstack/react-start';
import { z } from 'zod';

export const listCredentialModels = createServerFn()
  .validator(
    z.strictObject({
      credentialRef: z.string().trim().min(1),
      modelId: z.string().trim().min(1).max(200).optional(),
    }),
  )
  .handler(async ({ data }) => {
    const { readCredentialModels } = await import('../server/models.server');
    return readCredentialModels(data.credentialRef, data.modelId);
  });
