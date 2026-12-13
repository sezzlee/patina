import { createServerFn } from '@tanstack/react-start';
import { z } from 'zod';

export const listCredentialModels = createServerFn()
  .validator(
    z.strictObject({
      credentialRef: z.string().trim().min(1),
    }),
  )
  .handler(async ({ data }) => {
    const { readCredentialModels } = await import('../server/models.server');
    return readCredentialModels(data.credentialRef);
  });
