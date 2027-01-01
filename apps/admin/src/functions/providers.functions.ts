import {
  providerKeyNameSchema,
  zCapacityCredentialRef,
  zSetCredentialCapacityRequest,
} from '@sezzlee/patina-contracts/admin';
import {
  createProviderKeyRequestSchema,
  replaceProviderKeySecretRequestSchema,
  setProviderKeyContextWindowsRequestSchema,
} from '@/lib/form-contracts';
import { createServerFn } from '@tanstack/react-start';
import { z } from 'zod';

const keyRef = z.strictObject({ name: providerKeyNameSchema });

export const listProviderKeys = createServerFn().handler(async () => {
  const { readProviderKeys } = await import('../server/admin.server');
  return readProviderKeys();
});

export const listProviderCapacity = createServerFn().handler(async () => {
  const { readProviderCapacity } = await import('../server/capacity.server');
  return readProviderCapacity();
});

export const clearProviderCreditBlock = createServerFn({ method: 'POST' })
  .validator(
    z.strictObject({
      credential: zCapacityCredentialRef,
      settings: zSetCredentialCapacityRequest.omit({
        clearCreditExhaustion: true,
      }),
    }),
  )
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.setProviderCredentialCapacity(data.credential, {
        ...data.settings,
        clearCreditExhaustion: true,
      }),
    );
  });

export const addProviderKey = createServerFn({ method: 'POST' })
  .validator(createProviderKeyRequestSchema)
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) => admin.addProviderKey(data), 'unavailable');
  });

export const replaceProviderKeySecret = createServerFn({ method: 'POST' })
  .validator(replaceProviderKeySecretRequestSchema.extend(keyRef.shape))
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin(
      (admin) => admin.replaceProviderKeySecret(data.name, data.secret),
      'unavailable',
    );
  });

export const setProviderKeyContextWindows = createServerFn({ method: 'POST' })
  .validator(setProviderKeyContextWindowsRequestSchema.extend(keyRef.shape))
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.setProviderKeyContextWindows(data.name, data.contextWindows),
    );
  });

export const checkProviderKey = createServerFn({ method: 'POST' })
  .validator(keyRef)
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) => admin.checkProviderKey(data.name));
  });

export const revokeProviderKey = createServerFn({ method: 'POST' })
  .validator(keyRef)
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) => admin.revokeProviderKey(data.name));
  });
