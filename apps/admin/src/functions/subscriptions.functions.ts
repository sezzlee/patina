import {
  createSubscriptionAccountRequestSchema,
  subscriptionAccountNameSchema,
} from '@sezzlee/patina-contracts/admin';
import { createServerFn } from '@tanstack/react-start';
import { z } from 'zod';

const accountRef = z.strictObject({ name: subscriptionAccountNameSchema });

export const listSubscriptions = createServerFn().handler(async () => {
  const { readAdmin } = await import('../server/admin.server');
  return readAdmin((admin) => admin.listSubscriptions());
});

export const addSubscription = createServerFn({ method: 'POST' })
  .validator(createSubscriptionAccountRequestSchema)
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) => admin.addSubscription(data));
  });

export const loginSubscription = createServerFn({ method: 'POST' })
  .validator(accountRef)
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) => admin.loginSubscription(data.name));
  });

export const submitSubscriptionLoginCallback = createServerFn({
  method: 'POST',
})
  .validator(
    accountRef.extend({ callback: z.string().trim().min(1).max(4096) }),
  )
  .handler(async ({ data: { name, callback } }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.submitSubscriptionLoginCallback(name, { callback }),
    );
  });

export const refreshSubscription = createServerFn({ method: 'POST' })
  .validator(accountRef)
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) => admin.refreshSubscription(data.name));
  });

export const revokeSubscription = createServerFn({ method: 'POST' })
  .validator(accountRef)
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) => admin.revokeSubscription(data.name));
  });
