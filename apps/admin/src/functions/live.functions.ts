import { zGetAdminLiveQuery } from '@sezzlee/patina-contracts/admin';
import { createServerFn } from '@tanstack/react-start';

export const getAdminLive = createServerFn()
  .validator(zGetAdminLiveQuery)
  .handler(async ({ data }) => {
    const { readAdminLive } = await import('../server/live.server');
    return readAdminLive(data);
  });
