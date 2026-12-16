import {
  profileIdSchema,
  zAdminProfile,
} from '@sezzlee/patina-contracts/admin';
import { publishProfileRevisionRequestSchema } from '@/lib/form-contracts';
import { createServerFn } from '@tanstack/react-start';
import { z } from 'zod';

const serializableProfile = zAdminProfile.safeExtend({
  settings: zAdminProfile.shape.settings.pipe(z.record(z.string(), z.json())),
});

export const listProfiles = createServerFn().handler(async () => {
  const { readAdmin } = await import('../server/admin.server');
  return readAdmin(async (admin) =>
    serializableProfile.array().parse(await admin.listProfiles()),
  );
});

export const listProfileRevisions = createServerFn()
  .validator(z.strictObject({ profileId: profileIdSchema }))
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin((admin) => admin.listProfileRevisions(data.profileId));
  });

export const publishProfileRevision = createServerFn({ method: 'POST' })
  .validator(
    z.strictObject({
      profileId: profileIdSchema,
      revision: publishProfileRevisionRequestSchema,
    }),
  )
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin(async (admin) =>
      serializableProfile.parse(
        await admin.publishProfileRevision(data.profileId, data.revision),
      ),
    );
  });
