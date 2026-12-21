import {
  applicationIdSchema,
  zRollbackCatalogWorkflow,
} from '@sezzlee/patina-contracts/admin';
import { createServerFn } from '@tanstack/react-start';
import { z } from 'zod';

const app = z.strictObject({ applicationId: applicationIdSchema });
const entry = app.extend({ id: z.uuid() });
export const catalogEntries = createServerFn()
  .validator(app)
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin((admin) => admin.catalog(data.applicationId));
  });
export const catalogVersions = createServerFn()
  .validator(entry)
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin((admin) => admin.history(data.applicationId, data.id));
  });
export const validateDefinition = createServerFn({ method: 'POST' })
  .validator(app.extend({ json: z.string() }))
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin((admin) =>
      admin.validateCatalogDefinition(data.applicationId, data.json),
    );
  });
export const publishVersion = createServerFn({ method: 'POST' })
  .validator(
    app.extend({ id: z.uuid().nullable(), key: z.uuid(), json: z.string() }),
  )
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.publish(data.applicationId, data.id, data.key, data.json),
    );
  });
export const rollbackWorkflow = createServerFn({ method: 'POST' })
  .validator(entry.extend({ key: z.uuid(), body: zRollbackCatalogWorkflow }))
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.rollbackCatalogWorkflow(
        data.applicationId,
        data.id,
        data.key,
        data.body,
      ),
    );
  });
export const archiveEntry = createServerFn({ method: 'POST' })
  .validator(entry)
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) => admin.archive(data.applicationId, data.id));
  });
