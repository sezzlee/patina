import {
  applicationIdSchema,
  zPreviewPluginRequest,
  zInstallPluginRequest,
  zUpdatePluginRequest,
} from '@sezzlee/patina-contracts/admin';
import { createServerFn } from '@tanstack/react-start';
import { z } from 'zod';

const app = z.strictObject({ applicationId: applicationIdSchema });
const plugin = app.extend({ pluginId: z.uuid() });

export const listPlugins = createServerFn()
  .validator(app)
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin((admin) => admin.listPlugins(data.applicationId));
  });

export const getPluginCatalog = createServerFn({ method: 'POST' })
  .validator(z.strictObject({ refresh: z.boolean() }))
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) => admin.getPluginCatalog(data.refresh));
  });

export const previewPlugin = createServerFn({ method: 'POST' })
  .validator(app.extend({ body: zPreviewPluginRequest }))
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.previewPlugin(data.applicationId, data.body),
    );
  });

export const installPlugin = createServerFn({ method: 'POST' })
  .validator(app.extend({ body: zInstallPluginRequest }))
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.installPlugin(data.applicationId, data.body),
    );
  });

export const checkPluginUpdate = createServerFn({ method: 'POST' })
  .validator(plugin)
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.checkPluginUpdate(data.applicationId, data.pluginId),
    );
  });

export const updatePlugin = createServerFn({ method: 'POST' })
  .validator(plugin.extend({ body: zUpdatePluginRequest }))
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.updatePlugin(data.applicationId, data.pluginId, data.body),
    );
  });

export const uninstallPlugin = createServerFn({ method: 'POST' })
  .validator(plugin)
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.uninstallPlugin(data.applicationId, data.pluginId),
    );
  });
