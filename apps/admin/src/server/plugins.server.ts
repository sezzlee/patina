import '@tanstack/react-start/server-only';
import type { PatinaAdminClientOptions } from '@sezzlee/patina-client/admin';
import * as sdk from '@sezzlee/patina-client/admin/generated';
import {
  type ApplicationId,
  type InstallPluginRequest,
  type PreviewPluginRequest,
  type UpdatePluginRequest,
  zPluginCatalog,
  zPluginList,
  zPluginPreview,
  zInstalledPlugin,
  zPluginUpdate,
} from '@sezzlee/patina-contracts/admin';
import { z } from 'zod';
import { readResult } from './gateway.server';

export function createPluginsAdminClient({
  baseUrl,
  adminKey,
  fetch: fetchImpl = fetch,
}: PatinaAdminClientOptions) {
  const base = { baseUrl, auth: adminKey, fetch: fetchImpl };
  const application = (application_id: ApplicationId) => ({ application_id });
  const plugin = (application_id: ApplicationId, plugin_id: string) => ({
    application_id,
    plugin_id,
  });
  return {
    getPluginCatalog(refresh: boolean) {
      return readResult(
        sdk.getPluginCatalog({ ...base, query: { refresh } }),
        zPluginCatalog,
      );
    },
    async listPlugins(id: ApplicationId) {
      return (
        await readResult(
          sdk.listApplicationPlugins({ ...base, path: application(id) }),
          zPluginList,
        )
      ).plugins;
    },
    previewPlugin(id: ApplicationId, body: PreviewPluginRequest) {
      return readResult(
        sdk.previewApplicationPlugin({ ...base, path: application(id), body }),
        zPluginPreview,
      );
    },
    installPlugin(id: ApplicationId, body: InstallPluginRequest) {
      return readResult(
        sdk.installApplicationPlugin({ ...base, path: application(id), body }),
        zInstalledPlugin,
      );
    },
    checkPluginUpdate(id: ApplicationId, pluginId: string) {
      return readResult(
        sdk.checkApplicationPluginUpdate({
          ...base,
          path: plugin(id, pluginId),
        }),
        zPluginUpdate,
      );
    },
    updatePlugin(
      id: ApplicationId,
      pluginId: string,
      body: UpdatePluginRequest,
    ) {
      return readResult(
        sdk.updateApplicationPlugin({
          ...base,
          path: plugin(id, pluginId),
          body,
        }),
        zInstalledPlugin,
      );
    },
    async uninstallPlugin(id: ApplicationId, pluginId: string) {
      await readResult(
        sdk.uninstallApplicationPlugin({ ...base, path: plugin(id, pluginId) }),
        z.unknown(),
      );
    },
  };
}
