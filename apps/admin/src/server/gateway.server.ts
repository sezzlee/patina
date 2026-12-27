import '@tanstack/react-start/server-only';
import {
  PatinaApiError,
  PatinaProtocolError,
  type PatinaAdminClientOptions,
} from '@sezzlee/patina-client/admin';
import * as sdk from '@sezzlee/patina-client/admin/generated';
import {
  UnsafeJsonNumberError,
  zGatewayCatalogSettings,
  type UpdateCatalogPolicy,
  zCeiling,
  zEffect,
  zErrorResponse,
  zExternalServer,
  zExternalServers,
  zProbeMcpServerResponse,
  zReturnUri,
  zReturnUris,
  zSecretHeadersStatus,
  zServerOAuth,
  zServerPolicy,
  zToolPolicies,
  zToolPolicy,
  type ApplicationId,
  type ConfigureServerOAuth,
  type NewExternalServer,
  type NewReturnUri,
  type PatchExternalServer,
  type PatchServer,
  type PatchTool,
  type ProbeMcpServerRequestWritable,
  type PutSecretHeadersRequestWritable,
} from '@sezzlee/patina-contracts/admin';
import { z } from 'zod';

const serverPolicy = zServerPolicy.extend({ toolCeiling: zCeiling });
const externalServer = zExternalServer.extend({ toolCeiling: zCeiling });
const externalServers = zExternalServers.extend({
  servers: z.array(externalServer),
});
const toolPolicy = zToolPolicy.extend({
  definition: z.object({
    description: z.string().nullish(),
    inputSchema: z.json(),
    readOnly: z.boolean(),
  }),
  effectOverride: zEffect.nullish(),
});
const toolPolicies = zToolPolicies.extend({ tools: z.array(toolPolicy) });

export async function readResult<T>(
  pending: Promise<{ response?: Response; data?: unknown; error?: unknown }>,
  schema: z.ZodType<T>,
): Promise<T> {
  const { response, data, error } = await pending;
  if (response?.ok && error instanceof UnsafeJsonNumberError) throw error;
  if (response === undefined || !response.ok) {
    const parsed = zErrorResponse.safeParse(error);
    if (response !== undefined && parsed.success) {
      throw new PatinaApiError(response.status, parsed.data);
    }
    throw new PatinaProtocolError(
      response?.status ?? 0,
      'The admin API did not return a valid response.',
    );
  }
  const parsed = schema.safeParse(data);
  if (!parsed.success) {
    throw new PatinaProtocolError(
      response.status,
      'The admin API response does not match the protocol.',
    );
  }
  return parsed.data;
}

export function createGatewayAdminClient({
  baseUrl,
  adminKey,
  fetch: fetchImpl = fetch,
}: PatinaAdminClientOptions) {
  const options = (applicationId: ApplicationId) => ({
    baseUrl,
    auth: adminKey,
    fetch: fetchImpl,
    path: { application_id: applicationId },
  });

  return {
    async getGateway(applicationId: ApplicationId) {
      try {
        const policy = await readResult(
          sdk.getApplicationGateway(options(applicationId)),
          serverPolicy,
        );
        const catalog = await readResult(
          sdk.getGatewayCatalogSettings(options(applicationId)),
          zGatewayCatalogSettings,
        );
        if (catalog.policy.mode === 'perUser')
          return { policy, catalog, tools: [] };
        const { tools } = await readResult(
          sdk.listApplicationGatewayTools(options(applicationId)),
          toolPolicies,
        );
        return { policy, catalog, tools };
      } catch (error) {
        if (error instanceof PatinaApiError && error.status === 404) {
          return null;
        }
        throw error;
      }
    },
    async updateGatewayCatalog(
      applicationId: ApplicationId,
      body: UpdateCatalogPolicy,
    ) {
      await readResult(
        sdk.updateGatewayCatalogSettings({ ...options(applicationId), body }),
        zGatewayCatalogSettings,
      );
    },
    async updateGateway(applicationId: ApplicationId, body: PatchServer) {
      await readResult(
        sdk.updateApplicationGateway({ ...options(applicationId), body }),
        serverPolicy,
      );
    },
    async rediscoverGateway(applicationId: ApplicationId) {
      await readResult(
        sdk.discoverApplicationGateway(options(applicationId)),
        serverPolicy,
      );
    },
    async updateGatewayTool(
      applicationId: ApplicationId,
      toolId: string,
      body: PatchTool,
    ) {
      const request = options(applicationId);
      await readResult(
        sdk.updateApplicationGatewayTool({
          ...request,
          path: { ...request.path, tool_id: toolId },
          body,
        }),
        toolPolicy,
      );
    },
    async listMcpServers(applicationId: ApplicationId) {
      const { servers } = await readResult(
        sdk.listApplicationMcpServers(options(applicationId)),
        externalServers,
      );
      return servers;
    },
    async createMcpServer(
      applicationId: ApplicationId,
      body: NewExternalServer,
    ) {
      return readResult(
        sdk.createApplicationMcpServer({ ...options(applicationId), body }),
        externalServer,
      );
    },
    async probeMcpServer(
      applicationId: ApplicationId,
      body: ProbeMcpServerRequestWritable,
    ) {
      return readResult(
        sdk.probeApplicationMcpServer({ ...options(applicationId), body }),
        zProbeMcpServerResponse,
      );
    },
    async updateMcpServer(
      applicationId: ApplicationId,
      serverId: string,
      body: PatchExternalServer,
    ) {
      const request = options(applicationId);
      return readResult(
        sdk.updateApplicationMcpServer({
          ...request,
          path: { ...request.path, server_id: serverId },
          body,
        }),
        externalServer,
      );
    },
    async deleteMcpServer(applicationId: ApplicationId, serverId: string) {
      const request = options(applicationId);
      await readResult(
        sdk.deleteApplicationMcpServer({
          ...request,
          path: { ...request.path, server_id: serverId },
        }),
        z.unknown(),
      );
    },
    async getMcpServerOAuth(applicationId: ApplicationId, serverId: string) {
      const request = options(applicationId);
      try {
        return await readResult(
          sdk.getApplicationMcpServerOAuth({
            ...request,
            path: { ...request.path, server_id: serverId },
          }),
          zServerOAuth,
        );
      } catch (error) {
        if (error instanceof PatinaApiError && error.status === 404) {
          return null;
        }
        throw error;
      }
    },
    async configureMcpServerOAuth(
      applicationId: ApplicationId,
      serverId: string,
      body: ConfigureServerOAuth,
    ) {
      const request = options(applicationId);
      return readResult(
        sdk.configureApplicationMcpServerOAuth({
          ...request,
          path: { ...request.path, server_id: serverId },
          body,
        }),
        zServerOAuth,
      );
    },
    async removeMcpServerOAuth(applicationId: ApplicationId, serverId: string) {
      const request = options(applicationId);
      await readResult(
        sdk.removeApplicationMcpServerOAuth({
          ...request,
          path: { ...request.path, server_id: serverId },
        }),
        z.unknown(),
      );
    },
    async putMcpServerSecretHeaders(
      applicationId: ApplicationId,
      serverId: string,
      body: PutSecretHeadersRequestWritable,
    ) {
      const request = options(applicationId);
      return readResult(
        sdk.putApplicationMcpServerSecretHeaders({
          ...request,
          path: { ...request.path, server_id: serverId },
          body,
        }),
        zSecretHeadersStatus,
      );
    },
    async deleteMcpServerSecretHeaders(
      applicationId: ApplicationId,
      serverId: string,
    ) {
      const request = options(applicationId);
      await readResult(
        sdk.deleteApplicationMcpServerSecretHeaders({
          ...request,
          path: { ...request.path, server_id: serverId },
        }),
        z.unknown(),
      );
    },
    async listMcpOAuthReturnUris(applicationId: ApplicationId) {
      const { returnUris } = await readResult(
        sdk.listApplicationMcpOAuthReturnUris(options(applicationId)),
        zReturnUris,
      );
      return returnUris;
    },
    async addMcpOAuthReturnUri(
      applicationId: ApplicationId,
      body: NewReturnUri,
    ) {
      return readResult(
        sdk.addApplicationMcpOAuthReturnUri({
          ...options(applicationId),
          body,
        }),
        zReturnUri,
      );
    },
    async deleteMcpOAuthReturnUri(
      applicationId: ApplicationId,
      returnUriId: string,
    ) {
      const request = options(applicationId);
      await readResult(
        sdk.deleteApplicationMcpOAuthReturnUri({
          ...request,
          path: { ...request.path, return_uri_id: returnUriId },
        }),
        z.unknown(),
      );
    },
  };
}
