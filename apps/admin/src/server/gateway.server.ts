import '@tanstack/react-start/server-only';
import {
  PatinaApiError,
  PatinaProtocolError,
  type PatinaAdminClientOptions,
} from '@sezzlee/patina-client/admin';
import * as sdk from '@sezzlee/patina-client/admin/generated';
import {
  UnsafeJsonNumberError,
  zCeiling,
  zEffect,
  zErrorResponse,
  zExternalServer,
  zExternalServers,
  zServerPolicy,
  zToolPolicies,
  zToolPolicy,
  type ApplicationId,
  type NewExternalServer,
  type PatchExternalServer,
  type PatchServer,
  type PatchTool,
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
        const { tools } = await readResult(
          sdk.listApplicationGatewayTools(options(applicationId)),
          toolPolicies,
        );
        return { policy, tools };
      } catch (error) {
        if (error instanceof PatinaApiError && error.status === 404) {
          return null;
        }
        throw error;
      }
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
      await readResult(
        sdk.createApplicationMcpServer({ ...options(applicationId), body }),
        externalServer,
      );
    },
    async updateMcpServer(
      applicationId: ApplicationId,
      serverId: string,
      body: PatchExternalServer,
    ) {
      const request = options(applicationId);
      await readResult(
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
  };
}
