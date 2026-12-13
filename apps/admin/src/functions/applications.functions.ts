import {
  apiKeyIdSchema,
  applicationIdSchema,
  createApplicationRequestSchema,
  profileIdSchema,
  zPatchServer,
  zPatchTool,
  zUpdateApplicationGatewayToolPath,
  zUpdateApplicationMcpServerPath,
} from '@sezzlee/patina-contracts/admin';
import {
  createApiKeyRequestSchema,
  newMcpServerSchema,
  patchMcpServerSchema,
  updateApplicationRequestSchema,
} from '@/lib/form-contracts';
import { createServerFn } from '@tanstack/react-start';
import { z } from 'zod';

const applicationRef = z.strictObject({ applicationId: applicationIdSchema });

export const listApplications = createServerFn().handler(async () => {
  const { readAdmin } = await import('../server/admin.server');
  return readAdmin((admin) => admin.listApplications());
});

export const getApplication = createServerFn()
  .validator(applicationRef)
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin(async (admin) => {
      const { toolGateway, ...application } = await admin.getApplication(
        data.applicationId,
      );
      return {
        ...application,
        toolGateway: toolGateway && { name: toolGateway.name },
      };
    });
  });

export const getApplicationGateway = createServerFn()
  .validator(applicationRef)
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin((admin) => admin.getGateway(data.applicationId));
  });

export const updateApplicationGateway = createServerFn({ method: 'POST' })
  .validator(applicationRef.extend({ update: zPatchServer }))
  .handler(async ({ data: { applicationId, update } }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) => admin.updateGateway(applicationId, update));
  });

export const rediscoverApplicationGateway = createServerFn({ method: 'POST' })
  .validator(applicationRef)
  .handler(async ({ data: { applicationId } }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) => admin.rediscoverGateway(applicationId));
  });

export const updateApplicationGatewayTool = createServerFn({ method: 'POST' })
  .validator(
    applicationRef.extend({
      toolId: zUpdateApplicationGatewayToolPath.shape.tool_id,
      update: zPatchTool,
    }),
  )
  .handler(async ({ data: { applicationId, toolId, update } }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.updateGatewayTool(applicationId, toolId, update),
    );
  });

const mcpServerRef = applicationRef.extend({
  serverId: zUpdateApplicationMcpServerPath.shape.server_id,
});

export const listApplicationMcpServers = createServerFn()
  .validator(applicationRef)
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin((admin) => admin.listMcpServers(data.applicationId));
  });

export const createApplicationMcpServer = createServerFn({ method: 'POST' })
  .validator(applicationRef.extend({ server: newMcpServerSchema }))
  .handler(async ({ data: { applicationId, server } }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) => admin.createMcpServer(applicationId, server));
  });

export const updateApplicationMcpServer = createServerFn({ method: 'POST' })
  .validator(mcpServerRef.extend({ update: patchMcpServerSchema }))
  .handler(async ({ data: { applicationId, serverId, update } }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.updateMcpServer(applicationId, serverId, update),
    );
  });

export const deleteApplicationMcpServer = createServerFn({ method: 'POST' })
  .validator(mcpServerRef)
  .handler(async ({ data: { applicationId, serverId } }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.deleteMcpServer(applicationId, serverId),
    );
  });

export const createApplication = createServerFn({ method: 'POST' })
  .validator(createApplicationRequestSchema)
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) => admin.createApplication(data));
  });

export const updateApplication = createServerFn({ method: 'POST' })
  .validator(applicationRef.extend({ update: updateApplicationRequestSchema }))
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin(async (admin) => {
      await admin.updateApplication(data.applicationId, data.update);
    });
  });

export const issueApiKey = createServerFn({ method: 'POST' })
  .validator(applicationRef.extend(createApiKeyRequestSchema.shape))
  .handler(async ({ data: { applicationId, label } }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) => admin.issueApiKey(applicationId, { label }));
  });

export const revokeApiKey = createServerFn({ method: 'POST' })
  .validator(applicationRef.extend({ apiKeyId: apiKeyIdSchema }))
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.revokeApiKey(data.applicationId, data.apiKeyId),
    );
  });

export const setProfileAccess = createServerFn({ method: 'POST' })
  .validator(
    applicationRef.extend({ profileId: profileIdSchema, allowed: z.boolean() }),
  )
  .handler(async ({ data: { applicationId, profileId, allowed } }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      allowed
        ? admin.allowProfile(applicationId, profileId)
        : admin.disallowProfile(applicationId, profileId),
    );
  });
