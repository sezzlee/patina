import {
  apiKeyIdSchema,
  applicationIdSchema,
  createApplicationRequestSchema,
  profileIdSchema,
  zDeleteApplicationMcpOAuthReturnUriPath,
  zUpdateCatalogPolicy,
  zPatchServer,
  zPatchTool,
  zUpdateApplicationGatewayToolPath,
  zUpdateApplicationMcpServerPath,
} from '@sezzlee/patina-contracts/admin';
import {
  configureMcpOAuthSchema,
  createApiKeyRequestSchema,
  newMcpReturnUriSchema,
  newMcpServerSchema,
  patchMcpServerSchema,
  probeMcpServerSchema,
  putMcpSecretHeadersSchema,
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

export const updateGatewayCatalog = createServerFn({ method: 'POST' })
  .validator(applicationRef.extend({ update: zUpdateCatalogPolicy }))
  .handler(async ({ data: { applicationId, update } }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.updateGatewayCatalog(applicationId, update),
    );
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

export const probeApplicationMcpServer = createServerFn({ method: 'POST' })
  .validator(applicationRef.extend({ probe: probeMcpServerSchema }))
  .handler(async ({ data: { applicationId, probe } }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin(
      (admin) => admin.probeMcpServer(applicationId, probe),
      'unavailable',
    );
  });

export const getApplicationMcpServerOAuth = createServerFn()
  .validator(mcpServerRef)
  .handler(async ({ data: { applicationId, serverId } }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin((admin) =>
      admin.getMcpServerOAuth(applicationId, serverId),
    );
  });

export const configureApplicationMcpServerOAuth = createServerFn({
  method: 'POST',
})
  .validator(mcpServerRef.extend({ config: configureMcpOAuthSchema }))
  .handler(async ({ data: { applicationId, serverId, config } }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin(
      (admin) => admin.configureMcpServerOAuth(applicationId, serverId, config),
      'unavailable',
    );
  });

export const removeApplicationMcpServerOAuth = createServerFn({
  method: 'POST',
})
  .validator(mcpServerRef)
  .handler(async ({ data: { applicationId, serverId } }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.removeMcpServerOAuth(applicationId, serverId),
    );
  });

export const putApplicationMcpServerSecretHeaders = createServerFn({
  method: 'POST',
})
  .validator(mcpServerRef.extend({ body: putMcpSecretHeadersSchema }))
  .handler(async ({ data: { applicationId, serverId, body } }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin(
      (admin) => admin.putMcpServerSecretHeaders(applicationId, serverId, body),
      'unavailable',
    );
  });

export const deleteApplicationMcpServerSecretHeaders = createServerFn({
  method: 'POST',
})
  .validator(mcpServerRef)
  .handler(async ({ data: { applicationId, serverId } }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.deleteMcpServerSecretHeaders(applicationId, serverId),
    );
  });

export const listApplicationMcpOAuthReturnUris = createServerFn()
  .validator(applicationRef)
  .handler(async ({ data: { applicationId } }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin((admin) => admin.listMcpOAuthReturnUris(applicationId));
  });

export const addApplicationMcpOAuthReturnUri = createServerFn({
  method: 'POST',
})
  .validator(applicationRef.extend({ body: newMcpReturnUriSchema }))
  .handler(async ({ data: { applicationId, body } }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.addMcpOAuthReturnUri(applicationId, body),
    );
  });

export const deleteApplicationMcpOAuthReturnUri = createServerFn({
  method: 'POST',
})
  .validator(
    applicationRef.extend({
      returnUriId: zDeleteApplicationMcpOAuthReturnUriPath.shape.return_uri_id,
    }),
  )
  .handler(async ({ data: { applicationId, returnUriId } }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.deleteMcpOAuthReturnUri(applicationId, returnUriId),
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
