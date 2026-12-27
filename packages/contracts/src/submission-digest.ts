import type { z } from 'zod';
import type { ProfileId } from './generated/v1/types.gen.js';
import type { zSubmitRunRequest } from './generated/v1/zod.gen.js';

export function canonicalizeSubmissionDigest(
  _key: string,
  value: unknown,
): unknown {
  if (typeof value !== 'object' || value === null || Array.isArray(value))
    return value;
  return Object.fromEntries(
    Object.entries(value).sort(([left], [right]) =>
      left < right ? -1 : left > right ? 1 : 0,
    ),
  );
}

export function serializeSubmissionDigest(
  request: z.output<typeof zSubmitRunRequest>,
  profile: { profileId: ProfileId; profileRevision: number },
): string {
  return JSON.stringify(
    {
      input: request.input,
      context: request.context,
      instructions: null,
      outputSchema: request.outputSchema,
      toolGateway: request.toolGateway?.mode ?? false,
      catalogDigest: request.toolGateway?.catalogDigest,
      requireGatewayTools: request.requireGatewayTools,
      experimentVariantId: request.experimentVariantId,
      feature: request.feature,
      tags: request.tags,
      tools: request.tools,
      skills: request.skills?.slice().sort(),
      profileId: profile.profileId,
      profileRevision: profile.profileRevision,
      limits: request.limits,
      resourceLimits: request.resourceLimits,
      ...(request.weight === undefined ? {} : { weight: request.weight }),
      ...(request.mcpServers === undefined
        ? {}
        : {
            mcpServers: request.mcpServers.map(
              ({
                serverId,
                authMode,
                connectionId,
                tools,
                resources,
                prompt,
              }) => ({
                serverId: serverId.toLowerCase(),
                authMode,
                tools,
                connectionId: connectionId?.toLowerCase(),
                resources: resources?.length ? resources : undefined,
                prompt:
                  prompt?.arguments && !Object.keys(prompt.arguments).length
                    ? { name: prompt.name }
                    : prompt,
              }),
            ),
          }),
    },
    canonicalizeSubmissionDigest,
  );
}
