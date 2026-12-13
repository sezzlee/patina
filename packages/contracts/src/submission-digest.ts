import type { z } from 'zod';
import type { ProfileId } from './generated/v1/types.gen.js';
import type { zRunLimits, zSubmitRunRequest } from './generated/v1/zod.gen.js';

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
  limits: z.output<typeof zRunLimits> | undefined = request.limits,
): string {
  return JSON.stringify(
    {
      input: request.input,
      instructions: request.instructions ?? null,
      outputSchema: request.outputSchema,
      toolGateway:
        request.toolGateway !== undefined && 'mode' in request.toolGateway
          ? request.toolGateway.mode
          : request.toolGateway !== undefined,
      profileId: profile.profileId,
      profileRevision: profile.profileRevision,
      limits,
      ...(request.model === undefined ? {} : { model: request.model }),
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
                serverId,
                authMode,
                tools,
                ...(connectionId === undefined ? {} : { connectionId }),
                ...(resources === undefined || resources.length === 0
                  ? {}
                  : { resources }),
                ...(prompt === undefined ? {} : { prompt }),
              }),
            ),
          }),
    },
    canonicalizeSubmissionDigest,
  );
}
