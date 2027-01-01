import { listPlugins } from '@/functions/plugins.functions';
import { getCostBudgets } from './functions/costs.functions';
import { catalogEntries, catalogVersions } from './functions/catalog.functions';
import type {
  ApplicationId,
  GetAdminLiveData,
  ListAdminProblemsQuery,
  ListAdminRunsQuery,
  RunId,
} from '@sezzlee/patina-contracts/admin';
import { subscriptionCredentialRef } from '@sezzlee/patina-contracts/admin';
import { queryOptions, replaceEqualDeep } from '@tanstack/react-query';
import {
  getApplication,
  getApplicationGateway,
  getApplicationMcpServerOAuth,
  listApplicationMcpOAuthReturnUris,
  listApplicationMcpServers,
  listApplications,
} from './functions/applications.functions';
import { getAdminLive } from './functions/live.functions';
import {
  getSkillUsage,
  listEnabledSharedSkills,
  listSkillVersions,
  listSkills,
} from './functions/skills.functions';
import { listCredentialModels } from './functions/models.functions';
import {
  listProfiles,
  listProfileRevisions,
} from './functions/profiles.functions';
import {
  listProviderCapacity,
  listProviderKeys,
} from './functions/providers.functions';
import {
  getRunDetail,
  listRunEvents,
  listProblems,
  listRuns,
} from './functions/runs.functions';
import { listSubscriptions } from './functions/subscriptions.functions';

export const costBudgetsQuery = queryOptions({
  queryKey: ['cost-budgets'],
  queryFn: () => getCostBudgets(),
  refetchInterval: 60_000,
});

export const applicationsQuery = queryOptions({
  queryKey: ['applications'],
  queryFn: () => listApplications(),
});

export function applicationQuery(applicationId: ApplicationId) {
  return queryOptions({
    queryKey: ['applications', applicationId],
    queryFn: () => getApplication({ data: { applicationId } }),
  });
}

export function applicationGatewayQuery(applicationId: ApplicationId) {
  return queryOptions({
    queryKey: ['applications', applicationId, 'gateway'],
    queryFn: () => getApplicationGateway({ data: { applicationId } }),
    refetchInterval: ({ state: { data } }) =>
      data?.catalog.policy.mode === 'perUser'
        ? 30_000
        : data?.policy.enabled && data.policy.discoveryState === 'pending'
          ? 5_000
          : false,
  });
}

export function applicationMcpServersQuery(applicationId: ApplicationId) {
  return queryOptions({
    queryKey: ['applications', applicationId, 'mcp-servers'],
    queryFn: () => listApplicationMcpServers({ data: { applicationId } }),
  });
}

export function applicationMcpServerOAuthQuery(
  applicationId: ApplicationId,
  serverId: string,
) {
  return queryOptions({
    queryKey: ['applications', applicationId, 'mcp-servers', serverId, 'oauth'],
    queryFn: () =>
      getApplicationMcpServerOAuth({ data: { applicationId, serverId } }),
  });
}

export function applicationMcpOAuthReturnUrisQuery(
  applicationId: ApplicationId,
) {
  return queryOptions({
    queryKey: ['applications', applicationId, 'mcp-oauth-return-uris'],
    queryFn: () =>
      listApplicationMcpOAuthReturnUris({ data: { applicationId } }),
  });
}

export function skillsQuery(owner: ApplicationId | null) {
  return queryOptions({
    queryKey: ['skills', owner ?? 'shared'],
    queryFn: () => listSkills({ data: { owner } }),
  });
}

export function skillVersionsQuery(
  owner: ApplicationId | null,
  skillId: string,
) {
  return queryOptions({
    queryKey: ['skills', owner ?? 'shared', skillId, 'versions'],
    queryFn: () => listSkillVersions({ data: { owner, skillId } }),
  });
}

export function skillUsageQuery(owner: ApplicationId | null, skillId: string) {
  return queryOptions({
    queryKey: ['skills', owner ?? 'shared', skillId, 'usage'],
    queryFn: () => getSkillUsage({ data: { owner, skillId } }),
  });
}

export function enabledSharedSkillsQuery(applicationId: ApplicationId) {
  return queryOptions({
    queryKey: ['applications', applicationId, 'shared-skills'],
    queryFn: () => listEnabledSharedSkills({ data: { applicationId } }),
  });
}

export const profilesQuery = queryOptions({
  queryKey: ['profiles'],
  queryFn: () => listProfiles(),
});

export function profileRevisionsQuery(profileId: string) {
  return queryOptions({
    queryKey: ['profiles', profileId, 'revisions'],
    queryFn: () => listProfileRevisions({ data: { profileId } }),
  });
}

export function problemsQuery(filter: ListAdminProblemsQuery) {
  return queryOptions({
    queryKey: ['problems', filter],
    queryFn: () => listProblems({ data: filter }),
  });
}

export function runsQuery(filter: ListAdminRunsQuery) {
  return queryOptions({
    queryKey: ['runs', filter],
    queryFn: () => listRuns({ data: filter }),
  });
}

export function runDetailQuery(runId: RunId) {
  return queryOptions({
    queryKey: ['runs', 'detail', runId],
    queryFn: () => getRunDetail({ data: { runId } }),
  });
}

export function runEventsInitialQuery(runId: RunId) {
  return queryOptions({
    queryKey: ['runs', 'events', runId],
    queryFn: () => listRunEvents({ data: { runId, after: 0, limit: 100 } }),
  });
}

export const subscriptionsQuery = queryOptions({
  queryKey: ['subscriptions'],
  queryFn: async ({ client, queryKey }) => {
    const accounts = await listSubscriptions();
    const previous = client.getQueryData<typeof accounts>(queryKey);
    const previousByName = new Map(
      previous?.map((account) => [account.name, account]),
    );
    for (const account of accounts) {
      const old = previousByName.get(account.name);
      if (
        old?.provider !== account.provider ||
        old.refreshedAt !== account.refreshedAt ||
        replaceEqualDeep(old.models, account.models) !== old.models
      ) {
        void client.invalidateQueries({
          queryKey: credentialModelsQuery(
            subscriptionCredentialRef(account.name, account.provider),
          ).queryKey,
        });
      }
    }
    return accounts;
  },
});

export const providerKeysQuery = queryOptions({
  queryKey: ['provider-keys'],
  queryFn: async ({ client, queryKey }) => {
    const result = await listProviderKeys();
    const previous = client.getQueryData<typeof result>(queryKey);
    if (result.kind === 'available') {
      const byRef = new Map(
        previous?.kind === 'available'
          ? previous.keys.map((key) => [key.credentialRef, key])
          : [],
      );
      for (const key of result.keys) {
        const old = byRef.get(key.credentialRef);
        if (
          !old ||
          old.status !== key.status ||
          old.checkedAt !== key.checkedAt ||
          replaceEqualDeep(old.models, key.models) !== old.models ||
          replaceEqualDeep(old.contextWindows, key.contextWindows) !==
            old.contextWindows
        ) {
          void client.invalidateQueries({
            queryKey: credentialModelsQuery(key.credentialRef).queryKey,
          });
        }
      }
    }
    return result;
  },
});

export const providerCapacityQuery = queryOptions({
  queryKey: ['provider-capacity'],
  queryFn: () => listProviderCapacity(),
});

export function liveSnapshotQuery(
  filters: NonNullable<GetAdminLiveData['query']>,
) {
  return queryOptions({
    queryKey: ['live', filters],
    queryFn: () => getAdminLive({ data: filters }),
    staleTime: 0,
  });
}

export function credentialModelsQuery(credentialRef: string, modelId?: string) {
  return queryOptions({
    queryKey:
      modelId === undefined
        ? ['models', credentialRef]
        : ['models', credentialRef, modelId],
    queryFn: () => listCredentialModels({ data: { credentialRef, modelId } }),
    staleTime: 60_000,
  });
}

export function catalogQuery(applicationId: ApplicationId) {
  return queryOptions({
    queryKey: ['catalog', applicationId],
    queryFn: () => catalogEntries({ data: { applicationId } }),
  });
}
export function versionsQuery(applicationId: ApplicationId, id: string) {
  return queryOptions({
    queryKey: ['catalog', applicationId, id],
    queryFn: () => catalogVersions({ data: { applicationId, id } }),
  });
}

export function pluginsQuery(applicationId: ApplicationId) {
  return queryOptions({
    queryKey: ['applications', applicationId, 'plugins'],
    queryFn: () => listPlugins({ data: { applicationId } }),
  });
}
