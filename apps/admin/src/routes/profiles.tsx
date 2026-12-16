import { m } from '@/paraglide/messages';
import {
  parseSubscriptionCredentialRef,
  providerKeyNameOf,
  type AdminProfile,
} from '@sezzlee/patina-contracts/admin';
import { useSuspenseQuery } from '@tanstack/react-query';
import { createFileRoute } from '@tanstack/react-router';
import { LayersIcon, PlusIcon } from 'lucide-react';
import { useMemo } from 'react';
import { PageBody, PageHeader } from '@/components/page-header';
import { ManualModelBadge } from '@/components/profile/manual-model-badge';
import {
  effortLabel,
  parseReasoningEfforts,
  parseReasoningEffortsByModel,
} from '@/components/profile/model-catalog';
import {
  ProfileRevisionDialog,
  type CredentialOption,
} from '@/components/profile-revision-dialog';
import {
  PROVIDER_IDENTITY,
  ProviderLogo,
  SubscriptionProviderLogo,
  providerFamilyForModel,
  subscriptionFamilyOf,
  subscriptionKindLabel,
  type ProviderFamily,
} from '@/components/providers/provider-logo';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Empty,
  EmptyDescription,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from '@/components/ui/empty';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { modeOf, RUST_ADAPTER } from '@/lib/adapters';
import { formatNumber, formatDuration, formatTimestamp } from '@/lib/format';
import { cn } from '@/lib/utils';
import {
  profilesQuery,
  providerKeysQuery,
  subscriptionsQuery,
} from '@/queries';

export const Route = createFileRoute('/profiles')({
  loader: ({ context }) =>
    Promise.all([
      context.queryClient.query({ ...profilesQuery, staleTime: 'static' }),
      context.queryClient.query({ ...subscriptionsQuery, staleTime: 'static' }),
      context.queryClient.query({ ...providerKeysQuery, staleTime: 'static' }),
    ]),
  component: ProfilesPage,
});

function ProfilesPage() {
  const { data: profiles } = useSuspenseQuery(profilesQuery);
  const { data: accounts } = useSuspenseQuery(subscriptionsQuery);
  const { data: storedKeys } = useSuspenseQuery(providerKeysQuery);
  const existingIds = useMemo(
    () => new Set<string>(profiles.map(({ id }) => id)),
    [profiles],
  );

  const apiKeyProviders = useMemo(() => {
    const map = new Map<string, ProviderFamily>();
    if (storedKeys.kind === 'available') {
      for (const key of storedKeys.keys) {
        map.set(key.name, key.provider);
      }
    }
    return map;
  }, [storedKeys]);

  const credentialModelsByRef = useMemo(() => {
    const map = new Map<string, ReadonlySet<string>>();
    for (const account of accounts) {
      map.set(
        account.credentialRef,
        new Set(account.models.map(({ id }) => id)),
      );
    }
    if (storedKeys.kind === 'available') {
      for (const key of storedKeys.keys) {
        map.set(key.credentialRef, new Set(key.models.map(({ id }) => id)));
      }
    }
    return map;
  }, [accounts, storedKeys]);

  const credentials: CredentialOption[] = useMemo(
    () => [
      ...accounts
        .filter(({ status }) => status === 'active')
        .map(({ name, provider, credentialRef, models }) => ({
          reference: credentialRef,
          name,
          kind: 'subscription' as const,
          provider,
          models,
        })),
      ...(storedKeys.kind === 'available' ? storedKeys.keys : [])
        .filter(({ status }) => status === 'active')
        .map(({ name, provider, credentialRef, verifiedAt, models }) => ({
          reference: credentialRef,
          name,
          kind: 'api-key' as const,
          provider,
          verified: verifiedAt !== null,
          models,
        })),
    ],
    [accounts, storedKeys],
  );

  return (
    <>
      <PageHeader
        title={m.nav_profiles()}
        description={m.profiles_description()}
        actions={
          <ProfileRevisionDialog
            current={undefined}
            existingIds={existingIds}
            credentials={credentials}
            trigger={
              <Button>
                <PlusIcon data-icon="inline-start" />
                {m.profiles_new()}
              </Button>
            }
          />
        }
      />
      <PageBody>
        {profiles.length === 0 ? (
          <Empty>
            <EmptyHeader>
              <EmptyMedia variant="icon">
                <LayersIcon />
              </EmptyMedia>
              <EmptyTitle>{m.profiles_empty()}</EmptyTitle>
              <EmptyDescription>{m.profiles_empty_help()}</EmptyDescription>
            </EmptyHeader>
          </Empty>
        ) : (
          <div className="overflow-hidden rounded-xl border bg-card">
            <ProfilesTable
              profiles={profiles}
              existingIds={existingIds}
              credentials={credentials}
              apiKeyProviders={apiKeyProviders}
              credentialModelsByRef={credentialModelsByRef}
            />
          </div>
        )}
      </PageBody>
    </>
  );
}

function ProfilesTable({
  profiles,
  existingIds,
  credentials,
  apiKeyProviders,
  credentialModelsByRef,
}: {
  profiles: AdminProfile[];
  existingIds: ReadonlySet<string>;
  credentials: CredentialOption[];
  apiKeyProviders: ReadonlyMap<string, ProviderFamily>;
  credentialModelsByRef: ReadonlyMap<string, ReadonlySet<string>>;
}) {
  return (
    <Table>
      <TableHeader>
        <TableRow>
          <TableHead>{m.applications_profiles_profile()}</TableHead>
          <TableHead>{m.profiles_model_effort()}</TableHead>
          <TableHead>{m.common_connection()}</TableHead>
          <TableHead>{m.profiles_permissions()}</TableHead>
          <TableHead className="text-right">{m.profiles_revision()}</TableHead>
          <TableHead>{m.profiles_published()}</TableHead>
          <TableHead className="text-right">{m.common_action()}</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {profiles.map((profile) => {
          const model = modelOf(profile);
          const effort = effortOf(profile);
          const allowedEfforts = parseReasoningEfforts(
            profile.settings.allowedReasoningEfforts,
          );
          const effortOverrideCount = Object.keys(
            parseReasoningEffortsByModel(
              profile.settings.reasoningEffortsByModel,
            ),
          ).length;
          const family = credentialFamilyOf(
            profile.credentialRef,
            apiKeyProviders,
            model,
          );
          const discoveredModels =
            profile.credentialRef === null
              ? undefined
              : credentialModelsByRef.get(profile.credentialRef);
          const defaultModelManual =
            model !== undefined &&
            discoveredModels !== undefined &&
            !discoveredModels.has(model);
          const hasManualAllowedModel =
            discoveredModels !== undefined &&
            profile.allowedModels.some((id) => !discoveredModels.has(id));
          return (
            <TableRow
              key={profile.id}
              className={cn(
                family !== undefined && PROVIDER_IDENTITY[family].edgeClass,
              )}
            >
              <TableCell>
                <div className="flex flex-col gap-0.5">
                  <span className="font-medium">{profile.displayName}</span>
                  <span className="font-mono-literal text-xs text-muted-foreground">
                    {profile.id}
                  </span>
                </div>
              </TableCell>
              <TableCell>
                <div className="flex flex-col gap-1">
                  <div className="flex flex-wrap items-center gap-1.5">
                    {model === undefined ? (
                      <span className="text-xs text-muted-foreground">
                        {m.common_none()}
                      </span>
                    ) : (
                      <span className="font-mono-literal text-xs font-medium">
                        {model}
                      </span>
                    )}
                    {defaultModelManual ? <ManualModelBadge compact /> : null}
                    {effort === undefined ? null : (
                      <Badge
                        variant="outline"
                        className="h-5 px-1.5 text-[10px] font-normal"
                      >
                        {effortLabel(effort)}
                      </Badge>
                    )}
                    {allowedEfforts.length > 0 ? (
                      <Badge
                        variant="outline"
                        className="h-5 px-1.5 text-[10px] font-normal tabular-nums"
                      >
                        {allowedEfforts.length === 1
                          ? effortLabel(allowedEfforts[0] ?? '')
                          : m.profiles_general_count({
                              count: String(allowedEfforts.length),
                            })}
                      </Badge>
                    ) : null}
                    {effortOverrideCount > 0 ? (
                      <Badge
                        variant="secondary"
                        className="h-5 px-1.5 text-[10px] font-normal tabular-nums"
                      >
                        {m.profiles_rules({ count: effortOverrideCount })}
                      </Badge>
                    ) : null}
                  </div>
                  {profile.allowedModels.length > 0 ? (
                    <div className="flex flex-wrap items-center gap-1.5">
                      <span className="text-[11px] text-muted-foreground tabular-nums">
                        {m.profiles_extra({
                          count: profile.allowedModels.length,
                        })}
                      </span>
                      {hasManualAllowedModel ? (
                        <ManualModelBadge compact />
                      ) : null}
                    </div>
                  ) : null}
                </div>
              </TableCell>
              <TableCell>
                <CredentialCell
                  reference={profile.credentialRef}
                  apiKeyProviders={apiKeyProviders}
                />
              </TableCell>
              <TableCell>
                <div className="flex flex-col gap-1">
                  <div className="flex flex-wrap items-center gap-1.5 text-xs">
                    <span>
                      {MODE_LABEL[modeOf(profile.adapter) ?? 'other']}
                    </span>
                    {profile.capabilities.tools ? (
                      <Badge
                        variant="secondary"
                        className="h-5 px-1.5 text-[10px]"
                      >
                        {m.profiles_tools_label()}
                      </Badge>
                    ) : null}
                  </div>
                  <span className="text-xs text-muted-foreground tabular-nums">
                    {formatDeadline(profile.limits.deadlineMs)} ·{' '}
                    {profile.limits.maxModelCalls === null
                      ? m.profiles_no_call_limit()
                      : m.profiles_calls({
                          count: formatNumber(
                            profile.limits.maxModelCalls ?? 1000,
                          ),
                        })}{' '}
                    ·{' '}
                    {m.profiles_tokens({
                      count: formatNumber(profile.limits.maxOutputTokens),
                    })}
                  </span>
                </div>
              </TableCell>
              <TableCell className="text-right font-mono-literal text-xs tabular-nums">
                r{profile.revision}
              </TableCell>
              <TableCell className="text-xs text-muted-foreground tabular-nums">
                {formatTimestamp(profile.createdAt)}
              </TableCell>
              <TableCell className="text-right">
                <ProfileRevisionDialog
                  current={profile}
                  existingIds={existingIds}
                  credentials={credentials}
                  trigger={
                    <Button variant="outline" size="sm">
                      {profile.adapter === RUST_ADAPTER
                        ? m.profiles_new_revision()
                        : m.common_view()}
                    </Button>
                  }
                />
              </TableCell>
            </TableRow>
          );
        })}
      </TableBody>
    </Table>
  );
}

function formatDeadline(deadlineMs: number | undefined): string {
  if (deadlineMs === undefined) return m.profiles_no_timeout();
  return deadlineMs % 1_000 === 0
    ? formatDuration(deadlineMs / 1_000)
    : formatNumber(deadlineMs, { style: 'unit', unit: 'millisecond' });
}

const MODE_LABEL = {
  rust: 'Patina',
  get other() {
    return m.common_other();
  },
} as const;

function modelOf(profile: AdminProfile): string | undefined {
  const { model } = profile.settings;
  return typeof model === 'string' ? model : undefined;
}

function effortOf(profile: AdminProfile): string | undefined {
  const { effort } = profile.settings;
  return typeof effort === 'string' && effort !== '' ? effort : undefined;
}

function credentialFamilyOf(
  reference: string | null,
  apiKeyProviders: ReadonlyMap<string, ProviderFamily>,
  model: string | undefined,
): ProviderFamily | undefined {
  const subscription = parseSubscriptionCredentialRef(reference);
  if (subscription !== undefined) {
    return subscriptionFamilyOf(subscription.provider);
  }
  const apiKeyName = providerKeyNameOf(reference);
  if (apiKeyName !== undefined) {
    return (
      apiKeyProviders.get(apiKeyName) ??
      (model === undefined
        ? 'openai'
        : (providerFamilyForModel(model) ?? 'openai'))
    );
  }
  return model === undefined ? undefined : providerFamilyForModel(model);
}

function CredentialCell({
  reference,
  apiKeyProviders,
}: {
  reference: string | null;
  apiKeyProviders: ReadonlyMap<string, ProviderFamily>;
}) {
  const subscription = parseSubscriptionCredentialRef(reference);
  if (subscription !== undefined) {
    return (
      <div className="flex items-center gap-2">
        <SubscriptionProviderLogo
          provider={subscription.provider}
          className="size-4"
        />
        <div className="flex min-w-0 flex-col">
          <span className="truncate text-sm">{subscription.name}</span>
          <span className="text-xs text-muted-foreground">
            {subscriptionKindLabel(subscription.provider)}
          </span>
        </div>
      </div>
    );
  }
  const apiKeyName = providerKeyNameOf(reference);
  if (apiKeyName !== undefined) {
    const provider = apiKeyProviders.get(apiKeyName) ?? 'openai';
    const identity = PROVIDER_IDENTITY[provider];
    return (
      <div className="flex items-center gap-2">
        <ProviderLogo provider={provider} className="size-4" />
        <div className="flex min-w-0 flex-col">
          <span className="truncate text-sm">{apiKeyName}</span>
          <span className="text-xs text-muted-foreground">
            {identity.apiKeyLabel}
          </span>
        </div>
      </div>
    );
  }
  return (
    <span className="font-mono-literal text-xs text-muted-foreground">
      {reference ?? m.common_none()}
    </span>
  );
}
