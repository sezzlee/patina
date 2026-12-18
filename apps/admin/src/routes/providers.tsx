import { m } from '@/paraglide/messages';
import { providerSchema } from '@sezzlee/patina-contracts/admin';
import { useSuspenseQuery } from '@tanstack/react-query';
import { createFileRoute } from '@tanstack/react-router';
import { CircleAlertIcon, RepeatIcon } from 'lucide-react';
import { useMemo, type ReactNode } from 'react';
import { PageBody, PageHeader } from '@/components/page-header';
import {
  AddConnectionButton,
  AddConnectionDialog,
} from '@/components/providers/add-connection-dialog';
import { ProviderKeyRow } from '@/components/providers/provider-key-row';
import {
  ALL_API_KEY_PROVIDERS,
  PROVIDER_IDENTITY,
  ProviderMark,
} from '@/components/providers/provider-logo';
import { SubscriptionRow } from '@/components/providers/subscription-row';
import { useSubscriptions } from '@/components/providers/subscription-sign-in';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { useDocumentVisible, useLiveNow } from '@/hooks/use-live-clock';
import {
  profilesQuery,
  providerCapacityQuery,
  providerKeysQuery,
  subscriptionsQuery,
} from '@/queries';

export const Route = createFileRoute('/providers')({
  head: () => ({ meta: [{ title: m.nav_providers() }] }),
  loader: ({ context }) =>
    Promise.all([
      context.queryClient.query({ ...subscriptionsQuery, staleTime: 'static' }),
      context.queryClient.query({ ...providerKeysQuery, staleTime: 'static' }),
      context.queryClient.query({ ...profilesQuery, staleTime: 'static' }),
      context.queryClient.query({
        ...providerCapacityQuery,
        staleTime: 'static',
      }),
    ]),
  component: ProvidersPage,
});

function ProvidersPage() {
  const isVisible = useDocumentVisible();
  const { data: accounts } = useSubscriptions();
  const { data: storedKeys } = useSuspenseQuery({
    ...providerKeysQuery,
    refetchInterval: (query) =>
      query.state.data?.kind === 'available' &&
      query.state.data.keys.some(
        ({ checkRequested, status }) => status !== 'revoked' && checkRequested,
      )
        ? 3_000
        : false,
    refetchIntervalInBackground: false,
  });
  const { data: profiles } = useSuspenseQuery(profilesQuery);
  const { data: capacity } = useSuspenseQuery({
    ...providerCapacityQuery,
    refetchInterval: (query) =>
      query.state.data?.credentials.some(
        ({ effectiveCooldown, creditExhausted }) =>
          effectiveCooldown !== null || creditExhausted,
      )
        ? 30_000
        : false,
    refetchIntervalInBackground: false,
  });
  const capacityByRef = useMemo(
    () =>
      new Map(
        capacity.credentials.map((credential) => [
          `${credential.kind}:${credential.name}`,
          credential,
        ]),
      ),
    [capacity],
  );
  const coolingDown = capacity.credentials.some(
    ({ effectiveCooldown }) => effectiveCooldown !== null,
  );
  const nowMs = useLiveNow(isVisible && coolingDown);
  const canStoreKeys = storedKeys.kind === 'available';
  const sortedAccounts = [...accounts].toSorted((left, right) =>
    right.createdAt.localeCompare(left.createdAt),
  );
  const allKeys = (canStoreKeys ? [...storedKeys.keys] : []).toSorted(
    (left, right) => right.createdAt.localeCompare(left.createdAt),
  );
  const supportedProviders = providerSchema.options;
  const supportedSet = new Set<string>(supportedProviders);
  const plannedProviders = ALL_API_KEY_PROVIDERS.filter(
    (provider) => !supportedSet.has(provider),
  );

  return (
    <AddConnectionDialog canStoreKeys={canStoreKeys} accounts={accounts}>
      <PageHeader
        title={m.nav_providers()}
        description={m.providers_description()}
        actions={<AddConnectionButton />}
      />
      <PageBody>
        <div className="flex max-w-5xl flex-col gap-5">
          {canStoreKeys ? null : (
            <Alert>
              <CircleAlertIcon />
              <AlertTitle>{m.providers_keys_off()}</AlertTitle>
              <AlertDescription>{m.providers_keys_help()}</AlertDescription>
            </Alert>
          )}

          <ConnectionSection
            id="subscriptions"
            mark={
              <span
                aria-hidden="true"
                className="flex size-9 shrink-0 items-center justify-center rounded-lg border bg-muted/60 text-foreground"
              >
                <RepeatIcon className="size-4" />
              </span>
            }
            name={m.providers_subscriptions()}
            count={sortedAccounts.length}
            description={m.providers_accounts()}
            action={
              <AddConnectionButton
                start={{ kind: 'provider', method: 'subscription' }}
                variant="outline"
                size="sm"
              >
                {m.providers_connect()}
              </AddConnectionButton>
            }
          >
            {sortedAccounts.length === 0 ? (
              <p className="px-4 py-5 text-sm text-muted-foreground sm:px-5">
                {m.providers_empty()}
              </p>
            ) : (
              <ul className="divide-y">
                {sortedAccounts.map((account) => {
                  const users = profiles.filter(
                    ({ credentialRef }) =>
                      credentialRef === account.credentialRef,
                  );
                  return (
                    <SubscriptionRow
                      key={account.credentialRef}
                      account={account}
                      profiles={users}
                      cooldown={
                        capacityByRef.get(account.credentialRef)
                          ?.effectiveCooldown
                      }
                      capacity={capacityByRef.get(account.credentialRef)}
                      nowMs={nowMs}
                    />
                  );
                })}
              </ul>
            )}
          </ConnectionSection>

          {supportedProviders.map((provider) => {
            const identity = PROVIDER_IDENTITY[provider];
            const keysForProvider = allKeys.filter(
              (key) => key.provider === provider,
            );
            return (
              <ConnectionSection
                key={provider}
                id={`apikey-${provider}`}
                mark={<ProviderMark provider={provider} />}
                name={identity.name}
                count={keysForProvider.length}
                description={identity.apiKeyDescription}
                action={
                  canStoreKeys ? (
                    <AddConnectionButton
                      start={{
                        kind: 'name',
                        target: { kind: 'api-key', provider },
                      }}
                      variant="outline"
                      size="sm"
                    >
                      {m.providers_add_key()}
                    </AddConnectionButton>
                  ) : (
                    <Badge variant="secondary">{m.effort_off()}</Badge>
                  )
                }
              >
                {keysForProvider.length === 0 ? (
                  <p className="px-4 py-5 text-sm text-muted-foreground sm:px-5">
                    {canStoreKeys
                      ? m.providers_empty_keys({ provider: identity.name })
                      : m.providers_storage_off()}
                  </p>
                ) : (
                  <ul className="divide-y">
                    {keysForProvider.map((providerKey) => {
                      const users = profiles.filter(
                        ({ credentialRef }) =>
                          credentialRef === providerKey.credentialRef,
                      );
                      return (
                        <ProviderKeyRow
                          key={providerKey.credentialRef}
                          providerKey={providerKey}
                          profiles={users}
                          cooldown={
                            capacityByRef.get(providerKey.credentialRef)
                              ?.effectiveCooldown
                          }
                          capacity={capacityByRef.get(
                            providerKey.credentialRef,
                          )}
                          nowMs={nowMs}
                        />
                      );
                    })}
                  </ul>
                )}
              </ConnectionSection>
            );
          })}

          {plannedProviders.length === 0 ? null : (
            <div className="grid gap-3 sm:grid-cols-2">
              {plannedProviders.map((provider) => {
                const identity = PROVIDER_IDENTITY[provider];
                return (
                  <ConnectionSection
                    key={provider}
                    id={`planned-${provider}`}
                    mark={<ProviderMark provider={provider} />}
                    name={identity.name}
                    description={m.providers_coming_hint()}
                    action={
                      <Badge variant="secondary">{m.providers_coming()}</Badge>
                    }
                    muted
                  />
                );
              })}
            </div>
          )}
        </div>
      </PageBody>
    </AddConnectionDialog>
  );
}

function ConnectionSection({
  id,
  mark,
  name,
  count,
  description,
  action,
  muted = false,
  children,
}: {
  id: string;
  mark: ReactNode;
  name: string;
  count?: number;
  description: string;
  action: ReactNode;
  muted?: boolean;
  children?: ReactNode;
}) {
  const headingId = `${id}-heading`;
  return (
    <section
      aria-labelledby={headingId}
      className={
        muted
          ? 'rounded-xl border border-dashed bg-muted/25'
          : 'overflow-hidden rounded-xl border bg-card text-card-foreground'
      }
    >
      <header className="flex flex-wrap items-center gap-x-3.5 gap-y-3 px-4 py-3.5 sm:px-5">
        {mark}
        <div className="flex min-w-0 flex-1 flex-col gap-0.5">
          <div className="flex items-center gap-2">
            <h2
              id={headingId}
              className={
                muted
                  ? 'font-heading text-sm font-semibold text-muted-foreground'
                  : 'font-heading text-sm font-semibold'
              }
            >
              {name}
            </h2>
            {count === undefined ? null : (
              <Badge
                variant="secondary"
                className="font-mono-literal text-[11px] tabular-nums"
              >
                {count}
              </Badge>
            )}
          </div>
          <p className="text-xs text-muted-foreground">{description}</p>
        </div>
        {action}
      </header>
      {children === undefined ? null : (
        <div className="border-t">{children}</div>
      )}
    </section>
  );
}
