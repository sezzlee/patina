import { useSuspenseQuery } from '@tanstack/react-query';
import { useMemo } from 'react';
import type { CredentialOption } from '@/components/profile-revision-dialog';
import type { ProviderFamily } from '@/components/providers/provider-logo';
import { providerKeysQuery, subscriptionsQuery } from '@/queries';

export function useProfileConnections() {
  const { data: accounts } = useSuspenseQuery(subscriptionsQuery);
  const { data: storedKeys } = useSuspenseQuery(providerKeysQuery);

  return useMemo(() => {
    const keys = storedKeys.kind === 'available' ? storedKeys.keys : [];
    const apiKeyProviders = new Map<string, ProviderFamily>(
      keys.map(({ name, provider }) => [name, provider]),
    );
    const modelsByRef = new Map<string, ReadonlySet<string>>([
      ...accounts.map(
        ({ credentialRef, models }) =>
          [credentialRef, new Set(models.map(({ id }) => id))] as const,
      ),
      ...keys.map(
        ({ credentialRef, models }) =>
          [credentialRef, new Set(models.map(({ id }) => id))] as const,
      ),
    ]);
    const credentials: CredentialOption[] = [
      ...accounts
        .filter(({ status }) => status === 'active')
        .map(({ name, provider, credentialRef, models }) => ({
          reference: credentialRef,
          name,
          kind: 'subscription' as const,
          provider,
          models,
        })),
      ...keys
        .filter(({ status }) => status === 'active')
        .map(({ name, provider, credentialRef, verifiedAt, models }) => ({
          reference: credentialRef,
          name,
          kind: 'api-key' as const,
          provider,
          verified: verifiedAt !== null,
          models,
        })),
    ];
    return { credentials, apiKeyProviders, modelsByRef };
  }, [accounts, storedKeys]);
}
