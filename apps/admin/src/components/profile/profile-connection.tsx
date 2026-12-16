import {
  parseSubscriptionCredentialRef,
  providerKeyNameOf,
  type AdminProfile,
} from '@sezzlee/patina-contracts/admin';
import {
  PROVIDER_IDENTITY,
  ProviderLogo,
  SubscriptionProviderLogo,
  providerFamilyForModel,
  subscriptionFamilyOf,
  subscriptionKindLabel,
  type ProviderFamily,
} from '@/components/providers/provider-logo';
import { cn } from '@/lib/utils';
import { m } from '@/paraglide/messages';

export function modelOf(profile: AdminProfile): string | undefined {
  const { model } = profile.settings;
  return typeof model === 'string' ? model : undefined;
}

export function credentialFamilyOf(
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

export function CredentialCell({
  reference,
  apiKeyProviders,
  usable,
}: {
  reference: string | null;
  apiKeyProviders: ReadonlyMap<string, ProviderFamily>;
  usable: boolean;
}) {
  const status = (
    <span
      aria-hidden
      className={cn(
        'size-1.5 shrink-0 rounded-full',
        usable ? 'bg-status-live' : 'bg-destructive',
      )}
    />
  );
  const issue = usable ? null : (
    <span className="text-xs text-destructive">
      {m.profiles_connection_unusable()}
    </span>
  );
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
          <span className="flex items-center gap-1.5 text-xs text-muted-foreground">
            {status}
            {issue ?? subscriptionKindLabel(subscription.provider)}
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
          <span className="flex items-center gap-1.5 text-xs text-muted-foreground">
            {status}
            {issue ?? identity.apiKeyLabel}
          </span>
        </div>
      </div>
    );
  }
  return (
    <span className="flex items-center gap-1.5 text-xs text-destructive">
      {status}
      {m.profiles_connection_missing()}
    </span>
  );
}
