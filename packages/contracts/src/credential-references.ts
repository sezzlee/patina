import type { SubscriptionProvider } from './generated/admin/types.gen.js';
import {
  zCreateProviderKeyRequestWritable,
  zCreateSubscriptionAccountRequest,
  zRevokeApplicationKeyPath,
} from './generated/admin/zod.gen.js';

export const PROVIDER_KEY_CREDENTIAL_PREFIX = 'apikey:';
export const SUBSCRIPTION_CREDENTIAL_PREFIX = 'chatgpt:';
export const SUBSCRIPTION_CREDENTIAL_PREFIXES: Record<
  SubscriptionProvider,
  `${SubscriptionProvider}:`
> = {
  chatgpt: 'chatgpt:',
  antigravity: 'antigravity:',
  claude: 'claude:',
};
export const providerKeyNameSchema =
  zCreateProviderKeyRequestWritable.shape.name;
export const subscriptionAccountNameSchema =
  zCreateSubscriptionAccountRequest.shape.name;
export const apiKeyIdSchema = zRevokeApplicationKeyPath.shape.key_id;

export interface ParsedSubscriptionCredentialRef {
  provider: SubscriptionProvider;
  name: string;
}

export function providerKeyCredentialRef(name: string): string {
  return PROVIDER_KEY_CREDENTIAL_PREFIX + providerKeyNameSchema.parse(name);
}

export function subscriptionCredentialRef(
  name: string,
  provider: SubscriptionProvider = 'chatgpt',
): string {
  return (
    SUBSCRIPTION_CREDENTIAL_PREFIXES[provider] +
    subscriptionAccountNameSchema.parse(name)
  );
}

export function providerKeyNameOf(
  reference: string | null,
): string | undefined {
  if (!reference?.startsWith(PROVIDER_KEY_CREDENTIAL_PREFIX)) return undefined;
  const result = providerKeyNameSchema.safeParse(
    reference.slice(PROVIDER_KEY_CREDENTIAL_PREFIX.length),
  );
  return result.success ? result.data : undefined;
}

export function parseSubscriptionCredentialRef(
  reference: string | null,
): ParsedSubscriptionCredentialRef | undefined {
  if (reference === null) return undefined;
  const providers: readonly SubscriptionProvider[] = [
    'chatgpt',
    'antigravity',
    'claude',
  ];
  for (const provider of providers) {
    const prefix = SUBSCRIPTION_CREDENTIAL_PREFIXES[provider];
    if (!reference.startsWith(prefix)) continue;
    const result = subscriptionAccountNameSchema.safeParse(
      reference.slice(prefix.length),
    );
    return result.success ? { provider, name: result.data } : undefined;
  }
  return undefined;
}

export function subscriptionNameOf(
  reference: string | null,
): string | undefined {
  return parseSubscriptionCredentialRef(reference)?.name;
}

export function subscriptionProviderOf(
  reference: string | null,
): SubscriptionProvider | undefined {
  return parseSubscriptionCredentialRef(reference)?.provider;
}
