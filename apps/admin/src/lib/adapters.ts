import {
  providerKeyNameOf,
  subscriptionNameOf,
  type Capabilities,
} from '@sezzlee/patina-contracts/admin';

export const RUST_ADAPTER = 'patina';

export function modeOf(adapter: string) {
  return adapter === RUST_ADAPTER ? 'rust' : undefined;
}

export function capabilitiesFor(
  tools: boolean,
  current?: Capabilities,
): Capabilities {
  if (current !== undefined) return { ...current, tools };
  return {
    textStreaming: true,
    imageInput: true,
    tools,
    approvals: false,
    structuredOutput: true,
  };
}

export type CredentialKind = 'subscription' | 'api-key';

export function credentialKindOf(
  reference: string | null,
): CredentialKind | undefined {
  if (subscriptionNameOf(reference) !== undefined) return 'subscription';
  if (providerKeyNameOf(reference) !== undefined) return 'api-key';
  return undefined;
}
