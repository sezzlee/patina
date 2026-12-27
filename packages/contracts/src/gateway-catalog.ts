import { zFencedGrant } from './generated/v1/zod.gen.js';
import type {
  FencedGrant,
  GatewayCatalogTool,
} from './generated/v1/types.gen.js';
import { canonicalizeSubmissionDigest } from './submission-digest.js';

/** Names must be unique across the grant's projected offer. */
export function encodeGatewayCatalog(
  tools: readonly GatewayCatalogTool[],
): string {
  const sorted = tools
    .map((tool) => ({
      sourceId: tool.sourceId,
      connectionId: tool.connectionId,
      authorizationRevision: tool.authorizationRevision,
      name: tool.name,
      description: tool.description ?? '',
      inputSchema: tool.inputSchema,
      outputSchema: tool.outputSchema,
      effect: tool.effect ?? 'write',
    }))
    .sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
  return JSON.stringify(
    { format: 'gateway-catalog-v1', tools: sorted },
    canonicalizeSubmissionDigest,
  );
}

export async function gatewayCatalogDigest(
  tools: readonly GatewayCatalogTool[],
): Promise<string> {
  const bytes = new TextEncoder().encode(encodeGatewayCatalog(tools));
  const hash = await crypto.subtle.digest('SHA-256', bytes);
  return Array.from(new Uint8Array(hash), (byte) =>
    byte.toString(16).padStart(2, '0'),
  ).join('');
}

export type PerUserGatewayGrant = FencedGrant & { catalogDigest: string };

/** Build a fenced grant from the complete offer for this actor and session. */
export async function perUserGatewayGrant(
  grant: Omit<FencedGrant, 'mode' | 'catalogDigest'>,
  tools: readonly GatewayCatalogTool[],
): Promise<PerUserGatewayGrant> {
  const catalogDigest = await gatewayCatalogDigest(tools);
  const parsed = zFencedGrant.safeParse({
    ...grant,
    mode: 'fenced-v1',
    catalogDigest,
  });
  if (!parsed.success) throw new TypeError('Invalid gateway grant.');
  return { ...parsed.data, catalogDigest };
}
