import {
  zMcpAuthMode,
  type ApplicationId,
  type McpAuthMode,
} from '@sezzlee/patina-contracts/admin';
import type {
  listApplicationMcpOAuthReturnUris,
  listApplicationMcpServers,
  probeApplicationMcpServer,
} from '@/functions/applications.functions';
import { m } from '@/paraglide/messages';

export type McpServer = Awaited<
  ReturnType<typeof listApplicationMcpServers>
>[number];

export type McpReturnUri = Awaited<
  ReturnType<typeof listApplicationMcpOAuthReturnUris>
>[number];

export type McpProbeOutcome = Awaited<
  ReturnType<typeof probeApplicationMcpServer>
>;

export type McpProbeResult = Extract<
  McpProbeOutcome,
  { kind: 'done' }
>['value'];

export type McpAuthModeValue = McpAuthMode;
export const ALL_MCP_AUTH_MODES = zMcpAuthMode.options;

export function headerInputs(rows: readonly HeaderRowDraft[]) {
  return rows
    .map(({ name, value }) => ({ name: name.trim(), value }))
    .filter(({ name, value }) => name.length > 0 || value.length > 0);
}

export interface HeaderRowDraft {
  id: string;
  name: string;
  value: string;
}

export function newHeaderRowDraft(name = '', value = ''): HeaderRowDraft {
  return {
    id: `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`,
    name,
    value,
  };
}

export const mcpServersQueryKey = (applicationId: ApplicationId) => [
  'applications',
  applicationId,
  'mcp-servers',
];

export const mcpReturnUrisQueryKey = (applicationId: ApplicationId) => [
  'applications',
  applicationId,
  'mcp-oauth-return-uris',
];

export function authModeLabel(mode: string): string {
  switch (mode) {
    case 'caller_bearer':
      return m.applications_mcp_auth_caller_bearer();
    case 'oauth_connection':
      return m.applications_mcp_auth_oauth_connection();
    case 'none':
      return m.applications_mcp_auth_none();
    case 'application_secret':
      return m.applications_mcp_auth_application_secret();
    default:
      return mode;
  }
}

export function parseToolNames(value: string): string[] {
  const seen = new Set<string>();
  const out: string[] = [];
  for (const part of value.split(',')) {
    const trimmed = part.trim();
    if (trimmed.length > 0 && !seen.has(trimmed)) {
      seen.add(trimmed);
      out.push(trimmed);
    }
  }
  return out;
}
