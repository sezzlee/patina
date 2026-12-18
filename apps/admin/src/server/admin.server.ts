import '@tanstack/react-start/server-only';
import {
  PatinaApiError,
  createPatinaAdminClient,
  type PatinaAdminClient,
} from '@sezzlee/patina-client/admin';
import { UnsafeJsonNumberError } from '@sezzlee/patina-contracts/admin';
import type {
  ApiErrorCode,
  ProviderKey,
  RunCostReport,
  RunId,
} from '@sezzlee/patina-contracts/admin';
import { notFound } from '@tanstack/react-router';
import type { AdminOutcome } from '../lib/outcome';
import { adminEnvironment } from './environment.server';
import { createGatewayAdminClient } from './gateway.server';
import { createCatalogAdminClient } from './catalog.server';
import { createPluginsAdminClient } from './plugins.server';
import { createSkillsAdminClient } from './skills.server';
import { errorName, logLine } from './log.server';

type AdminClient = PatinaAdminClient &
  ReturnType<typeof createGatewayAdminClient> &
  ReturnType<typeof createPluginsAdminClient> &
  ReturnType<typeof createSkillsAdminClient> &
  ReturnType<typeof createCatalogAdminClient>;

let client: AdminClient | undefined;

function adminClient(): AdminClient {
  if (client === undefined) {
    const { patinaUrl, adminApiKey } = adminEnvironment();
    const options = { baseUrl: patinaUrl, adminKey: adminApiKey };
    client = {
      ...createPatinaAdminClient(options),
      ...createGatewayAdminClient(options),
      ...createPluginsAdminClient(options),
      ...createSkillsAdminClient(options),
      ...createCatalogAdminClient(options),
    };
  }
  return client;
}

// The message of an PatinaApiError is the API's own safe text. Any other
// error (a refused connection, a proxy page) is logged by class name and
// replaced, because its message can name the API's address.
function browserSafe(error: unknown): unknown {
  if (error instanceof UnsafeJsonNumberError) return new Error(error.message);
  if (error instanceof PatinaApiError) {
    if (error.code === 'not_found') {
      return notFound();
    }
    logLine('error', 'admin API error', {
      code: error.code,
      status: error.status,
      requestId: error.requestId,
    });
    return new Error(`${error.message} (request ${error.requestId})`);
  }
  logLine('error', 'admin API unreachable', { error: errorName(error) });
  return new Error('The Patina API could not be reached.');
}

export async function readAdmin<T>(
  read: (client: AdminClient) => Promise<T>,
): Promise<T> {
  try {
    return await read(adminClient());
  } catch (error) {
    throw browserSafe(error);
  }
}

export async function changeAdmin<T>(
  change: (client: AdminClient) => Promise<T>,
  additionalRejection?: ApiErrorCode,
): Promise<AdminOutcome<T>> {
  try {
    return { kind: 'done', value: await change(adminClient()) };
  } catch (error) {
    if (
      error instanceof PatinaApiError &&
      (error.status < 500 || error.code === additionalRejection)
    ) {
      return { kind: 'rejected', code: error.code, message: error.message };
    }
    throw browserSafe(error);
  }
}

export type RunCostLookup =
  { kind: 'found'; report: RunCostReport } | { kind: 'not_found' };

export function readRunCostReport(runId: RunId): Promise<RunCostLookup> {
  return readAdmin(async (admin) => {
    try {
      return { kind: 'found', report: await admin.getRunCostReport(runId) };
    } catch (error) {
      if (error instanceof PatinaApiError && error.code === 'not_found') {
        return { kind: 'not_found' };
      }
      throw error;
    }
  });
}

export function readProviderKeys(): Promise<
  { kind: 'available'; keys: ProviderKey[] } | { kind: 'disabled' }
> {
  return readAdmin(async (admin) => {
    try {
      return { kind: 'available', keys: await admin.listProviderKeys() };
    } catch (error) {
      if (
        error instanceof PatinaApiError &&
        error.status === 422 &&
        error.code === 'unsupported_capability'
      ) {
        return { kind: 'disabled' };
      }
      throw error;
    }
  });
}
