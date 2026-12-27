import '@tanstack/react-start/server-only';
import {
  PatinaApiError,
  PatinaProtocolError,
} from '@sezzlee/patina-client/admin';
import * as sdk from '@sezzlee/patina-client/admin/generated';
import {
  zErrorResponse,
  zListAdminModelsResponse,
  type ListAdminModelsResponse,
} from '@sezzlee/patina-contracts/admin';
import { readAdmin } from './admin.server';
import { adminEnvironment } from './environment.server';

export type CredentialModelsLookup =
  ({ kind: 'found' } & ListAdminModelsResponse) | { kind: 'not_found' };

export function readCredentialModels(
  credentialRef: string,
  modelId?: string,
): Promise<CredentialModelsLookup> {
  return readAdmin(async () => {
    const { patinaUrl, adminApiKey } = adminEnvironment();
    const { response, data, error } = await sdk.listAdminModels({
      baseUrl: patinaUrl,
      auth: adminApiKey,
      query: { credentialRef, modelId },
    });

    if (response === undefined || !response.ok) {
      const parsedError = zErrorResponse.safeParse(error);
      if (response !== undefined && parsedError.success) {
        if (response.status === 404 || parsedError.data.code === 'not_found') {
          return { kind: 'not_found' };
        }
        throw new PatinaApiError(response.status, parsedError.data);
      }
      if (response?.status === 404) {
        return { kind: 'not_found' };
      }
      throw new PatinaProtocolError(
        response?.status ?? 0,
        'The admin models API did not return a valid response.',
      );
    }

    const parsed = zListAdminModelsResponse.safeParse(data);
    if (!parsed.success) {
      throw new PatinaProtocolError(
        response.status,
        'The admin models response does not match the protocol.',
      );
    }
    return { kind: 'found', ...parsed.data };
  });
}
