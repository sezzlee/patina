import '@tanstack/react-start/server-only';
import {
  PatinaApiError,
  PatinaProtocolError,
} from '@sezzlee/patina-client/admin';
import * as sdk from '@sezzlee/patina-client/admin/generated';
import {
  zErrorResponse,
  zListProviderCapacityResponse,
  type ListProviderCapacityResponse,
} from '@sezzlee/patina-contracts/admin';
import { readAdmin } from './admin.server';
import { adminEnvironment } from './environment.server';

export function readProviderCapacity(): Promise<ListProviderCapacityResponse> {
  return readAdmin(async () => {
    const { patinaUrl, adminApiKey } = adminEnvironment();
    const { response, data, error } = await sdk.listProviderCapacity({
      baseUrl: patinaUrl,
      auth: adminApiKey,
    });

    if (response === undefined || !response.ok) {
      const parsedError = zErrorResponse.safeParse(error);
      if (response !== undefined && parsedError.success) {
        throw new PatinaApiError(response.status, parsedError.data);
      }
      throw new PatinaProtocolError(
        response?.status ?? 0,
        'The provider capacity API did not return a valid response.',
      );
    }

    const parsed = zListProviderCapacityResponse.safeParse(data);
    if (!parsed.success) {
      throw new PatinaProtocolError(
        response.status,
        'The provider capacity response does not match the protocol.',
      );
    }
    return parsed.data;
  });
}
