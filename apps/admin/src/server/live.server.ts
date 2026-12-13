import '@tanstack/react-start/server-only';
import {
  PatinaApiError,
  PatinaProtocolError,
} from '@sezzlee/patina-client/admin';
import * as sdk from '@sezzlee/patina-client/admin/generated';
import {
  zErrorResponse,
  zGetAdminLiveResponse,
  type AdminLiveSnapshot,
  type GetAdminLiveData,
} from '@sezzlee/patina-contracts/admin';
import { readAdmin } from './admin.server';
import { adminEnvironment } from './environment.server';

export function readAdminLive(
  query: NonNullable<GetAdminLiveData['query']>,
): Promise<AdminLiveSnapshot> {
  return readAdmin(async () => {
    const { patinaUrl, adminApiKey } = adminEnvironment();
    const { response, data, error } = await sdk.getAdminLive({
      baseUrl: patinaUrl,
      auth: adminApiKey,
      query,
    });

    if (response === undefined || !response.ok) {
      const parsedError = zErrorResponse.safeParse(error);
      if (response !== undefined && parsedError.success) {
        throw new PatinaApiError(response.status, parsedError.data);
      }
      throw new PatinaProtocolError(
        response?.status ?? 0,
        'The live board API did not return a valid response.',
      );
    }

    const parsed = zGetAdminLiveResponse.safeParse(data);
    if (!parsed.success) {
      throw new PatinaProtocolError(
        response.status,
        'The live board response does not match the protocol.',
      );
    }
    return parsed.data;
  });
}
