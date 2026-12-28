import { describe, expect, it } from 'vitest';
import { PatinaApiError, createPatinaAdminClient } from './index.js';
import fixture from './generated-client-fixture.json' with { type: 'json' };

const { id } = fixture;

describe('generated SDK compatibility', () => {
  it('preserves admin error identity and retry metadata', async () => {
    const admin = createPatinaAdminClient({
      baseUrl: 'https://router.example',
      adminKey: 'fixture',
      fetch: async (input, init) => {
        const request = new Request(input, init);
        expect(request.headers.get('authorization')).toBe('Bearer fixture');
        expect(new URL(request.url).pathname).toBe('/admin/v1/provider-keys');
        return Response.json(
          {
            code: 'unsupported_capability',
            message: 'Unavailable',
            requestId: id,
          },
          {
            status: 422,
            headers: { 'Retry-After': '7' },
          },
        );
      },
    });
    const error = await admin
      .listProviderKeys()
      .catch((error: unknown) => error);
    expect(error).toBeInstanceOf(PatinaApiError);
    expect(error).toMatchObject({
      status: 422,
      code: 'unsupported_capability',
      requestId: id,
      retryAfterSeconds: 7,
    });
  });
});
