import { describe, expect, it } from 'vitest';
import { createPatinaClient } from './index.js';
import fixture from './generated-client-fixture.json' with { type: 'json' };

const { id, at } = fixture;

describe('versioned catalog', () => {
  it('sends only the reviewed rollback pins and returns the version and receipt', async () => {
    const digest = 'sha256:' + 'a'.repeat(64);
    const pins = {
      sourceVersion: 1,
      expectedLatestVersion: 2,
      expectedSourceDigest: digest,
    };
    const client = createPatinaClient({
      baseUrl: 'https://router.example',
      apiKey: 'fixture',
      fetch: async (input, init) => {
        const request = new Request(input, init);
        expect(request.method).toBe('POST');
        expect(request.url).toBe(
          `https://router.example/v1/catalog/${id}/rollback`,
        );
        expect(request.headers.get('authorization')).toBe('Bearer fixture');
        expect(request.headers.get('idempotency-key')).toBe('restore-1');
        expect(await request.json()).toEqual(pins);
        return Response.json({
          version: {
            entryId: id,
            version: 3,
            digest,
            publishedAt: at,
            publishedBy: 'application',
            body: {
              kind: 'workflow',
              definition: {
                formatVersion: 1,
                inputSchema: {},
                outputSchema: {},
                root: {
                  kind: 'value',
                  id: 'quote',
                  value: { kind: 'literal', value: 42 },
                },
              },
            },
          },
          receipt: {
            id: '019b0000-0000-7000-8000-000000000002',
            previousVersion: 2,
            rollbackSourceVersion: 1,
            approvedDefinitionDigest: digest,
          },
        });
      },
    });
    const restored = await client.rollbackCatalogWorkflow(id, pins, {
      idempotencyKey: 'restore-1',
    });
    expect(restored.version.version).toBe(3);
    expect(restored.receipt.rollbackSourceVersion).toBe(1);
  });

  it('publishes with an application key and projects the scoped terminal result', async () => {
    const body = {
      kind: 'workflow',
      definition: {
        formatVersion: 1,
        inputSchema: {},
        outputSchema: {},
        root: {
          kind: 'value',
          id: 'price',
          value: { kind: 'literal', value: 42 },
        },
      },
    } as const;
    const client = createPatinaClient({
      baseUrl: 'https://router.example',
      apiKey: 'fixture',
      fetch: async (input, init) => {
        const request = new Request(input, init);
        if (request.method === 'POST') {
          expect(request.url).toBe('https://router.example/v1/catalog');
          expect(request.headers.get('idempotency-key')).toBe('quote-1');
          expect(await request.json()).toEqual({
            name: 'quote',
            displayName: 'Quote',
            body,
          });
          return Response.json({
            entryId: id,
            version: 1,
            publishedAt: at,
            publishedBy: 'application',
            digest: 'sha256:fixture',
            body,
          });
        }
        expect(request.url).toBe('https://router.example/v1/workflows/' + id);
        expect(request.headers.get('patina-actor')).toBe('buyer');
        return Response.json({
          id,
          status: 'succeeded',
          executionPolicyVersion: 'root-ledger-v2',
          result: 42,
          deadlineAt: at,
          createdAt: at,
          updatedAt: at,
          lastEventSeq: 2,
          invocations: { pending: 0, running: 0, succeeded: 0, failed: 0 },
          usage: { inputTokens: null, outputTokens: null },
        });
      },
    });
    const published = await client.createCatalogEntry(
      { name: 'quote', displayName: 'Quote', body },
      { idempotencyKey: 'quote-1' },
    );
    expect(published.body).toEqual(body);
    const actor = client.forActor({ tenantId: 'shop', actorId: 'buyer' });
    await expect(
      actor.waitForWorkflow(id, {
        signal: new AbortController().signal,
        onPendingInput: async () => {
          throw new Error('unexpected input');
        },
      }),
    ).resolves.toEqual({ status: 'succeeded', result: 42 });
  });
});

it('reports catalog parameter errors with the request ID', async () => {
  const client = createPatinaClient({
    baseUrl: 'https://router.example',
    apiKey: 'fixture',
    fetch: async () =>
      Response.json(
        { code: 'invalid_request', requestId: id, message: 'Invalid request.' },
        { status: 400 },
      ),
  });
  await expect(client.getCatalogEntry('quote')).rejects.toMatchObject({
    name: 'PatinaApiError',
    status: 400,
    code: 'invalid_request',
    requestId: id,
  });
});
