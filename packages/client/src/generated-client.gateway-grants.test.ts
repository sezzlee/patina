import {
  zGatewayCatalogTool,
  zSubmitRunRequest,
} from '@sezzlee/patina-contracts/v1';
import { describe, expect, it } from 'vitest';
import {
  PatinaApiError,
  PatinaProtocolError,
  perUserGatewayGrant,
  gatewayCatalogDigest,
  createPatinaClient,
  type GatewayGrantAuthority,
  type GatewayGrantVersion,
  type RotateGatewayGrant,
} from './index.js';
import catalogVectors from '../../../crates/contracts/tests/fixtures/gateway-catalog.json' with { type: 'json' };
import fixture from './generated-client-fixture.json' with { type: 'json' };

const { id } = fixture;

describe('gateway grants', () => {
  const expected: GatewayGrantVersion = {
    attemptId: '019b0000-0000-7000-8000-000000000002',
    routerFence: 3,
    productFence: 5,
    grantGeneration: 1,
  };
  const body: RotateGatewayGrant = {
    expected,
    productFence: 6,
    token: 'fixture-gateway-token',
  };
  const grant: GatewayGrantAuthority = {
    runId: id,
    workflowId: '019b0000-0000-7000-8000-000000000003',
    ...expected,
  };

  function gatewayActor(fetch: typeof globalThis.fetch) {
    return createPatinaClient({
      baseUrl: 'https://router.example',
      apiKey: 'fixture',
      fetch,
    }).forActor({ tenantId: 'shop', actorId: 'buyer' });
  }

  it('reads and rotates the grant with actor headers and the supplied signal', async () => {
    const requests: Request[] = [];
    const rotated = {
      runId: id,
      ...expected,
      productFence: 6,
      grantGeneration: 2,
    };
    const actor = gatewayActor(async (input, init) => {
      const request = new Request(input, init);
      requests.push(request);
      expect(request.url).toBe(
        `https://router.example/v1/runs/${id}/gateway-grant`,
      );
      expect(request.headers.get('authorization')).toBe('Bearer fixture');
      expect(request.headers.get('patina-tenant')).toBe('shop');
      expect(request.headers.get('patina-actor')).toBe('buyer');
      if (request.method === 'GET') return Response.json(grant);
      expect(request.method).toBe('POST');
      expect(await request.json()).toEqual(body);
      return Response.json(rotated);
    });
    const controller = new AbortController();
    const options = { signal: controller.signal };
    await expect(actor.getGatewayGrant(id, options)).resolves.toEqual(grant);
    await expect(actor.rotateGatewayGrant(id, body, options)).resolves.toEqual(
      rotated,
    );
    controller.abort();
    expect(requests.map((request) => request.signal.aborted)).toEqual([
      true,
      true,
    ]);
  });

  it('renews a standalone workflow by registration without a router attempt', async () => {
    const version = { registration: 7, productFence: 2, grantGeneration: 3 };
    const rotation = {
      expected: version,
      productFence: 2,
      token: 'replacement-token',
    };
    const renewed = { ...version, grantGeneration: 4 };
    const actor = gatewayActor(async (input, init) => {
      const request = new Request(input, init);
      expect(request.url).toBe(
        `https://router.example/v1/workflows/${id}/gateway-grant`,
      );
      expect(request.headers.get('patina-tenant')).toBe('shop');
      expect(request.headers.get('patina-actor')).toBe('buyer');
      if (request.method === 'GET') return Response.json(version);
      expect(request.method).toBe('POST');
      expect(await request.json()).toEqual(rotation);
      return Response.json(renewed);
    });
    await expect(actor.getWorkflowGatewayGrant(id)).resolves.toEqual(version);
    await expect(
      actor.rotateWorkflowGatewayGrant(id, rotation),
    ).resolves.toEqual(renewed);
    const invalid = gatewayActor(async () => Response.json(grant));
    await expect(invalid.getWorkflowGatewayGrant(id)).rejects.toBeInstanceOf(
      PatinaProtocolError,
    );
  });

  it('rejects malformed grant authorities on both operations', async () => {
    const actor = gatewayActor(async () =>
      Response.json({ ...grant, grantGeneration: 0 }),
    );
    await expect(actor.getGatewayGrant(id)).rejects.toBeInstanceOf(
      PatinaProtocolError,
    );
    await expect(actor.rotateGatewayGrant(id, body)).rejects.toBeInstanceOf(
      PatinaProtocolError,
    );
  });

  it.for([
    ['get', 404, 'not_found'],
    ['rotate', 404, 'not_found'],
    ['rotate', 409, 'conflict'],
  ] as const)(
    'maps %s %i to PatinaApiError with code %s',
    async ([operation, status, code]) => {
      const actor = gatewayActor(async () =>
        Response.json(
          { code, message: 'Grant unavailable', requestId: id },
          { status },
        ),
      );
      const result =
        operation === 'get'
          ? actor.getGatewayGrant(id)
          : actor.rotateGatewayGrant(id, body);
      const error = await result.catch((error: unknown) => error);
      expect(error).toBeInstanceOf(PatinaApiError);
      expect(error).toMatchObject({ status, code, requestId: id });
    },
  );
});

it('submits the documented per-user offer with the full fenced grant', async () => {
  const example = catalogVectors.find(
    (v) => v.tools[0]?.name === 'records.get',
  );
  if (!example) throw new Error('Missing documented offer');
  const tools = zGatewayCatalogTool.array().parse(example.tools);
  const token = crypto.randomUUID();
  const grant = await perUserGatewayGrant(
    { token, grantGeneration: 1, productFence: 1 },
    tools,
  );
  expect(grant).toEqual({
    mode: 'fenced-v1',
    token,
    grantGeneration: 1,
    productFence: 1,
    catalogDigest: example.digest,
  });
  expect(await gatewayCatalogDigest(tools)).toBe(example.digest);
  expect(
    zSubmitRunRequest.parse({
      input: { kind: 'text', text: 'read' },
      toolGateway: grant,
    }).toolGateway,
  ).toEqual(grant);
});
