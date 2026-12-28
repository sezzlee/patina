import { expect, it } from 'vitest';
import { createPatinaAdminClient, createPatinaClient } from './index.js';
import fixture from './generated-client-fixture.json' with { type: 'json' };

const { id } = fixture;

it('scopes execution evidence to the actor or the selected admin application', async () => {
  const baseUrl = 'https://router.example';
  const tree = {
    rootId: id,
    formatVersion: 1,
    executionPolicyVersion: 'root-ledger-v2',
    experimentVariantId: 'trial',
    totals: [
      {
        credentialKind: 'api_key',
        modelCalls: 1,
        incompleteCalls: 0,
        unpricedCalls: 0,
      },
    ],
    spans: [
      {
        id,
        name: 'run',
        attributes: { 'patina.interventions': { loop_warned: 1 } },
      },
    ],
  };
  const actor = createPatinaClient({
    baseUrl,
    apiKey: 'fixture',
    fetch: async (input, init) => {
      const request = new Request(input, init);
      expect(request.headers.get('patina-actor')).toBe('reader');
      expect(request.headers.get('patina-tenant')).toBe('shop');
      const url = new URL(request.url);
      if (url.pathname === '/v1/executions') {
        expect(url.searchParams.get('experimentVariantId')).toBe('trial');
        expect(url.searchParams.get('after')).toBe(id);
        return Response.json({ rootIds: [id] });
      }
      if (url.pathname === '/v1/executions/' + id + '/resources') {
        expect(url.searchParams.get('nodeId')).toBe(id);
        return Response.json({
          executionRootId: id,
          executionNodeId: id,
          effectiveResourceLimits: { maxModelTurns: 1 },
          resources: {
            asOf: '2026-01-02T00:00:00Z',
            revision: 3,
            time: {
              executionRemainingMs: 5000,
              wallRemainingMs: 6000,
              pausedForHuman: false,
            },
            spend: {
              maxUsd: 100,
              overshootUsd: 0,
              root: { usd: 20, tokens: {} },
              node: { usd: 20, tokens: {} },
            },
            work: {
              depth: 0,
              remainingDepth: 0,
              activeSlots: 1,
              availableParallelSlots: 0,
              modelAttemptsMode: 'limited',
              modelTurnsMode: 'limited',
              usedModelAttempts: 2,
              usedModelTurns: 1,
              remainingModelTurns: 0,
              remainingModelAttempts: 1,
            },
          },
        });
      }
      expect(url.pathname).toBe('/v1/executions/' + id);
      return Response.json(tree);
    },
  }).forActor({ tenantId: 'shop', actorId: 'reader' });
  expect(
    await actor.listExecutionRoots({ experimentVariantId: 'trial', after: id }),
  ).toEqual({ rootIds: [id] });
  expect(await actor.getExecutionTree(id)).toEqual(tree);
  const balances = await actor.getExecutionResources(id, {
    nodeId: id,
  });
  expect(balances.resources.spend.root.usd).toBe(20);
  expect(balances.resources.work.usedModelAttempts).toBe(2);
  expect(balances.resources.work.usedModelTurns).toBe(1);
  expect(balances.resources.work.remainingModelTurns).toBe(0);
  const admin = createPatinaAdminClient({
    baseUrl,
    adminKey: 'fixture',
    fetch: async (input, init) => {
      const request = new Request(input, init);
      expect(request.headers.has('patina-actor')).toBe(false);
      expect(request.url).toBe(
        baseUrl + '/admin/v1/applications/' + id + '/executions/' + id,
      );
      return Response.json(tree);
    },
  });
  expect(await admin.getExecutionTree(id, id)).toEqual(tree);
});

it('sends resume deltas with the same key on the run and execution APIs', async () => {
  const baseUrl = 'https://router.example';
  const paths: string[] = [];
  const fetch: typeof globalThis.fetch = async (input, init) => {
    const request = new Request(input, init);
    paths.push(new URL(request.url).pathname);
    expect(request.method).toBe('POST');
    expect(request.headers.get('idempotency-key')).toBe('extend');
    expect(await request.json()).toEqual({
      extraUsd: 0.25,
      extraModelCalls: 2,
    });
    if (request.url.includes('/executions/')) {
      if (!request.url.includes('/admin/')) {
        expect(request.headers.get('patina-tenant')).toBe('tenant');
        expect(request.headers.get('patina-actor')).toBe('actor');
      }
      return Response.json({ executionRootId: id, waitingOnUsd: true });
    }
    return Response.json({ runId: id }, { status: 202 });
  };
  const actor = createPatinaClient({
    baseUrl,
    apiKey: 'fixture',
    fetch,
  }).forActor({ tenantId: 'tenant', actorId: 'actor' });
  const admin = createPatinaAdminClient({
    baseUrl,
    adminKey: 'fixture',
    fetch,
  });
  for (const client of [actor, admin]) {
    await expect(
      client.resumeRun(
        id,
        { extraUsd: 0.25, extraModelCalls: 2 },
        { idempotencyKey: 'extend' },
      ),
    ).resolves.toEqual({ runId: id });
  }
  const delta = { extraUsd: 0.25, extraModelCalls: 2 };
  const options = { idempotencyKey: 'extend' };
  const waiting = { executionRootId: id, waitingOnUsd: true };
  await expect(actor.resumeExecution(id, delta, options)).resolves.toEqual(
    waiting,
  );
  await expect(admin.resumeExecution(id, id, delta, options)).resolves.toEqual(
    waiting,
  );
  expect(paths).toEqual([
    `/v1/runs/${id}/resume`,
    `/admin/v1/runs/${id}/resume`,
    `/v1/executions/${id}/resume`,
    `/admin/v1/applications/${id}/executions/${id}/resume`,
  ]);
});
