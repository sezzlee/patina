import { describe, expect, it } from 'vitest';
import { createPatinaClient } from './index.js';
import fixture from './generated-client-fixture.json' with { type: 'json' };

const { id, at } = fixture;

describe('generated SDK compatibility', () => {
  it('exposes the offending workflow node and bound on submission errors', async () => {
    const details = {
      limit: 'maxInvocations',
      effectiveLimit: 4,
      bound: 5,
      path: '/root/steps/1',
    };
    const actor = createPatinaClient({
      baseUrl: 'https://router.example',
      apiKey: 'fixture',
      fetch: async () =>
        Response.json(
          {
            code: 'plan_limit_exceeded',
            message: 'Plan too large',
            requestId: id,
            details,
          },
          { status: 422 },
        ),
    }).forActor({ tenantId: 'shop', actorId: 'buyer' });
    await expect(
      actor.submitWorkflow(
        {
          definition: { type: 'catalog', id, version: 1 },
          limits: { maxInvocations: 4, maxParallel: 1 },
          deadlineAt: at,
        },
        { idempotencyKey: 'review' },
      ),
    ).rejects.toMatchObject({
      status: 422,
      code: 'plan_limit_exceeded',
      details,
    });
  });
});

it('waitForWorkflow visits nested pending inputs while a sibling stays active', async () => {
  const inner = '019b0000-0000-7000-8000-000000000002';
  const sibling = '019b0000-0000-7000-8000-000000000003';
  const owner = '019b0000-0000-7000-8000-000000000004';
  const question = {
    createdAt: at,
    expiresAt: at,
    inputId: id,
    toolCallId: owner,
    kind: 'text',
    source: 'agent',
    origin: { agent: 'research', taskIndex: 0 },
  };
  const step = {
    nodeId: 'review',
    path: 'review',
    runId: id,
    ordinal: 1,
    attempts: 1,
    status: 'running',
    label: null,
    phase: null,
    failure: null,
    pendingInputs: [],
  };
  let polls = 0;
  const seen: string[] = [];
  const actor = createPatinaClient({
    baseUrl: 'https://router.example',
    apiKey: 'fixture',
    fetch: async (input, init) => {
      const request = new Request(input, init);
      expect(request.headers.get('patina-actor')).toBe('buyer');
      expect(request.headers.get('patina-tenant')).toBe('shop');
      const { pathname, searchParams } = new URL(request.url);
      if (pathname === '/v1/workflows/' + id) {
        const done = polls++ > 0;
        return Response.json({
          id,
          executionPolicyVersion: 'root-ledger-v2',
          deadlineAt: at,
          createdAt: at,
          updatedAt: at,
          lastEventSeq: 4,
          invocations: {
            pending: 0,
            running: done ? 0 : 2,
            succeeded: done ? 2 : 0,
            failed: 0,
          },
          usage: { inputTokens: null, outputTokens: null },
          ...(done
            ? { status: 'succeeded', result: 42 }
            : { status: 'running' }),
        });
      }
      const after = Number(searchParams.get('after'));
      const link = { ...step, waitReason: 'workflow' };
      if (pathname === '/v1/workflows/' + id + '/invocations')
        return Response.json({
          invocations:
            after === 0
              ? [{ ...link, waitingWorkflowId: sibling }]
              : [{ ...link, ordinal: 2, waitingWorkflowId: inner }],
          nextAfter: after === 0 ? 1 : null,
        });
      if (pathname === '/v1/workflows/' + sibling + '/invocations')
        return Response.json({ invocations: [step], nextAfter: null });
      if (pathname === '/v1/workflows/' + inner + '/invocations')
        return Response.json({
          invocations:
            after === 0
              ? [{ ...link, waitingWorkflowId: id }]
              : [
                  {
                    ...step,
                    ordinal: 2,
                    path: 'inner.review',
                    runId: owner,
                    pendingInputs: [question],
                  },
                ],
          nextAfter: after === 0 ? 1 : null,
        });
      throw new Error('Unexpected workflow read ' + pathname);
    },
  }).forActor({ tenantId: 'shop', actorId: 'buyer' });
  const result = await actor.waitForWorkflow(id, {
    signal: new AbortController().signal,
    onPendingInput(invocation) {
      expect(polls).toBe(1);
      expect(invocation).toMatchObject({
        runId: owner,
        pendingInputs: [question],
      });
      seen.push(invocation.path);
    },
  });
  expect(seen).toEqual(['inner.review']);
  expect(result).toEqual({ status: 'succeeded', result: 42 });
});

it('rejects unsafe workflow integers on submission, get and wait', async () => {
  const raw = JSON.stringify({
    id,
    status: 'succeeded',
    result: { items: ['exact'] },
    deadlineAt: at,
    createdAt: at,
    updatedAt: at,
    lastEventSeq: 2,
    invocations: { pending: 0, running: 0, succeeded: 0, failed: 0 },
    usage: { inputTokens: null, outputTokens: null },
  }).replace('"exact"', '9007199254740993');
  let requests = 0;
  const actor = createPatinaClient({
    baseUrl: 'https://router.example',
    apiKey: 'fixture',
    fetch: async () => {
      requests++;
      return new Response(raw, {
        headers: { 'Content-Type': 'application/json' },
      });
    },
  }).forActor({ tenantId: 'shop', actorId: 'buyer' });
  await expect(actor.getWorkflow(id)).rejects.toThrow(/safe integer/i);
  await expect(
    actor.waitForWorkflow(id, {
      signal: new AbortController().signal,
      onPendingInput: () => {},
    }),
  ).rejects.toThrow(/safe integer/i);
  await expect(
    actor.submitWorkflow(
      {
        definition: { type: 'catalog', id, version: 1 },
        input: { n: Number.MAX_SAFE_INTEGER + 1 },
        limits: { maxInvocations: 1, maxParallel: 1 },
        deadlineAt: at,
      },
      { idempotencyKey: 'too-big' },
    ),
  ).rejects.toThrow(/safe integer/i);
  expect(requests).toBe(2);
});
