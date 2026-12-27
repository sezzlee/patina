import catalogVectors from '../../../crates/contracts/tests/fixtures/gateway-catalog.json' with { type: 'json' };
import { zGatewayCatalogTool } from '@sezzlee/patina-contracts/v1';
import {
  isTerminalRunEvent,
  isTerminalRunStatus,
  zSubmitRunRequest,
  zAnswerRunInputRequest,
  type QuestionAnswer,
} from '@sezzlee/patina-contracts/v1';
import { describe, expect, it } from 'vitest';
import {
  PatinaApiError,
  PatinaApplicationBudgetExhaustedError,
  PatinaProtocolError,
  computeSubmissionDigest,
  perUserGatewayGrant,
  gatewayCatalogDigest,
  createPatinaAdminClient,
  createPatinaClient,
  parseLiveStreamEvent,
  readLiveStreamEvents,
  readServerSentData,
  type GatewayGrantAuthority,
  type GatewayGrantVersion,
  type RotateGatewayGrant,
} from './index.js';
import vectors from '../../../crates/contracts/tests/fixtures/submission-digest.json' with { type: 'json' };

const id = '019b0000-0000-7000-8000-000000000001';
const at = '2026-12-07T01:02:03.000Z';
const headers = { 'Content-Type': 'text/event-stream' };

function runResponse(status: string) {
  return {
    id,
    sessionId: id,
    executionPolicyVersion: 'root-ledger-v2',
    status,
    ...(status === 'waiting'
      ? { waitReason: 'mcp_task', pendingInputs: [] }
      : {}),
    profileId: 'fixture',
    profileRevision: 1,
    anomalies: [],
    usage: { inputTokens: null, outputTokens: null },
    createdAt: at,
    updatedAt: at,
  };
}

function stream(parts: readonly string[]) {
  return new Response(
    new ReadableStream<Uint8Array>({
      start(controller) {
        for (const part of parts)
          controller.enqueue(new TextEncoder().encode(part));
        controller.close();
      },
    }),
    { headers },
  );
}

describe('generated SDK compatibility', () => {
  it('keeps team membership, shares and binary downloads in the actor scope', async () => {
    const paths: string[] = [];
    const limits = {
      maxMessages: 2,
      maxParallel: 2,
      maxTasks: 1,
      maxTurns: 4,
      durationMs: 30000,
    };
    const lead = { name: 'lead', send: true, wake: false, assign: true };
    const team = {
      id,
      limits,
      members: [{ ...lead, sessionId: id, revoked: false }],
      tasks: [],
      shares: [],
    };
    const actor = createPatinaClient({
      baseUrl: 'https://router.example',
      apiKey: 'fixture',
      fetch: async (input, init) => {
        const req = new Request(input, init);
        expect(req.headers.get('patina-actor')).toBe('reader');
        expect(req.headers.get('patina-tenant')).toBe('shop');
        const path = new URL(req.url).pathname;
        paths.push(req.method + ' ' + path);
        if (req.method === 'DELETE') return new Response(null, { status: 204 });
        if (path.includes('/files/'))
          return new Response(Uint8Array.of(0, 255));
        if (path.includes('/shares/'))
          return Response.json({ id, member: 'lead', finding: 'full text' });
        if (path.endsWith('/shares')) {
          expect(await req.json()).toEqual({
            sessionId: id,
            path: 'quote.txt',
          });
          return Response.json(id);
        }
        return Response.json(team);
      },
    }).forActor({ tenantId: 'shop', actorId: 'reader' });
    const agent = { type: 'catalog', id, version: 1 } as const;
    const created = await actor.createTeam({
      limits,
      members: [
        { ...lead, agent },
        { ...lead, name: 'research', assign: false, agent },
      ],
    });
    expect(await actor.getTeam(created.id)).toEqual(team);
    const ref = await actor.publishTeamShare(id, {
      sessionId: id,
      path: 'quote.txt',
    });
    expect((await actor.getTeamShare(id, ref)).finding).toBe('full text');
    expect(await actor.readTeamFile(id, ref)).toEqual(Uint8Array.of(0, 255));
    await actor.revokeTeamMember(id, id);
    expect(paths).toEqual([
      'POST /v1/teams',
      `GET /v1/teams/${id}`,
      `POST /v1/teams/${id}/shares`,
      `GET /v1/teams/${id}/shares/${id}`,
      `GET /v1/teams/${id}/files/${id}`,
      `DELETE /v1/teams/${id}/members/${id}`,
    ]);
  });

  it('sends a scoped instruction and returns the original receipt on retry', async () => {
    const receipt = { runId: id, messageId: id, sequence: 1, acceptedAt: at };
    const statuses = [202, 200, 409];
    const actor = createPatinaClient({
      baseUrl: 'https://router.example',
      apiKey: 'fixture',
      fetch: async (input, init) => {
        const request = new Request(input, init);
        expect(request.url).toBe(
          `https://router.example/v1/runs/${id}/messages`,
        );
        expect(request.method).toBe('POST');
        expect(request.headers.get('authorization')).toBe('Bearer fixture');
        expect(request.headers.get('patina-tenant')).toBe('tenant');
        expect(request.headers.get('patina-actor')).toBe('actor');
        expect(request.headers.get('idempotency-key')).toBe('note-1');
        const status = statuses.shift();
        if (status === undefined) throw new Error('Unexpected extra request');
        if (status === 409) {
          return Response.json(
            {
              code: 'idempotency_conflict',
              message: 'Key reused',
              requestId: id,
            },
            { status },
          );
        }
        expect(await request.json()).toEqual({ text: '  compare\n' });
        return Response.json(receipt, { status });
      },
    }).forActor({ tenantId: 'tenant', actorId: 'actor' });
    const send = (text: string) =>
      actor.sendRunMessage(id, { text }, { idempotencyKey: 'note-1' });
    await expect(send('  compare\n')).resolves.toEqual(receipt);
    await expect(send('  compare\n')).resolves.toEqual(receipt);
    await expect(send('different')).rejects.toMatchObject({
      code: 'idempotency_conflict',
    });
  });

  it('streams instructions and anomalies until a terminal event', async () => {
    const base = { v: 1, runId: id, at, messageId: id, sequence: 1 };
    const frames = [
      { ...base, seq: 1, type: 'message.queued' },
      { ...base, seq: 2, type: 'message.applied', step: 3 },
      {
        v: 1,
        runId: id,
        at,
        seq: 3,
        type: 'anomaly.detected',
        kind: 'unchanged_round',
        action: 'stop',
        step: 5,
      },
      {
        v: 1,
        runId: id,
        at,
        seq: 4,
        type: 'run.failed',
        failure: { code: 'anomaly_detected', message: 'Stopped.' },
      },
    ];
    const actor = createPatinaClient({
      baseUrl: 'https://router.example',
      apiKey: 'fixture',
      fetch: async () =>
        stream(frames.map((event) => `data: ${JSON.stringify(event)}\n\n`)),
    }).forActor({ tenantId: 'tenant', actorId: 'actor' });
    const events = [];
    for await (const event of actor.streamEvents(id)) events.push(event);
    expect(events).toEqual(frames);
  });

  it('keeps watching a box waiter across the resumed status event', async () => {
    const base = { v: 1, runId: id, at };
    const frames = [
      {
        ...base,
        seq: 1,
        type: 'status.changed',
        status: 'waiting',
        waitReason: 'box',
      },
      { ...base, seq: 2, type: 'status.changed', status: 'running' },
      { ...base, seq: 3, type: 'run.cancelled' },
    ];
    const waiting = { ...runResponse('waiting'), waitReason: 'box' };
    const actor = createPatinaClient({
      baseUrl: 'https://router.example',
      apiKey: 'fixture',
      fetch: async (input) =>
        new Request(input).url.includes('/events')
          ? stream(frames.map((event) => `data: ${JSON.stringify(event)}\n\n`))
          : Response.json(waiting),
    }).forActor({ tenantId: 'tenant', actorId: 'actor' });
    await expect(actor.getRun(id)).resolves.toMatchObject(waiting);
    const events = [];
    for await (const event of actor.streamEvents(id)) events.push(event);
    expect(events).toEqual(frames);
  });

  it.for([
    'Istanbul',
    ['ist'],
    { source: 'option', optionIds: ['ist'] },
    { source: 'custom', text: 'Izmir' },
    { source: 'mixed', optionIds: ['ist'], text: 'Izmir' },
  ] satisfies QuestionAnswer[])(
    'uses the same actor-scoped input URL for questions and receipts ($#)',
    async (value) => {
      const request = {
        source: 'agent',
        question:
          typeof value === 'string'
            ? { kind: 'text', question: 'Which city?' }
            : {
                kind: 'choice',
                header: 'Cities',
                question: 'Which cities?',
                multiple: true,
                allowOther: true,
                options: [
                  {
                    id: 'ist',
                    label: 'Istanbul',
                    description: 'On the Bosphorus',
                    recommended: true,
                  },
                  { id: 'ank', label: 'Ankara' },
                ],
              },
      };
      const detail = {
        inputId: id,
        runId: id,
        toolCallId: id,
        createdAt: at,
        expiresAt: at,
        state: 'open',
        source: 'agent',
        kind: request.question.kind,
        request,
        answer: null,
        receipt: null,
      };
      const receipt = {
        inputId: id,
        runId: id,
        state: 'answered',
        resolution: 'answer',
        resolvedAt: at,
      };
      const actor = createPatinaClient({
        baseUrl: 'https://router.example',
        apiKey: 'fixture',
        fetch: async (input) => {
          const call = new Request(input);
          expect(new URL(call.url).pathname).toBe(
            '/v1/runs/' + id + '/inputs/' + id,
          );
          if (call.method === 'GET') return Response.json(detail);
          expect(call.method).toBe('POST');
          expect(await call.json()).toEqual({
            action: 'answer',
            value,
          });
          return Response.json(receipt);
        },
      }).forActor({ tenantId: 'tenant', actorId: 'actor' });
      await expect(actor.getRunInput(id, id)).resolves.toEqual(detail);
      await expect(
        actor.answerRunInput(id, id, { action: 'answer', value }),
      ).resolves.toEqual(receipt);
    },
  );

  it('keeps unavailable tools on admission, snapshots and strict errors', async () => {
    const unavailableTools = [{ name: 'records.get', reason: 'not_offered' }];
    const actor = createPatinaClient({
      baseUrl: 'https://router.example',
      apiKey: 'fixture',
      fetch: async (input) => {
        const request = new Request(input);
        if (request.method === 'GET')
          return Response.json({
            ...runResponse('queued'),
            pendingInputs: [],
            unavailableTools,
          });
        if ((await request.json()).requireGatewayTools)
          return Response.json(
            {
              code: 'gateway_tools_unavailable',
              message: 'Unavailable',
              requestId: id,
              details: { unavailableTools },
            },
            { status: 422 },
          );
        return Response.json(
          {
            runId: id,
            sessionId: id,
            profileId: 'fixture',
            profileRevision: 1,
            executionPolicyVersion: 'root-ledger-v2',
            status: 'queued',
            unavailableTools,
          },
          { status: 202 },
        );
      },
    }).forActor({ tenantId: 'shop', actorId: 'reader' });
    const body = {
      input: { kind: 'text', text: 'Read' },
      toolGateway: await perUserGatewayGrant(
        { token: '0123456789abcdef', productFence: 1, grantGeneration: 1 },
        [],
      ),
    } as const;
    await expect(
      actor.submitRun(id, body, { idempotencyKey: 'report' }),
    ).resolves.toMatchObject({ unavailableTools });
    await expect(actor.getRun(id)).resolves.toMatchObject({ unavailableTools });
    await expect(
      actor.submitRun(
        id,
        { ...body, requireGatewayTools: true },
        { idempotencyKey: 'strict' },
      ),
    ).rejects.toMatchObject({
      status: 422,
      code: 'gateway_tools_unavailable',
      details: { unavailableTools },
    });
  });

  it('computes the shared submission digests', async () => {
    expect(vectors.length).toBeGreaterThan(0);
    for (const { request, profileId, profileRevision, value } of vectors) {
      await expect(
        computeSubmissionDigest(zSubmitRunRequest.parse(request), {
          profileId,
          profileRevision,
        }),
      ).resolves.toEqual({ version: 'limit-aware-v1', value });
    }
  });

  it('reassembles split CRLF frames, ignores heartbeats and preserves the UI marker', async () => {
    const response = stream([
      ': ping\r',
      '\n\r\nid: 1\r\ndata: alpha\r',
      '\ndata: beta\r\n\r',
      '\ndata: [DONE]\n\n',
    ]);
    const received: string[] = [];
    for await (const data of readServerSentData(response)) received.push(data);
    expect(received).toEqual(['alpha\nbeta', '[DONE]']);
  });

  it('replays from the last sequence and suppresses duplicate events', async () => {
    const first = {
      v: 1,
      runId: id,
      seq: 1,
      at,
      type: 'text.delta',
      partId: 'p',
      delta: 'hi',
    };
    const last = { v: 1, runId: id, seq: 2, at, type: 'run.cancelled' };
    const seen: string[] = [];
    const actor = createPatinaClient({
      baseUrl: 'https://router.example',
      apiKey: 'fixture',
      fetch: async (input, init) => {
        const request = new Request(input, init);
        const url = new URL(request.url);
        expect(request.headers.get('authorization')).toBe('Bearer fixture');
        expect(request.headers.get('patina-tenant')).toBe('tenant');
        if (!url.pathname.endsWith('/events')) {
          return Response.json(runResponse('cancelled'));
        }
        seen.push(url.search);
        return stream(
          seen.length === 1
            ? ['data: ' + JSON.stringify(first) + '\n\n']
            : [
                'data: ' + JSON.stringify(first) + '\n\n',
                'data: ' + JSON.stringify(last) + '\n\n',
              ],
        );
      },
    }).forActor({ tenantId: 'tenant', actorId: 'actor' });
    const events = [];
    for await (const event of actor.streamEvents(id)) events.push(event);
    expect(seen).toEqual(['?after=0', '?after=1']);
    expect(events).toEqual([first, last]);
  });

  it('resumes past an unknown plan event without dropping known plan events', async () => {
    const first = {
      v: 1,
      runId: id,
      seq: 1,
      at,
      type: 'plan.created',
      planId: id,
      ownerNodeId: id,
      revision: 1,
    };
    const unknown = {
      v: 1,
      runId: id,
      seq: 2,
      at,
      type: 'plan.future',
      detail: 'ignored',
    };
    const changed = {
      ...first,
      seq: 3,
      type: 'plan.amended',
      revision: 2,
      previousRevision: 1,
      affectedStepIds: ['read'],
      reservedBefore: 1,
      reservedAfter: 0,
    };
    const last = { v: 1, runId: id, seq: 4, at, type: 'run.cancelled' };
    const seen: string[] = [];
    const actor = createPatinaClient({
      baseUrl: 'https://router.example',
      apiKey: 'fixture',
      fetch: async (input, init) => {
        const request = new Request(input, init);
        const url = new URL(request.url);
        if (!url.pathname.endsWith('/events')) {
          return Response.json(runResponse('cancelled'));
        }
        seen.push(url.search);
        return stream(
          seen.length === 1
            ? [
                'data: ' + JSON.stringify(first) + '\n\n',
                'data: ' + JSON.stringify(unknown) + '\n\n',
              ]
            : [
                'data: ' + JSON.stringify(unknown) + '\n\n',
                'data: ' + JSON.stringify(changed) + '\n\n',
                'data: ' + JSON.stringify(last) + '\n\n',
              ],
        );
      },
    }).forActor({ tenantId: 'tenant', actorId: 'actor' });
    const events = [];
    for await (const event of actor.streamEvents(id)) events.push(event);
    expect(seen).toEqual(['?after=0', '?after=2']);
    expect(events).toEqual([first, changed, last]);
  });

  it('rejects invalid event envelopes with a protocol error', async () => {
    const invalidEnvelopes: readonly unknown[] = [
      null,
      [],
      { seq: 0, type: 'future.event' },
      { seq: 1_000_000_000, type: 'future.event' },
      { seq: 1.5, type: 'future.event' },
      { seq: 1, type: '' },
    ];
    for (const envelope of invalidEnvelopes) {
      const actor = createPatinaClient({
        baseUrl: 'https://router.example',
        apiKey: 'fixture',
        fetch: async () =>
          stream(['data: ' + JSON.stringify(envelope) + '\n\n']),
      }).forActor({ tenantId: 'tenant', actorId: 'actor' });
      await expect(actor.streamEvents(id).next()).rejects.toBeInstanceOf(
        PatinaProtocolError,
      );
    }
  });

  it('rejects malformed payloads for known event types with a protocol error', async () => {
    const malformed = { v: 1, runId: id, seq: 1, at, type: 'text.delta' };
    const actor = createPatinaClient({
      baseUrl: 'https://router.example',
      apiKey: 'fixture',
      fetch: async () =>
        stream(['data: ' + JSON.stringify(malformed) + '\n\n']),
    }).forActor({ tenantId: 'tenant', actorId: 'actor' });
    await expect(actor.streamEvents(id).next()).rejects.toBeInstanceOf(
      PatinaProtocolError,
    );
  });

  it('treats waiting and unknown run statuses as non-terminal', async () => {
    expect(isTerminalRunStatus('waiting')).toBe(false);
    expect(isTerminalRunStatus('future_status')).toBe(false);
    expect(isTerminalRunEvent({ type: 'future.event' })).toBe(false);

    const last = { v: 1, runId: id, seq: 1, at, type: 'run.cancelled' };
    const statuses = ['waiting', 'future_status', 'cancelled'];
    let runChecks = 0;
    let streamOpens = 0;
    const actor = createPatinaClient({
      baseUrl: 'https://router.example',
      apiKey: 'fixture',
      fetch: async (input, init) => {
        const request = new Request(input, init);
        const url = new URL(request.url);
        if (!url.pathname.endsWith('/events')) {
          const status = statuses[runChecks] ?? 'cancelled';
          runChecks += 1;
          return Response.json(runResponse(status));
        }
        streamOpens += 1;
        return stream(
          streamOpens < 4 ? [] : ['data: ' + JSON.stringify(last) + '\n\n'],
        );
      },
    }).forActor({ tenantId: 'tenant', actorId: 'actor' });
    const events = [];
    for await (const event of actor.streamEvents(id)) events.push(event);
    expect(runChecks).toBe(3);
    expect(events).toEqual([last]);
  });

  it('accepts unknown run statuses in getRun while rejecting malformed known statuses', async () => {
    const unknownRun = runResponse('future_status');
    const brokenSucceeded = runResponse('succeeded');
    let calls = 0;
    const actor = createPatinaClient({
      baseUrl: 'https://router.example',
      apiKey: 'fixture',
      fetch: async () => {
        calls += 1;
        return Response.json(calls === 1 ? unknownRun : brokenSucceeded);
      },
    }).forActor({ tenantId: 'tenant', actorId: 'actor' });
    await expect(actor.getRun(id)).resolves.toEqual(unknownRun);
    await expect(actor.getRun(id)).rejects.toBeInstanceOf(PatinaProtocolError);
  });

  it('exposes the blocking run and passes the bounded wait to cancelRun', async () => {
    const actor = createPatinaClient({
      baseUrl: 'https://router.example',
      apiKey: 'fixture',
      fetch: async (input, init) => {
        const url = new URL(new Request(input, init).url);
        if (url.pathname.endsWith('/cancel')) {
          expect(url.search).toBe('?wait=15');
          return Response.json(runResponse('cancelled'));
        }
        return Response.json(
          { code: 'session_busy', message: 'Busy', requestId: id, runId: id },
          { status: 409 },
        );
      },
    }).forActor({ tenantId: 'shop', actorId: 'reader' });
    await expect(
      actor.submitRun(
        id,
        { input: { kind: 'text', text: 'Next' } },
        { idempotencyKey: 'next' },
      ),
    ).rejects.toMatchObject({ code: 'session_busy', status: 409, runId: id });
    await expect(actor.cancelRun(id, { wait: 15 })).resolves.toMatchObject({
      status: 'cancelled',
    });
  });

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

it('accepts URL answers with omitted or null content', () => {
  for (const answer of [
    { action: 'accept' },
    { action: 'accept', content: null },
  ])
    expect(zAnswerRunInputRequest.parse(answer)).toEqual(answer);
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

describe('live board stream', () => {
  const run = {
    runId: id,
    applicationId: id,
    applicationName: 'app',
    profileId: 'fixture',
    model: null,
    credentialRef: null,
    providerScopeIds: [],
    state: 'running',
    heldReason: null,
    heldUntil: null,
    workerId: id,
    queuedAt: at,
    startedAt: at,
    finishedAt: null,
    outcome: null,
    failureCode: null,
    cancelRequested: false,
    activity: { kind: 'tool', name: 'read' },
    usage: null,
  };

  it('validates each frame of the stream and rejects a frame outside the protocol', async () => {
    const delta = {
      type: 'runs',
      snapshotAt: at,
      upserted: [run],
      removed: [id],
      truncated: false,
    };
    const body =
      ': ping\n\nevent: runs\ndata: ' + JSON.stringify(delta) + '\n\n';
    const events = [];
    for await (const event of readLiveStreamEvents(
      new Response(body, { headers }),
    ))
      events.push(event);
    expect(events).toEqual([delta]);
    expect(() =>
      parseLiveStreamEvent(JSON.stringify({ ...delta, type: 'unknown' })),
    ).toThrow(PatinaProtocolError);
    expect(() =>
      parseLiveStreamEvent(
        JSON.stringify({ ...delta, upserted: [{ ...run, state: 'paused' }] }),
      ),
    ).toThrow(PatinaProtocolError);
  });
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

it('scopes plan reads, separates both cursors and keeps task text out of operator history', async () => {
  const root = '019b0000-0000-7000-8000-000000000002';
  const baseUrl = 'https://router.example';
  const summary = {
    rootId: root,
    planId: id,
    ownerNodeId: root,
    visibleRunId: root,
    activeRevision: 2,
    state: 'open',
    createdAt: at,
    closedAt: null,
    startedStages: 0,
    abandonedStages: [],
  };
  const meta = {
    planId: id,
    revision: 2,
    baseRevision: 1,
    formatVersion: 1,
    digest: 'sha256:' + '1'.repeat(64),
    snapshotId: null,
    snapshotDigest: null,
    createdAt: at,
  };
  const revision = {
    summary: meta,
    stages: [
      {
        id: 'stage',
        tasks: [
          {
            id: 'read',
            agent: 'reader',
            task: 'private',
            target: { id, version: 4 },
          },
        ],
      },
    ],
  };
  const progress = {
    lineage: [root],
    attempts: [],
    capacity: [],
    reservedModelCalls: 2,
  };
  const page = { plans: [summary], nextAfter: null };
  const preview = {
    valid: false,
    revision: 2,
    compilerVersion: 1,
    issues: [],
    directInvocations: 1,
    nestedWorkflows: false,
    slots: [
      { slot: 'task_1_1', stage: 1, position: 1, agent: { id, version: 4 } },
    ],
    outputSchema: { type: 'array', minItems: 1, maxItems: 1, items: {} },
  };
  const previewPath = '/' + id + '/publication/preview';
  const publicPath = '/v1/executions/' + root + '/plans';
  const actor = createPatinaClient({
    baseUrl,
    apiKey: 'fixture',
    fetch: async (input, init) => {
      const request = new Request(input, init);
      expect(request.headers.get('patina-tenant')).toBe('tenant');
      expect(request.headers.get('patina-actor')).toBe('actor');
      const url = new URL(request.url);
      if (url.pathname === publicPath + previewPath) {
        expect(request.method).toBe('POST');
        expect(request.headers.has('idempotency-key')).toBe(false);
        expect(await request.json()).toEqual({ revision: 2 });
        return Response.json(preview);
      }
      if (url.pathname === publicPath) {
        expect(url.searchParams.get('after')).toBe(id);
        expect(url.searchParams.get('limit')).toBe('1');
        return Response.json(page);
      }
      if (url.pathname === publicPath + '/' + id)
        return Response.json({ summary, revision, progress });
      if (url.pathname === publicPath + '/' + id + '/revisions') {
        expect(url.searchParams.get('after')).toBe('1');
        return Response.json({ revisions: [meta], nextAfter: null });
      }
      expect(url.pathname).toBe(publicPath + '/' + id + '/revisions/2');
      return Response.json(revision);
    },
  }).forActor({ tenantId: 'tenant', actorId: 'actor' });
  expect(await actor.listExecutionPlans(root, { after: id, limit: 1 })).toEqual(
    page,
  );
  expect(await actor.previewPlanPublication(root, id, { revision: 2 })).toEqual(
    preview,
  );
  expect((await actor.getExecutionPlan(root, id)).revision).toEqual(revision);
  expect(
    (await actor.listPlanRevisions(root, id, { after: 1 })).revisions,
  ).toEqual([meta]);
  expect(await actor.getPlanRevision(root, id, 2)).toEqual(revision);
  const adminPath =
    '/admin/v1/applications/' + id + '/executions/' + root + '/plans';
  const step = {
    stageId: 'stage',
    stepId: 'read',
    agent: 'reader',
    change: 'changed',
  };
  const admin = createPatinaAdminClient({
    baseUrl,
    adminKey: 'fixture',
    fetch: async (input, init) => {
      const request = new Request(input, init);
      expect(request.headers.has('patina-actor')).toBe(false);
      const url = new URL(request.url);
      if (url.pathname === adminPath + previewPath) {
        expect(request.method).toBe('POST');
        expect(await request.json()).toEqual({ revision: 2 });
        return Response.json({
          ...preview,
          previewToken: 'private',
          task: 'private',
        });
      }
      if (url.pathname === adminPath) return Response.json(page);
      expect(url.pathname).toBe(adminPath + '/' + id);
      return Response.json({
        summary,
        progress,
        history: [
          {
            summary: meta,
            steps: [{ ...step, task: 'private', credential: 'private' }],
            removed: [],
          },
        ],
      });
    },
  });
  expect(
    await admin.previewPlanPublication(id, root, id, { revision: 2 }),
  ).toEqual(preview);
  expect(await admin.listExecutionPlans(id, root)).toEqual(page);
  expect(
    (await admin.getExecutionPlan(id, root, id)).history[0]?.steps,
  ).toEqual([step]);
});

it('preserves the reviewed mapping, exact selectors and application preview token', async () => {
  const root = '019b0000-0000-7000-8000-000000000002';
  const slot = 'task_1_1';
  const mapping = {
    revision: 3,
    destination: {
      type: 'version' as const,
      entryId: id,
      expectedLatestVersion: 4,
    },
    templates: [
      {
        slot,
        parts: [
          { type: 'text' as const, text: 'Review ', applicationAuthored: true },
          { type: 'input' as const, name: 'document' },
        ],
      },
    ],
  };
  const outputSchema = { type: 'array', minItems: 1, maxItems: 1, items: {} };
  const agent = { id: root, version: 1 };
  const candidate = {
    valid: true,
    compilerVersion: 1,
    revision: 3,
    issues: [],
    directInvocations: 1,
    nestedWorkflows: false,
    outputSchema,
    slots: [{ slot, stage: 1, position: 1, agent }],
    destination: mapping.destination,
    schemaChange: {
      inputChanged: true,
      outputChanged: false,
      acknowledgmentRequired: true,
    },
    previewToken: 'opaque',
    definitionDigest: 'sha256:' + 'a'.repeat(64),
    resolved: {
      kind: 'workflow',
      definition: {
        formatVersion: 1,
        outputSchema,
        inputSchema: {
          type: 'object',
          properties: { document: { type: 'string', minLength: 1 } },
          required: ['document'],
          additionalProperties: false,
        },
        limits: { maxAttempts: 1, maxInvocations: 1, maxParallel: 1 },
        root: {
          kind: 'sequence',
          id: 'main',
          steps: [
            {
              kind: 'parallel',
              id: 'stage_1',
              branches: [
                {
                  kind: 'agent',
                  id: slot,
                  agent: { type: 'catalog', ...agent },
                  prompt: ['Review ', { kind: 'input', path: ['document'] }],
                  gateway: false,
                  onFailure: 'fail',
                },
              ],
            },
          ],
        },
      },
    },
  };
  const approved = {
    ...mapping,
    approval: {
      approved: true,
      previewToken: candidate.previewToken,
      acknowledgeSchemaChange: true,
    },
  };
  const receipt = {
    id,
    entryId: id,
    version: 5,
    previousVersion: 4,
    approvedDefinitionDigest: candidate.definitionDigest,
    compilerVersion: 1,
    mappingDigest: 'sha256:' + 'b'.repeat(64),
    publishedAt: at,
    approvedBy: 'application',
  };
  const version = {
    entryId: id,
    version: 5,
    publishedAt: at,
    publishedBy: 'application',
    digest: candidate.definitionDigest,
    body: candidate.resolved,
  };
  const path = '/executions/' + root + '/plans/' + id + '/publication';
  const actor = createPatinaClient({
    baseUrl: 'https://example.invalid',
    apiKey: 'fixture',
    fetch: async (input, init) => {
      const request = new Request(input, init);
      expect(request.headers.get('patina-actor')).toBe('actor');
      const url = new URL(request.url);
      if (url.pathname === '/v1' + path) {
        expect(request.method).toBe('POST');
        expect(request.headers.get('idempotency-key')).toBe('publish');
        expect(request.headers.get('patina-tenant')).toBe('tenant');
        expect(await request.json()).toEqual(approved);
        return Response.json({ version, receipt });
      }
      if (request.method === 'GET') {
        expect(url.pathname).toBe('/v1' + path + 's/' + id);
        return Response.json(receipt);
      }
      expect(await request.json()).toEqual(mapping);
      return Response.json(candidate);
    },
  }).forActor({ tenantId: 'tenant', actorId: 'actor' });
  expect(await actor.previewPlanPublication(root, id, mapping)).toEqual(
    candidate,
  );
  expect(
    await actor.publishPlan(root, id, approved, { idempotencyKey: 'publish' }),
  ).toEqual({ version, receipt });
  expect(await actor.getPlanPublication(root, id, id)).toEqual(receipt);
  const admin = createPatinaAdminClient({
    baseUrl: 'https://example.invalid',
    adminKey: 'fixture',
    fetch: async (input, init) => {
      const request = new Request(input, init);
      expect(new URL(request.url).pathname).toBe(
        '/admin/v1/applications/' + id + path + 's/' + id,
      );
      expect(request.headers.has('patina-actor')).toBe(false);
      return Response.json({ ...receipt, previewToken: 'private' });
    },
  });
  expect(await admin.getPlanPublication(id, root, id, id)).toEqual(receipt);
  expect(admin).not.toHaveProperty('publishPlan');
});

it('surfaces a monthly application budget refusal and the reset time', async () => {
  const actor = createPatinaClient({
    baseUrl: 'https://router.example',
    apiKey: 'fixture',
    fetch: async () =>
      Response.json(
        {
          code: 'application_budget_exhausted',
          message: 'Monthly budget reached.',
          requestId: id,
          resetsAt: at,
        },
        { status: 429, headers: { 'retry-after': '30' } },
      ),
  }).forActor({ tenantId: 'shop', actorId: 'reader' });
  const result = actor.submitRun(
    id,
    { input: { kind: 'text', text: 'Check' }, resourceLimits: { maxUsd: 0.1 } },
    { idempotencyKey: 'turn' },
  );
  await expect(result).rejects.toBeInstanceOf(
    PatinaApplicationBudgetExhaustedError,
  );
  await expect(result).rejects.toMatchObject({
    code: 'application_budget_exhausted',
    resetsAt: at,
    retryAfterSeconds: 30,
  });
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
