import {
  isTerminalRunEvent,
  isTerminalRunStatus,
} from '@sezzlee/patina-contracts/v1';
import { describe, expect, it } from 'vitest';
import {
  PatinaProtocolError,
  perUserGatewayGrant,
  createPatinaClient,
  parseLiveStreamEvent,
  readLiveStreamEvents,
  readServerSentData,
} from './index.js';
import fixture from './generated-client-fixture.json' with { type: 'json' };

const { id, at } = fixture;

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
