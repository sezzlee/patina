import {
  isTerminalRunEvent,
  isTerminalRunStatus,
  zSubmitRunRequest,
} from '@sezzlee/patina-contracts/v1';
import { describe, expect, it } from 'vitest';
import {
  PatinaApiError,
  PatinaProtocolError,
  computeSubmissionDigest,
  createPatinaAdminClient,
  createPatinaClient,
  readServerSentData,
} from './index.js';
import vectors from '../../../crates/contracts/tests/fixtures/submission-digest.json' with { type: 'json' };

const id = '019b0000-0000-7000-8000-000000000001';
const at = '2026-12-07T01:02:03.000Z';
const headers = { 'Content-Type': 'text/event-stream' };

function runResponse(status: string) {
  return {
    id,
    sessionId: id,
    status,
    ...(status === 'waiting'
      ? { waitReason: 'mcp_task', pendingInputs: [] }
      : {}),
    profileId: 'fixture',
    profileRevision: 1,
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

  it('streams queued and applied instructions without treating either as terminal', async () => {
    const base = { v: 1, runId: id, at, messageId: id, sequence: 1 };
    const frames = [
      { ...base, seq: 1, type: 'message.queued' },
      { ...base, seq: 2, type: 'message.applied', step: 3 },
      { v: 1, runId: id, at, seq: 3, type: 'run.cancelled' },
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

  it('uses the same actor-scoped input URL for questions and receipts', async () => {
    const request = {
      source: 'agent',
      question: { kind: 'text', question: 'Which city?' },
    };
    const detail = {
      inputId: id,
      runId: id,
      toolCallId: id,
      createdAt: at,
      expiresAt: at,
      state: 'open',
      source: 'agent',
      kind: 'text',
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
          value: 'Istanbul',
        });
        return Response.json(receipt);
      },
    }).forActor({ tenantId: 'tenant', actorId: 'actor' });
    await expect(actor.getRunInput(id, id)).resolves.toEqual(detail);
    await expect(
      actor.answerRunInput(id, id, { action: 'answer', value: 'Istanbul' }),
    ).resolves.toEqual(receipt);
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
          return Response.json({
            id,
            sessionId: id,
            status: 'cancelled',
            profileId: 'fixture',
            profileRevision: 1,
            usage: { inputTokens: null, outputTokens: null },
            createdAt: at,
            updatedAt: at,
          });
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

  it('skips unknown event types, advances the cursor, and delivers later known events', async () => {
    const first = {
      v: 1,
      runId: id,
      seq: 1,
      at,
      type: 'text.delta',
      partId: 'p',
      delta: 'hi',
    };
    const unknown = {
      v: 1,
      runId: id,
      seq: 2,
      at,
      type: 'future.event',
      detail: 'ignored',
    };
    const last = { v: 1, runId: id, seq: 3, at, type: 'run.cancelled' };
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
                'data: ' + JSON.stringify(last) + '\n\n',
              ],
        );
      },
    }).forActor({ tenantId: 'tenant', actorId: 'actor' });
    const events = [];
    for await (const event of actor.streamEvents(id)) events.push(event);
    expect(seen).toEqual(['?after=0', '?after=2']);
    expect(events).toEqual([first, last]);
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
