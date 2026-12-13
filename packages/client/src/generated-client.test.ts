import {
  isTerminalRunEvent,
  isTerminalRunStatus,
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
import type { SubmitRunInput } from './v1.js';

const id = '019b0000-0000-7000-8000-000000000001';
const at = '2026-12-07T01:02:03.000Z';
const headers = { 'Content-Type': 'text/event-stream' };

function runResponse(status: string) {
  return {
    id,
    sessionId: id,
    status,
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
  it('matches the Rust requested and effective submission digest vectors', async () => {
    const request: SubmitRunInput = {
      input: { kind: 'text', text: '☀' },
      instructions: { developer: 'Use Unicode' },
      outputSchema: {
        type: 'object',
        properties: {
          '10': {},
          '2': {},
          '\uE000': {},
          '𐀀': {},
          n: { const: [1e21, 1e-7, -0, 0.000001, Number('9007199254740993')] },
        },
      },
      limits: { maxSteps: 5, maxOutputTokens: 200 },
      toolGateway: {
        mode: 'fenced-v1',
        token: 'longfakevalue012345',
        productFence: 1,
        grantGeneration: 1,
      },
      weight: 2,
      model: 'gpt-5',
    };
    const profile = { profileId: 'sample', profileRevision: 1 };
    await expect(computeSubmissionDigest(request, profile)).resolves.toEqual({
      version: 'limit-aware-v1',
      value: 'd0cd8957a4bf1b95004717a3d658308c37b3dd16abae69db35513cd5dc7c7b14',
    });
    await expect(
      computeSubmissionDigest(request, profile, {
        deadlineMs: 1_000,
        maxOutputTokens: 128,
      }),
    ).resolves.toEqual({
      version: 'legacy-v1',
      value: '3dbb48e7ece609ec58a597edf360bc8442b6447ec3fe9152ca9e74630f6e6a63',
    });
  });

  it('matches the Rust digest vector for external MCP servers without the bearer', async () => {
    const request = (first: string, second: string): SubmitRunInput => ({
      input: { kind: 'text', text: 'hello' },
      mcpServers: [
        {
          serverId: '01a2b3c4-0000-7000-8000-000000000001',
          authMode: 'caller_bearer',
          bearer: { token: first, expiresAt: '2026-12-09T00:00:00Z' },
          tools: { mode: 'allowlist', tools: ['search', 'fetch'] },
        },
        {
          serverId: '01a2b3c4-0000-7000-8000-000000000002',
          authMode: 'caller_bearer',
          bearer: { token: second },
          tools: { mode: 'all' },
        },
      ],
    });
    const profile = { profileId: 'sample', profileRevision: 1 };
    const expected = {
      version: 'limit-aware-v1',
      value: '9560e8fa1d1ffde163745b966078851a358bad3f8d70d4a118b908611292ec81',
    };
    await expect(
      computeSubmissionDigest(
        request('first-bearer', 'second-bearer'),
        profile,
      ),
    ).resolves.toEqual(expected);
    await expect(
      computeSubmissionDigest(request('rotated', 'rotated'), profile),
    ).resolves.toEqual(expected);
    await expect(
      computeSubmissionDigest(
        request('first-bearer', 'second-bearer'),
        profile,
        { deadlineMs: 1_000, maxOutputTokens: 128 },
      ),
    ).resolves.toEqual({
      version: 'legacy-v1',
      value: '5abe340145234147cca06d5b74a57b55251d7a7d9f58287ae74b80999f75d596',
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

  it('treats waiting_mcp_task and unknown run statuses as non-terminal', async () => {
    expect(isTerminalRunStatus('waiting_mcp_task')).toBe(false);
    expect(isTerminalRunStatus('future_status')).toBe(false);
    expect(isTerminalRunEvent({ type: 'future.event' })).toBe(false);

    const last = { v: 1, runId: id, seq: 1, at, type: 'run.cancelled' };
    const statuses = ['waiting_mcp_task', 'future_status', 'cancelled'];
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
