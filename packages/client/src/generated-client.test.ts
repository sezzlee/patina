import {
  zSubmitRunRequest,
  zAnswerRunInputRequest,
  type QuestionAnswer,
} from '@sezzlee/patina-contracts/v1';
import { describe, expect, it } from 'vitest';
import {
  PatinaApplicationBudgetExhaustedError,
  computeSubmissionDigest,
  createPatinaClient,
} from './index.js';
import vectors from '../../../crates/contracts/tests/fixtures/submission-digest.json' with { type: 'json' };
import fixture from './generated-client-fixture.json' with { type: 'json' };

const { id, at } = fixture;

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
});

it('accepts URL answers with omitted or null content', () => {
  for (const answer of [
    { action: 'accept' },
    { action: 'accept', content: null },
  ])
    expect(zAnswerRunInputRequest.parse(answer)).toEqual(answer);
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
