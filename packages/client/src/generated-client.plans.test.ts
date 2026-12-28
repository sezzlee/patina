import { expect, it } from 'vitest';
import { createPatinaAdminClient, createPatinaClient } from './index.js';
import fixture from './generated-client-fixture.json' with { type: 'json' };

const { id, at } = fixture;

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
