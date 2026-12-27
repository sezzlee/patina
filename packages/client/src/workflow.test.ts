import { describe, expect, it } from 'vitest';
import {
  zAgentSelector,
  zWorkflowSelector,
  zWorkflowGatewayGrant,
  zWorkflowNode,
  zWorkflowTemplatePart,
  zWorkflowExpression,
  zCatalogDefinition,
  zCreateCatalogEntry,
  zValidateCatalogDefinition,
  type WorkflowComparison,
  type WorkflowNode,
  type WorkflowExpression,
} from '@sezzlee/patina-contracts/v1';
import * as b from './index.js';

const id = '019b0000-0000-7000-8000-000000000001';
const publication = {
  entryId: id,
  version: 3,
  digest: 'fixture',
  publishedAt: '2026-12-07T01:02:03.000Z',
  publishedBy: 'application',
};
const selector = { type: 'catalog', id, version: 3 };
const one = { kind: 'literal', value: 1 };
const options = {
  id: 'lookup',
  outputSchema: {},
  timeoutMs: 5000,
  maxOutputBytes: 4096,
};
const contract = {
  sourceId: 'records',
  name: 'Lookup',
  effect: 'read',
  inputSchema: { type: 'object' },
} as const;
const echo = { kind: 'value', id: 'echo', value: one };
const child = b.value('echo', b.literal(1));

describe('workflow builders', () => {
  it('requires a complete workflow target and a digest on the grant', () => {
    const grant = {
      mode: 'fenced-v1',
      productFence: 1,
      grantGeneration: 1,
      token: 'fixture-token-1234',
    };
    expect(zWorkflowGatewayGrant.safeParse(grant).success).toBe(false);
    expect(
      zWorkflowGatewayGrant.safeParse({
        ...grant,
        catalogDigest: 'a'.repeat(64),
      }).success,
    ).toBe(true);
    const step = b.gatewayTool(contract, b.input(), options);
    for (const field of ['sourceId', 'name', 'effect', 'inputSchema']) {
      expect(
        zWorkflowNode.safeParse({
          ...step,
          target: { ...step.target, [field]: undefined },
        }).success,
      ).toBe(false);
    }
  });
  const expressions: [WorkflowExpression, unknown][] = [
    [b.literal(1), one],
    [b.input('values', 0), { kind: 'input', path: ['values', 0] }],
    [b.item('url'), { kind: 'item', path: ['url'] }],
    [b.index(), { kind: 'index' }],
    [b.round(), { kind: 'round' }],
    [b.previous('a'), { kind: 'previous', path: ['a'] }],
    [b.ref(child), { kind: 'step', id: 'echo', path: [] }],
    [b.all(b.literal(1)), { kind: 'all', of: [one] }],
    [b.any(b.literal(1)), { kind: 'any', of: [one] }],
    [b.failure('path'), { kind: 'failure', path: ['path'] }],
    [b.stringConcat(b.literal(1)), { kind: 'string_concat', of: [one] }],
    [b.coalesce(b.literal(1)), { kind: 'coalesce', of: [one] }],
    [b.concat(b.literal(1)), { kind: 'concat', of: [one] }],
    [b.not(b.literal(1)), { kind: 'not', of: one }],
    [b.length(b.literal(1)), { kind: 'length', of: one }],
    [b.compact(b.literal(1)), { kind: 'compact', of: one }],
    [b.isNull(b.literal(1)), { kind: 'is_null', of: one }],
    [b.object({ n: b.literal(1) }), { kind: 'object', fields: { n: one } }],
    [b.array(b.literal(1)), { kind: 'array', items: [one] }],
  ];
  for (const [kind, build] of [
    ['add', b.add],
    ['subtract', b.subtract],
    ['multiply', b.multiply],
    ['divide', b.divide],
  ] as const)
    expressions.push([
      build(b.literal(1), b.literal(1)),
      { kind, left: one, right: one },
    ]);

  it('checks paths against the declared result and serializes plain steps', () => {
    const lookup = b.gatewayTool<{ rows?: { score: number }[] }>(
      contract,
      b.input(),
      {
        ...options,
        retry: {
          maxAttempts: 2,
          initialDelayMs: 50,
          backoffRate: 2,
          maxDelayMs: 1000,
        },
        catch: [
          {
            codes: ['invocation_failed'],
            // oxlint-disable-next-line unicorn/no-thenable -- The wire contract names this node "then".
            then: b.value('fallback', b.failure('message')),
          },
        ],
      },
    );
    expect(zWorkflowNode.parse(lookup)).toStrictEqual(lookup);
    const score = b.ref(lookup, 'rows', 0, 'score');
    expect(zWorkflowExpression.parse(score)).toStrictEqual({
      kind: 'step',
      id: 'lookup',
      path: ['rows', 0, 'score'],
    });
    const pair = b.parallel<[{ score: number }, { name: string }]>('pair', [
      lookup,
      child,
    ]);
    expect(b.ref(pair, 0, 'score')).toStrictEqual({
      kind: 'step',
      id: 'pair',
      path: [0, 'score'],
    });
    // @ts-expect-error only the second branch has a name
    b.ref(pair, 0, 'name');
    // @ts-expect-error the tuple has two branches
    b.ref(pair, 2);
    // @ts-expect-error unknown result field
    b.ref(lookup, 'row');
    // @ts-expect-error an array needs a numeric index
    b.ref(lookup, 'rows', 'score');
    // @ts-expect-error a scalar has no descendants
    b.ref(lookup, 'rows', 0, 'score', 'value');
  });
  const ops: WorkflowComparison[] = ['eq', 'ne', 'lt', 'lte', 'gt', 'gte'];
  for (const op of ops)
    expressions.push([
      b.compare(op, b.round(), b.literal(1)),
      { kind: 'compare', op, left: { kind: 'round' }, right: one },
    ]);
  it.each(expressions)('encodes expression %j', (actual, expected) => {
    expect(actual).toStrictEqual(expected);
    expect(zWorkflowExpression.parse(actual)).toStrictEqual(expected);
  });
  const target = { source: 'gateway', ...contract } satisfies ToolTarget;
  type ToolTarget = Extract<WorkflowNode, { kind: 'tool' }>['target'];
  const nodes: [WorkflowNode, unknown][] = [
    [child, echo],
    [b.sequence('s', [child]), { kind: 'sequence', id: 's', steps: [echo] }],
    [b.parallel('p', [child]), { kind: 'parallel', id: 'p', branches: [echo] }],
    [
      b.map({ id: 'm', items: b.input(), maxItems: 2, body: child }),
      {
        kind: 'map',
        id: 'm',
        items: { kind: 'input', path: [] },
        maxItems: 2,
        body: echo,
      },
    ],
    [
      b.repeat({ id: 'r', maxRounds: 2, body: child, until: b.literal(true) }),
      {
        kind: 'repeat',
        id: 'r',
        maxRounds: 2,
        body: echo,
        until: { kind: 'literal', value: true },
      },
    ],
    [
      b.ifElse({ id: 'i', condition: b.literal(true), whenTrue: child }),
      {
        kind: 'if',
        id: 'i',
        condition: { kind: 'literal', value: true },
        whenTrue: echo,
      },
    ],
    [
      b.agent({
        id: 'a',
        agent: { type: 'catalog', id, version: 3 },
        prompt: b.prompt`Read ${b.item('url')}`,
      }),
      {
        kind: 'agent',
        id: 'a',
        agent: selector,
        prompt: ['Read ', { kind: 'item', path: ['url'] }],
      },
    ],
    [
      b.tool({
        ...options,
        target: { ...target, effect: 'read' },
        arguments: b.input(),
      }),
      {
        kind: 'tool',
        ...options,
        target: { ...target, effect: 'read' },
        arguments: { kind: 'input', path: [] },
      },
    ],
    [
      b.gatewayTool(contract, b.input(), options),
      {
        kind: 'tool',
        ...options,
        target,
        arguments: { kind: 'input', path: [] },
      },
    ],
  ];
  it.each(nodes)('encodes node %j', (actual, expected) => {
    expect(actual).toStrictEqual(expected);
    expect(zWorkflowNode.parse(actual)).toStrictEqual(expected);
  });
  it('preserves prompt parts without empty strings', () => {
    const parts = b.prompt`${b.index()} ${b.item('url')}`;
    expect(parts).toStrictEqual([
      { kind: 'index' },
      ' ',
      { kind: 'item', path: ['url'] },
    ]);
    expect(parts.map((part) => zWorkflowTemplatePart.parse(part))).toEqual(
      parts,
    );
  });
  it('selects the published agent version', () => {
    const result = b.agentSelector({
      ...publication,
      body: {
        kind: 'agent',
        definition: {
          formatVersion: 1,
          profile: { id: 'worker', revision: 1 },
        },
      },
    });
    expect(result).toEqual(selector);
    expect(zAgentSelector.parse(result)).toEqual(selector);
  });
  it('builds, validates, publishes and selects an exact workflow version', async () => {
    const body = b.workflow({
      inputSchema: {},
      outputSchema: {},
      root: b.gatewayTool(contract, b.input(), options),
    });
    const expected = {
      kind: 'workflow',
      definition: {
        formatVersion: 1,
        inputSchema: {},
        outputSchema: {},
        root: {
          kind: 'tool',
          ...options,
          target,
          arguments: { kind: 'input', path: [] },
        },
      },
    };
    expect(body).toStrictEqual(expected);
    expect(zCatalogDefinition.parse(body)).toEqual(expected);
    const resolved = {
      ...expected,
      definition: {
        ...expected.definition,
        root: {
          ...expected.definition.root,
          target: {
            ...target,
            schemaDigest: 'sha256:fixture',
          },
        },
      },
    };
    const paths: string[] = [];
    const client = b.createPatinaClient({
      baseUrl: 'https://router.example',
      apiKey: 'test',
      fetch: async (input, init) => {
        const req = new Request(input, init);
        const path = new URL(req.url).pathname;
        paths.push(path);
        expect(req.method).toBe('POST');
        if (path === '/v1/catalog/validate') {
          expect(req.headers.has('idempotency-key')).toBe(false);
          expect(zValidateCatalogDefinition.parse(await req.json())).toEqual({
            body: expected,
          });
          return Response.json({ valid: true, issues: [], resolved });
        }
        expect(req.headers.get('idempotency-key')).toBe('publish-1');
        expect(zCreateCatalogEntry.parse(await req.json())).toEqual({
          name: 'lookup',
          displayName: 'Lookup',
          body: resolved,
        });
        return Response.json({ ...publication, body: resolved });
      },
    });
    const report = await client.validateCatalogDefinition({ body });
    if (!report.valid || !report.resolved) throw new Error('invalid fixture');
    const result = await client.createCatalogEntry(
      { name: 'lookup', displayName: 'Lookup', body: report.resolved },
      { idempotencyKey: 'publish-1' },
    );
    expect(paths).toEqual(['/v1/catalog/validate', '/v1/catalog']);
    expect(b.workflowSelector(result)).toEqual(selector);
    expect(zWorkflowSelector.parse(b.workflowSelector(result))).toEqual(
      selector,
    );
    expect(() => b.agentSelector(result)).toThrow(TypeError);
  });
});
