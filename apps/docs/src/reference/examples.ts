import type {
  Document,
  OperationItem,
  OperationObject,
} from 'fumadocs-openapi';
import type { Language } from '../lib/i18n.ts';
import { baseUrl } from './operations.ts';

export const parameters: Record<string, string | number | boolean> = {
  'Patina-Tenant': 'acme',
  'Patina-Actor': 'user-42',
  'Idempotency-Key': '0f9c4b1e-6d0a-4c47-9a53-2f8f0d3b7c11',
  'Last-Event-ID': 12,
  share_id: '01941f12-3740-73e2-9b9e-948cd49674fa',
  session_id: '01941f12-3740-73e2-9b9e-948cd49674e1',
  receipt_id: '01941f12-4c21-7a0e-9d3b-5e8f1a2c6d46',
  plan_id: '01941f12-4c21-7a0e-9d3b-5e8f1a2c6d45',
  revision: 1,
  root_id: '01941f12-3f10-7f6a-8912-85c88231982a',
  experimentVariantId: 'baseline-a',
  nodeId: '01941f12-4c21-7a0e-9d3b-5e8f1a2c6d40',
  run_id: '01941f12-3f10-7f6a-8912-85c88231982a',
  id: '01941f13-0a5c-7d41-b2e7-6c1f0e9a4b27',
  input_id: '01941f12-52e2-7bd2-82fb-e7a7588a326f',
  connection_id: '01941f10-04ef-754c-9e2c-8ba0784886a1',
  server_id: '01941f0c-01ce-7b93-a3bd-bc32fc406b5d',
  skill_id: '01941f0d-08bb-7d0f-a775-c3e6610fcd05',
  tenant_id: 'acme',
  tool_name: 'search_reports',
  connectionId: '01941f10-04ef-754c-9e2c-8ba0784886a1',
  path: 'quarterly-report.txt',
  after: 12,
  kind: 'agent',
  version: 1,
  includeReceipt: true,
  wait: 15,

  cursor: 'c2V0dGxlbWVudC1wYWdlLTIwMjY',
  limit: 25,
  makeDefault: false,
};

const profileId = 'report-assistant';
const attemptId = '01941f12-40ab-79a3-b335-68ff132863aa';

export function addSchemaExamples(document: Document) {
  const schemas = document.components?.schemas;
  if (!schemas) return;
  const values = {
    ProfileId: profileId,
    RunId: parameters.run_id,
    SessionId: parameters.session_id,
    SessionFilePath: parameters.path,
    UsdAmount: '0.015',
  };
  for (const [name, value] of Object.entries(values)) {
    const schema = schemas[name];
    if (schema && typeof schema === 'object')
      Object.assign(schema, { examples: [value] });
  }
  const fields = {
    SessionResponse: {
      actorId: parameters['Patina-Actor'],
      tenantId: parameters['Patina-Tenant'],
    },
    SessionFile: {
      sha256:
        'd612dc6c35b541ab36ca370bf7957cd2819fed630871e6326f217e873e292b25',
      size: 4096,
    },
    ObservationSource: { adapterId: 'reports', protocolRevision: 'v1' },
    RunUsage: { costUsd: '0.015' },
    ErrorResponse: { message: 'Invalid request.' },
  };
  for (const [name, properties] of Object.entries(fields)) {
    const schema = schemas[name];
    if (!schema || typeof schema !== 'object') continue;
    for (const part of schema.allOf ?? [schema]) {
      if (typeof part !== 'object' || !('properties' in part)) continue;
      for (const [key, value] of Object.entries(properties)) {
        const field = part.properties?.[key];
        if (field && typeof field === 'object')
          Object.assign(field, { examples: [value] });
      }
    }
  }
}

const agent = {
  type: 'inline',
  definition: { formatVersion: 1, profile: { id: profileId, revision: 1 } },
};
const body = { kind: 'agent', definition: agent.definition };
export const bodies: Record<string, object> = {
  createTeam: {
    members: [
      { name: 'lead', agent, send: true, wake: true, assign: true },
      { name: 'research', agent, send: true, wake: false, assign: false },
    ],
    limits: {
      maxMessages: 8,
      maxTasks: 4,
      maxParallel: 2,
      maxTurns: 24,
      durationMs: 120000,
    },
  },
  publishTeamShare: { sessionId: parameters.session_id, path: parameters.path },
  createSession: { agent },
  previewPlanPublication: { revision: 1 },
  publishPlan: {
    revision: 1,
    destination: { type: 'create', name: 'review', displayName: 'Review' },
    templates: [
      { slot: 'task_1_1', parts: [{ type: 'input', name: 'document' }] },
    ],
    approval: { approved: true, previewToken: '<previewToken>' },
  },
  validateCatalogDefinition: { body },
  createCatalogEntry: {
    name: 'report-assistant',
    displayName: 'Report assistant',
    body,
  },
  publishCatalogVersion: { body, expectedLatestVersion: 1 },
  rollbackCatalogWorkflow: {
    sourceVersion: 1,
    expectedLatestVersion: 2,
    expectedSourceDigest:
      'sha256:b30105e1a5225f029d1141222ea7ca8d7832183a12406c4f2fb9d1170e17e7db',
  },
  sendRunMessage: { text: 'Compare the totals by month.' },
  submitRun: {
    input: {
      kind: 'text',
      text: 'Summarize the attached quarterly report in three bullet points.',
    },
  },
  submitWorkflow: {
    definition: {
      type: 'inline',
      definition: {
        formatVersion: 1,
        inputSchema: { type: 'object' },
        outputSchema: {},
        root: {
          kind: 'sequence',
          id: 'compare-quotes',
          steps: [
            {
              kind: 'map',
              id: 'review',
              items: { kind: 'input', path: ['quotes'] },
              maxItems: 10,
              body: {
                kind: 'agent',
                id: 'review-quote',
                agent,
                prompt: [
                  'Find the total price and shipping cost in ',
                  { kind: 'item', path: ['file'] },
                ],
              },
            },
            {
              kind: 'agent',
              id: 'table',
              agent,
              prompt: [
                'Compare these quotes in one table: ',
                { kind: 'step', id: 'review', path: [] },
              ],
            },
          ],
        },
      },
    },
    input: {
      quotes: [
        { file: 'quote-a.pdf' },
        { file: 'quote-b.pdf' },
        { file: 'quote-c.pdf' },
      ],
    },
    limits: { maxInvocations: 10, maxParallel: 3 },
    deadlineAt: '2026-12-31T18:00:00Z',
  },
  answerRunInput: { action: 'answer', value: 'Istanbul' },
  resumeRun: { extraModelCalls: 10 },
  resumeExecution: { extraUsd: 0.5 },
  confirmMcpConnection: { confirmation: '$MCP_CONFIRMATION' },
  connectMcpServer: { returnUri: 'https://<application-host>/mcp/return' },
  setMcpToolPermission: { permission: 'ask' },
  rotateWorkflowGatewayGrant: {
    expected: { registration: 1, productFence: 1, grantGeneration: 1 },
    productFence: 2,
    token: '$NEW_GATEWAY_TOKEN',
  },
  rotateGatewayGrant: {
    expected: {
      attemptId,
      routerFence: 1,
      productFence: 1,
      grantGeneration: 1,
    },
    productFence: 2,
    token: '$NEW_GATEWAY_TOKEN',
  },
  reconcileRunSubmission: {
    digest: {
      version: 'limit-aware-v1',
      value: 'e6b31a9c4f6387db4fe49dad0a30ec917f1d88f6774fe8dfe7bb6a881c6cf404',
    },
  },
  importSkill: { source: 'acme/reporting' },
  importSkillLock: { lock: { skills: {} } },
  setSkillDefault: { version: 2 },
  syncSkill: {},
  reportUsage: {
    service: 'reports',
    quantity: 3,
    unit: 'page',
    costUsd: '0.015',
  },
};

function quote(value: string) {
  return `'${value.replaceAll("'", "'\\''")}'`;
}

export function examples(
  item: OperationItem,
  operation: OperationObject,
  lang: Language,
) {
  const id = operation.operationId;
  if (!id) throw new Error(`Missing operationId: ${item.path}`);
  let path = item.path;
  const query = new URLSearchParams();
  const headers: Record<string, string> = {};
  if (operation.security?.length) headers.Authorization = 'Bearer $PATINA_KEY';
  for (const parameter of operation.parameters ?? []) {
    if ('$ref' in parameter)
      throw new Error(`Unresolved parameter: ${parameter.$ref}`);
    const { name } = parameter;
    if (!name) throw new Error(`Unnamed parameter: ${id}`);
    const value = parameters[name];
    if (value === undefined)
      throw new Error(`Missing example for ${id}: ${name}`);
    if (parameter.in === 'path')
      path = path.replace(`{${name}}`, encodeURIComponent(value));
    if (parameter.in === 'header') headers[name] = String(value);
    if (parameter.in === 'query' && parameter.required)
      query.set(name, String(value));
  }
  const url = baseUrl[lang] + path + (query.size ? `?${query}` : '');
  const method = item.method.toUpperCase();
  const command = [`curl -X ${method} ${quote(url)}`];
  const options = [`method: "${method}"`];
  const request = operation.requestBody;
  const media =
    request && 'content' in request
      ? Object.keys(request.content)[0]
      : undefined;
  if (media) headers['Content-Type'] = media;
  for (const [name, value] of Object.entries(headers)) {
    command.push(
      `-H ${name === 'Authorization' ? `"${name}: ${value}"` : quote(`${name}: ${value}`)}`,
    );
  }
  if (Object.keys(headers).length)
    options.push(`headers: ${JSON.stringify(headers, null, 2)}`);
  const binary = media && media !== 'application/json';
  if (binary) {
    const file = id === 'uploadSkill' ? 'skill.zip' : parameters.path;
    command.push(`--data-binary @${file}`);
    options.push(`body: await readFile("${file}")`);
  } else if (media) {
    const json = JSON.stringify(bodies[id], null, 2);
    if (!json) throw new Error(`Missing request example for ${id}`);
    command.push(`-d ${quote(json)}`);
    options.push(`body: JSON.stringify(${json})`);
  }
  const curl = command.join(' \\\n  ');
  if (id === 'getWorkflowGatewayGrant' || id === 'rotateWorkflowGatewayGrant') {
    const read = `const actor = client.forActor({
  tenantId: "${parameters['Patina-Tenant']}",
  actorId: "${parameters['Patina-Actor']}",
});
const workflowId = "${parameters.id}";
const expected = await actor.getWorkflowGatewayGrant(workflowId);`;
    if (id === 'getWorkflowGatewayGrant') return { curl, typescript: read };
    return {
      curl,
      typescript: `${read}
const updated = await actor.rotateWorkflowGatewayGrant(workflowId, {
  expected,
  productFence: expected.productFence,
  token: newToken,
});`,
    };
  }
  if (id === 'getGatewayGrant' || id === 'rotateGatewayGrant') {
    const read = `const actor = client.forActor({
  tenantId: "${parameters['Patina-Tenant']}",
  actorId: "${parameters['Patina-Actor']}",
});
const runId = "${parameters.run_id}";
const grant = await actor.getGatewayGrant(runId);`;
    if (id === 'getGatewayGrant') return { curl, typescript: read };
    return {
      curl,
      typescript: `${read}
const { attemptId, routerFence, productFence, grantGeneration } = grant;
const updated = await actor.rotateGatewayGrant(runId, {
  expected: { attemptId, routerFence, productFence, grantGeneration },
  productFence: newProductFence,
  token: newToken,
});`,
    };
  }
  return {
    curl,
    typescript: [
      ...(binary ? ['import { readFile } from "node:fs/promises";', ''] : []),
      `const response: Response = await fetch(`,
      `  ${JSON.stringify(url)},`,
      `  {`,
      `    ${options.join(',\n').replaceAll('\n', '\n    ')}`,
      '  }',
      ');',
    ].join('\n'),
  };
}
