import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHmac, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

test('direct listing and signed reads enforce the same scope and empty arguments', async (t) => {
  const grant = {
    runId: randomUUID(),
    attemptId: randomUUID(),
    routerFence: 1,
    productFence: 1,
    grantGeneration: 1,
  };
  const router = createServer((_, res) => res.end(JSON.stringify(grant)));
  router.listen(0, '127.0.0.1');
  await once(router, 'listening');
  t.after(() => router.close());
  const token = randomUUID();
  const child = spawn(
    process.execPath,
    [fileURLToPath(new URL('./server.mjs', import.meta.url))],
    {
      env: {
        PORT: '0',
        PATINA_DISCOVERY_FIXTURE: 'direct',
        GATEWAY_TOKEN: token,
        ROUTER_APP_KEY: randomUUID(),
        ROUTER_API_URL: 'http://127.0.0.1:' + router.address().port,
      },
    },
  );
  t.after(() => child.kill());
  const [line] = await once(child.stdout, 'data', {
    signal: AbortSignal.timeout(5000),
  });
  const url = 'http://127.0.0.1:' + JSON.parse(line).listening + '/mcp';
  function rpc(method, meta, args = {}) {
    const body = JSON.stringify({
      jsonrpc: '2.0',
      id: 1,
      method,
      params: {
        name: 'records.get',
        arguments: args,
        _meta: { 'patina/gateway': meta },
      },
    });
    const signature = createHmac('sha256', token)
      .update('patina/gateway/fenced-v1\n')
      .update(body)
      .digest('hex');
    return fetch(url, {
      method: 'POST',
      body,
      headers: {
        authorization: 'Bearer ' + token,
        'x-patina-signature': signature,
      },
    });
  }
  const scope = {
    tenantId: 'synthetic',
    actorId: 'tester',
    applicationId: randomUUID(),
    sessionId: randomUUID(),
    registration: 2,
  };
  const list = await rpc('tools/list', { scope, confirmOnly: false });
  const { result } = await list.json();
  const digest = result._meta['patina/gateway'].catalogDigest;
  const { registration, ...subject } = scope;
  const meta = {
    ...subject,
    ...grant,
    ...result.tools[0]._meta['patina/gateway'],
    operationId: randomUUID(),
    registrationGeneration: registration,
    catalogDigest: digest,
    definitionDigest: digest,
  };
  assert.equal((await rpc('tools/call', meta)).status, 200);
  for (const key of [...Object.keys(subject), 'registration']) {
    const changed = key === 'registration' ? 3 : randomUUID();
    assert.equal(
      (await rpc('tools/list', { scope: { ...scope, [key]: changed } })).status,
      403,
    );
    assert.equal(
      (
        await rpc('tools/call', {
          ...meta,
          [key === 'registration' ? 'registrationGeneration' : key]: changed,
        })
      ).status,
      403,
    );
  }
  for (const args of [{ unexpected: true }, null, []])
    assert.equal((await rpc('tools/call', meta, args)).status, 400);
});
