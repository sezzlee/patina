import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHmac, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

async function fixture(t, mode) {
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
        PATINA_DISCOVERY_FIXTURE: mode,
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
  function rpc(method, meta, args = {}, name = 'records.get') {
    const body = JSON.stringify({
      jsonrpc: '2.0',
      id: 1,
      method,
      params: {
        name,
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
    definitionDigest:
      'a173d2b3614eac5baa3d9d7c8170b6be80aaa179a286a95368e80f32692bc4b2',
  };
  return { rpc, scope, subject, meta, result };
}

test('direct listing and signed reads enforce the same scope and empty arguments', async (t) => {
  const { rpc, scope, subject, meta } = await fixture(t, 'direct');
  assert.equal(meta.catalogDigest, meta.definitionDigest);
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

test('changing fixture replaces one read after the first call', async (t) => {
  const { rpc, scope, meta, result } = await fixture(t, 'changing');
  assert.deepEqual(
    result.tools.map((tool) => tool.name),
    ['records.get', 'records.previous'],
  );
  assert.equal(
    meta.catalogDigest,
    '25411e0afb2aaea42ce7ee58e6134ea112b9f5a942c2312126b9b9ea579d9691',
  );
  assert.equal((await rpc('tools/call', meta)).status, 200);
  const current =
    '6c53fdc84b8bc104073edbe251a7911986750d697985fedcf10886aa5e1b5983';
  for (const confirmOnly of [true, false]) {
    const response = await rpc('tools/list', { scope, confirmOnly });
    const { result } = await response.json();
    assert.deepEqual(result._meta['patina/gateway'], {
      confirmed: confirmOnly,
      catalogDigest: current,
    });
    assert.deepEqual(
      result.tools.map((tool) => tool.name),
      confirmOnly ? [] : ['records.get', 'records.recent'],
    );
  }
  assert.equal((await rpc('tools/call', meta)).status, 403);
  const refreshed = { ...meta, catalogDigest: current };
  const removed = {
    ...refreshed,
    definitionDigest:
      'cc85a0239d4e1f476d1b8759fc212a4693cbd0898b1463c3eb709bc1c908cfe2',
  };
  assert.equal(
    (await rpc('tools/call', removed, {}, 'records.previous')).status,
    403,
  );
  assert.equal((await rpc('tools/call', refreshed)).status, 200);
});
