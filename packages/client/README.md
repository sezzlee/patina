# @sezzlee/patina-client

TypeScript client for [Patina](https://patina.sezzlee.app), an open-source (Apache-2.0) self-hosted AI agent execution service written in Rust by [Sezzlee](https://sezzlee.app).

It wraps Patina's `/v1` application API (`createPatinaClient`, `createWorkspaceAccountingClient`), SSE event streaming, workflow builders, and the `/admin/v1` operator API (`createPatinaAdminClient`), validating requests and responses with your copy of Zod 4.

## Install

```sh
npm install @sezzlee/patina-client @sezzlee/patina-contracts zod@^4
```

`zod` (`^4.0.0`) is a peer dependency. Keep `@sezzlee/patina-client` and `@sezzlee/patina-contracts` on the same version.

## Usage

Create the client on your backend with your application key, choose an available profile, open a session for a tenant and actor, and submit a run:

```ts
import { createPatinaClient } from '@sezzlee/patina-client';
import { isTerminalRunStatus } from '@sezzlee/patina-contracts/v1';

const apiKey = process.env.APP_KEY;
if (!apiKey) throw new Error('Set APP_KEY');

const client = createPatinaClient({
  baseUrl: 'https://<your-router-host>',
  apiKey,
});
const actor = client.forActor({ tenantId: 'demo', actorId: 'me' });

const profiles = await client.listProfiles();
const profile = profiles.find((item) => item.availability === 'available');
if (!profile) throw new Error('No available profile');

const session = await actor.createSession({
  agent: {
    type: 'inline',
    definition: {
      formatVersion: 1,
      profile: { id: profile.id, revision: profile.revision },
    },
  },
});

const reply = await actor.submitRun(
  session.id,
  { input: { kind: 'text', text: 'Say hello in one sentence.' } },
  { idempotencyKey: `greeting-${session.id}`, wait: 10 },
);

let run = 'runId' in reply ? await actor.getRun(reply.runId) : reply;
while (!isTerminalRunStatus(run.status)) {
  if (run.status === 'needs_attention') break;
  await new Promise((resolve) => setTimeout(resolve, 1000));
  run = await actor.getRun(run.id);
}

if (run.status === 'succeeded') {
  process.stdout.write(`${run.result.text}\n`);
}
```

Handle API and protocol failures with `PatinaApiError`, `PatinaAllowanceExhaustedError` and `PatinaProtocolError`. For operator endpoints, import `createPatinaAdminClient` from `@sezzlee/patina-client` or `@sezzlee/patina-client/admin`.

## Links

- [Documentation](https://patina.sezzlee.app/docs)
- [TypeScript client guide](https://patina.sezzlee.app/docs/guides/typescript)
- [API reference](https://patina.sezzlee.app/docs/reference/api)
- [Source repository](https://github.com/sezzlee/patina)

## License

Apache-2.0
