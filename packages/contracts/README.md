# @sezzlee/patina-contracts

TypeScript types, Zod 4 validation schemas, and wire helpers for [Patina](https://patina.sezzlee.app), an open-source (Apache-2.0) self-hosted AI agent execution service written in Rust by [Sezzlee](https://sezzlee.app).

The types and schemas are generated from Patina's OpenAPI 3.1 specifications for both the `/v1` application API (`@sezzlee/patina-contracts/v1`) and the `/admin/v1` operator API (`@sezzlee/patina-contracts/admin`).

## Install

```sh
npm install @sezzlee/patina-contracts zod@^4
```

`zod` (`^4.0.0`) is a peer dependency. If you also use `@sezzlee/patina-client`, keep both packages on the same version.

## Usage

Validate wire payloads with the exported Zod schemas and check run lifecycle states with the terminal helpers:

```ts
import {
  isTerminalRunEvent,
  isTerminalRunStatus,
  runEventSchema,
  runSchema,
  type Run,
  type RunEvent,
} from '@sezzlee/patina-contracts/v1';

const run: Run = runSchema.parse(rawRunPayload);
if (isTerminalRunStatus(run.status)) {
  console.log(run.status);
}

const event: RunEvent = runEventSchema.parse(rawEventPayload);
if (isTerminalRunEvent(event)) {
  console.log(event.type);
}
```

Operator schemas and types are available under `@sezzlee/patina-contracts/admin`.

## Links

- [Documentation](https://patina.sezzlee.app/docs)
- [TypeScript client guide](https://patina.sezzlee.app/docs/guides/typescript)
- [API reference](https://patina.sezzlee.app/docs/reference/api)
- [TypeScript client (`@sezzlee/patina-client`)](https://www.npmjs.com/package/@sezzlee/patina-client)
- [Source repository](https://github.com/sezzlee/patina)

## License

Apache-2.0
