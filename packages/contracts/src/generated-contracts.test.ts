import catalogVectors from '../../../crates/contracts/tests/fixtures/gateway-catalog.json' with { type: 'json' };
import { describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  zCreateProviderKeyRequestWritable,
  zProviderKey,
  zSetCredentialCapacityRequest,
  zUpdateApplicationRequest,
} from './admin.js';
import {
  encodeGatewayCatalog,
  gatewayCatalogDigest,
  zGatewayCatalogTool,
  zResourceLimits,
  zRunEvent,
  zRunMessageReceipt,
  zSessionFile,
  zSubmitRunRequest,
} from './v1.js';

const id = '019b0000-0000-7000-8000-000000000001';
const at = '2026-12-07T01:02:03.000Z';

describe('generated Rust contracts', () => {
  it('ties the receipt to message events and requires the applied step', () => {
    const receipt = { runId: id, messageId: id, sequence: 2, acceptedAt: at };
    expect(zRunMessageReceipt.parse(receipt)).toEqual(receipt);
    const queued = {
      v: 1,
      runId: id,
      messageId: id,
      sequence: 2,
      seq: 5,
      at,
      type: 'message.queued',
    };
    expect(zRunEvent.parse(queued)).toEqual(queued);
    const applied = { ...queued, type: 'message.applied', seq: 6 };
    expect(zRunEvent.safeParse(applied).success).toBe(false);
    expect(zRunEvent.parse({ ...applied, step: 4 })).toEqual({
      ...applied,
      step: 4,
    });
  });

  it('closes requests and validates fractional USD ceilings', () => {
    const valid = { input: { kind: 'text', text: 'hello' } };
    expect(zSubmitRunRequest.safeParse(valid).success).toBe(true);
    expect(
      zSubmitRunRequest.safeParse({ ...valid, limits: null }).success,
    ).toBe(false);
    expect(
      zSubmitRunRequest.safeParse({
        ...valid,
        input: { ...valid.input, extra: true },
      }).success,
    ).toBe(false);

    expect(zResourceLimits.parse({ maxUsd: 0.25 })).toEqual({ maxUsd: 0.25 });
    expect(zResourceLimits.safeParse({ maxUsd: 0 }).success).toBe(false);
  });

  it('leaves the MCP server count to the application and bounds the admin setting', () => {
    const mcpServers = Array.from({ length: 65 }, (_, index) => ({
      serverId: `019b0000-0000-7000-8000-${String(index).padStart(12, '0')}`,
      authMode: 'caller_bearer',
      bearer: { token: 'test-bearer' },
      tools: { mode: 'all' },
    }));
    const input = { kind: 'text', text: 'hello' };
    expect(zSubmitRunRequest.parse({ input, mcpServers }).mcpServers).toEqual(
      mcpServers,
    );
    expect(zSubmitRunRequest.safeParse({ input, mcpServers: [] }).success).toBe(
      false,
    );
    const limits = {
      maxActiveRuns: 4,
      maxActiveRunsPerTenant: null,
      runQuota: null,
    };
    for (const maxRunMcpServers of [0, 1, 32767, 32768]) {
      expect(
        zUpdateApplicationRequest.safeParse({
          limits: { ...limits, maxRunMcpServers },
        }).success,
      ).toBe(maxRunMcpServers === 1 || maxRunMcpServers === 32767);
    }
  });

  it('separates nullable response fields and discriminates events', () => {
    const file = {
      path: 'notes.txt',
      size: 3,
      sha256: 'a'.repeat(64),
      origin: 'application',
      runId: null,
      updatedAt: at,
    };
    expect(zSessionFile.parse({ ...file, futureKey: true })).toEqual(file);
    expect(zSessionFile.safeParse({ ...file, runId: undefined }).success).toBe(
      false,
    );
    expect(zRunEvent).toBeInstanceOf(z.ZodDiscriminatedUnion);
    const event = {
      v: 1,
      at,
      seq: 1,
      runId: id,
      type: 'run.cancelled',
      contextTrimmed: { turnsDropped: 1, toolResultsShortened: 0 },
    };
    expect(zRunEvent.parse({ ...event, futureKey: true })).toEqual(event);
  });

  it('preserves admin input direction, nullable capacity and gateway clearing', () => {
    expect(zUpdateApplicationRequest.parse({ toolGateway: null })).toEqual({
      toolGateway: null,
    });
    expect(zUpdateApplicationRequest.parse({})).toEqual({});
    expect(
      zSetCredentialCapacityRequest.safeParse({ maxConcurrent: null }).success,
    ).toBe(false);
    expect(
      zSetCredentialCapacityRequest.parse({
        maxConcurrent: null,
        sharedScopeId: null,
      }),
    ).toEqual({
      maxConcurrent: null,
      sharedScopeId: null,
    });
    const secret = 'x'.repeat(20);
    expect(
      zCreateProviderKeyRequestWritable.parse({
        name: 'fixture',
        provider: 'openai',
        secret,
      }).secret,
    ).toBe(secret);
    const provider = zProviderKey.parse({
      name: 'fixture',
      provider: 'openai',
      credentialRef: 'apikey:fixture',
      baseUrl: null,
      contextWindows: {},
      hint: 'xxxx',
      status: 'active',
      verifiedAt: null,
      checkedAt: null,
      checkRequested: false,
      lastUsedAt: null,
      models: [],
      createdAt: at,
      updatedAt: at,
      secret,
    });
    expect(provider).not.toHaveProperty('secret');
  });
});

it('matches the shared gateway catalog bytes and SHA-256 values', async () => {
  for (const vector of catalogVectors) {
    const tools = z.array(zGatewayCatalogTool).parse(vector.tools);
    expect(encodeGatewayCatalog(tools)).toBe(vector.canonical);
    await expect(gatewayCatalogDigest(tools)).resolves.toBe(vector.digest);
  }
});
