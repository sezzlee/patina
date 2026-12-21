import assert from 'node:assert/strict';
import test from 'node:test';
import {
  canPublishDraft,
  draftFromHistory,
  parseCatalogDraft,
  rollbackFromHistory,
} from '../src/components/application/catalog-draft.ts';
import { catalogHistory, rollbackReceipt } from '../src/lib/catalog-history.ts';

test('rollback uses the reviewed version and digest without resubmitting a large integer', () => {
  const id = '019b0000-0000-7000-8000-000000000001';
  const entry = { id, kind: 'workflow', archivedAt: null, latestVersion: 2 };
  const digest = 'sha256:' + 'a'.repeat(64);
  const version = {
    entryId: id,
    version: 1,
    digest,
    publishedAt: '2026-12-01T00:00:00Z',
    publishedBy: 'application',
    body: {
      kind: 'workflow',
      definition: {
        formatVersion: 1,
        inputSchema: {},
        outputSchema: {},
        root: {
          kind: 'value',
          id: 'amount',
          value: { kind: 'literal', value: JSON.rawJSON('9007199254740993') },
        },
      },
    },
  };
  const [source] = catalogHistory.parse(
    JSON.stringify({ versions: [version] }),
  );
  assert.match(source.json, /9007199254740993/);
  assert.throws(() => parseCatalogDraft(source.json), /safe integer range/);
  const head = { version: 2 };
  const request = rollbackFromHistory(entry, head, source);
  assert.deepEqual(request, {
    sourceVersion: 1,
    expectedLatestVersion: 2,
    expectedSourceDigest: digest,
  });
  assert.equal(rollbackFromHistory(entry, { version: 3 }, source), undefined);
  assert.equal(
    rollbackFromHistory({ ...entry, latestVersion: 3 }, head, source),
    undefined,
  );
  assert.equal(
    rollbackFromHistory(entry, head, { ...source, version: 2 }),
    undefined,
  );
  assert.equal(
    rollbackFromHistory({ ...entry, kind: 'agent' }, head, source),
    undefined,
  );
  assert.equal(
    rollbackFromHistory({ ...entry, archivedAt: '2026-12-02' }, head, source),
    undefined,
  );
  assert.equal(
    rollbackFromHistory({ ...entry, id: 'other' }, head, source),
    undefined,
  );
  const receipt = {
    id,
    previousVersion: 2,
    rollbackSourceVersion: 1,
    approvedDefinitionDigest: digest,
  };
  assert.deepEqual(
    rollbackReceipt.parse(
      JSON.stringify({ version: { ...version, version: 3 }, receipt }),
    ),
    receipt,
  );
});

test('a history refresh cannot rebase an open draft against a newer head', () => {
  const one = { version: 1, json: '{"role":"one"}' };
  const two = { version: 2, json: '{"role":"two"}' };
  const entry = { latestVersion: 2 };
  const stale = draftFromHistory([one]);
  assert.equal(canPublishDraft(stale, [one], entry), false);
  assert.equal(canPublishDraft(stale, [two, one], entry), false);
  assert.equal(canPublishDraft(stale, [two, one], { latestVersion: 1 }), false);
  assert.deepEqual(stale, { json: one.json, expectedLatestVersion: 1 });
  const reloaded = draftFromHistory([two, one]);
  assert.equal(canPublishDraft(reloaded, [two, one], entry), true);
  assert.deepEqual(reloaded, { json: two.json, expectedLatestVersion: 2 });
  assert.deepEqual(draftFromHistory([two, one], one), {
    json: one.json,
    expectedLatestVersion: 2,
  });
});

test('republishing a workflow draft refuses integers that would be rounded', () => {
  const draft = draftFromHistory([
    { version: 1, json: '{"kind":"literal","value":9007199254740993}' },
  ]);
  assert.throws(() => parseCatalogDraft(draft.json), /safe integer range/);
  assert.deepEqual(
    parseCatalogDraft('{"kind":"literal","value":9007199254740991}'),
    {
      kind: 'literal',
      value: Number.MAX_SAFE_INTEGER,
    },
  );
});
