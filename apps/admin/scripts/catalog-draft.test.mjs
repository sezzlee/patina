import assert from 'node:assert/strict';
import test from 'node:test';
import {
  canPublishDraft,
  draftFromHistory,
  parseCatalogDraft,
} from '../src/components/application/catalog-draft.ts';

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
