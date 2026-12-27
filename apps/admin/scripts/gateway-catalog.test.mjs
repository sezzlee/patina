import assert from 'node:assert/strict';
import test from 'node:test';
import {
  catalogEditor,
  catalogUpdate,
} from '../src/components/application/catalog-update.ts';

test('literal prefixes, exact denies and separate writes survive the policy form', () => {
  const form = new FormData();
  form.set('deny-exact', 'records.private');
  form.set('read-prefix', 'records.\r\nfiles.\n');
  form.set('write-exact', 'records.put');
  form.set('maxTools', '32');
  form.set('maxBytes', '50000');
  form.set('maxDiscoveryMs', '900');
  assert.deepEqual(catalogUpdate(form, true, 'old'), {
    expectedRevision: 'old',
    policy: {
      mode: 'perUser',
      rules: {
        deny: [{ exact: 'records.private' }],
        read: [{ prefix: 'records.' }, { prefix: 'files.' }],
        write: [{ exact: 'records.put' }],
        maxTools: 32,
        maxBytes: 50000,
        maxDiscoveryMs: 900,
      },
    },
  });
  assert.deepEqual(catalogUpdate(form, false, 'old'), {
    expectedRevision: 'old',
    policy: { mode: 'static' },
  });
});

test('mode toggles and remote changes preserve edits and the revision until reload', () => {
  const original = {
    revision: 'one',
    policy: { mode: 'perUser', rules: { maxTools: 40 } },
  };
  const latest = { revision: 'two', policy: { mode: 'static' } };
  const { current } = catalogEditor(original, null);
  const edited = {
    ...current,
    fields: { 'read-prefix': 'files.' },
    perUser: false,
  };
  const refreshed = catalogEditor(latest, edited);
  assert.equal(refreshed.conflict, true);
  const restored = catalogEditor(latest, {
    ...refreshed.current,
    perUser: true,
  });
  assert.equal(restored.current.base.revision, 'one');
  assert.equal(restored.current.base.policy.rules.maxTools, 40);
  assert.equal(restored.current.fields['read-prefix'], 'files.');
  const reset = catalogEditor(latest, null);
  assert.equal(reset.conflict, false);
  assert.equal(reset.current.base.revision, 'two');
  assert.deepEqual(reset.current.fields, {});
});
