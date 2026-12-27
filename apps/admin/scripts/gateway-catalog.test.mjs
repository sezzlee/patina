import assert from 'node:assert/strict';
import test from 'node:test';
import { catalogUpdate } from '../src/components/application/catalog-update.ts';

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
