import assert from 'node:assert/strict';
import test from 'node:test';
import { settingsPatch } from '../src/components/application/settings-patch.ts';

test('saving other settings omits the credit limit and clearing it sends null', () => {
  const required = {
    maxActiveRuns: 4,
    maxActiveRunsPerTenant: null,
    runQuota: null,
  };
  const initial = {
    attentionTimeoutHours: 24,
    limits: {
      ...required,
      workflowCreditLimit: 500,
      maxRunMcpServers: 64,
      maxQueuedRunsPerTenant: 2,
    },
  };
  const edit = (change) =>
    settingsPatch(initial, {
      ...initial,
      limits: { ...initial.limits, ...change },
    });
  assert.deepEqual(edit({}), {});
  assert.deepEqual(
    settingsPatch(initial, { ...initial, attentionTimeoutHours: 12 }),
    { attentionTimeoutHours: 12 },
  );
  assert.deepEqual(edit({ weight: 3 }), { limits: { ...required, weight: 3 } });
  assert.deepEqual(edit({ maxRunMcpServers: 9 }), {
    limits: { ...required, maxRunMcpServers: 9 },
  });
  assert.deepEqual(edit({ workflowCreditLimit: null }), {
    limits: { ...required, workflowCreditLimit: null },
  });
  assert.deepEqual(edit({ workflowCreditLimit: 100 }), {
    limits: { ...required, workflowCreditLimit: 100 },
  });
});

test('changing a root limit sends the root defaults and nothing else', () => {
  const initial = {
    limits: {},
    rootDefaults: { maxTasks: 64, maxMessages: 256 },
  };
  const raised = {
    ...initial,
    rootDefaults: { ...initial.rootDefaults, maxTasks: 128 },
  };
  assert.deepEqual(settingsPatch(initial, raised), {
    rootDefaults: { maxTasks: 128, maxMessages: 256 },
  });
  assert.deepEqual(
    settingsPatch(initial, {
      ...initial,
      rootDefaults: { ...initial.rootDefaults },
    }),
    {},
  );
});
