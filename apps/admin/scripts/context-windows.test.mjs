import assert from 'node:assert/strict';
import test from 'node:test';
import {
  initialContextWindowDrafts,
  MAX_CONTEXT_WINDOW_TOKENS,
  MAX_PROVIDER_KEY_CONTEXT_WINDOWS,
  mergeContextWindows,
} from '../src/components/providers/context-windows.ts';

test('merging edited context windows keeps unshown and server-reported entries and removes emptied ones', () => {
  const existing = {
    'unlisted-model': 32_768,
    'now-reported': 16_384,
    'qwen4@gpu0': 65_536,
    'cleared-model': 8_192,
  };
  const models = [
    {
      id: 'now-reported',
      displayName: null,
      efforts: [],
      quota: null,
      capabilities: { contextWindow: 131_072 },
    },
    {
      id: 'qwen4@gpu0',
      displayName: null,
      efforts: [],
      quota: null,
      capabilities: { maxContextWindow: 262_144 },
    },
    {
      id: 'cleared-model',
      displayName: null,
      efforts: [],
      quota: null,
    },
    {
      id: 'new-model',
      displayName: null,
      efforts: [],
      quota: null,
      capabilities: { maxContextWindow: 131_072 },
    },
  ];

  const drafts = initialContextWindowDrafts(models, existing);
  assert.deepEqual(drafts, {
    'qwen4@gpu0': '65536',
    'cleared-model': '8192',
    'new-model': '',
  });

  const merged = mergeContextWindows(existing, {
    ...drafts,
    'qwen4@gpu0': '98304',
    'cleared-model': '   ',
    'new-model': '49152',
  });
  assert.deepEqual(merged, {
    ok: true,
    contextWindows: {
      'unlisted-model': 32_768,
      'now-reported': 16_384,
      'qwen4@gpu0': 98_304,
      'new-model': 49_152,
    },
  });
});

test('merging context windows rejects invalid numbers and maps over the entry cap', () => {
  const bad = mergeContextWindows(
    {},
    {
      zero: '0',
      negative: '-1024',
      decimal: '32.5',
      tooBig: String(MAX_CONTEXT_WINDOW_TOKENS + 1),
      ok: '32768',
    },
  );
  assert.deepEqual(bad, {
    ok: false,
    invalidModels: ['zero', 'negative', 'decimal', 'tooBig'],
    tooMany: false,
  });

  const existing = Object.fromEntries(
    Array.from({ length: MAX_PROVIDER_KEY_CONTEXT_WINDOWS }, (_, index) => [
      `model-${index}`,
      8_192,
    ]),
  );
  const overflow = mergeContextWindows(existing, { 'model-extra': '8192' });
  assert.deepEqual(overflow, {
    ok: false,
    invalidModels: [],
    tooMany: true,
  });
});
