import assert from 'node:assert/strict';
import test from 'node:test';
import {
  compatibleBaseUrlSchema,
  MAX_COMPATIBLE_BASE_URL_BYTES,
} from '../src/lib/compatible-base-url.ts';

test('compatibleBaseUrlSchema accepts plain http private addresses and trailing slashes', () => {
  for (const [input, expected] of [
    ['http://192.168.1.10:8080/v1', 'http://192.168.1.10:8080/v1'],
    ['  http://192.168.1.10:8080/v1/  ', 'http://192.168.1.10:8080/v1/'],
    ['http://10.0.0.5:8080', 'http://10.0.0.5:8080'],
    [
      'https://llm.example.com/proxy/v1///',
      'https://llm.example.com/proxy/v1///',
    ],
    ['http://192.168.1.10:8080/v1/@gpu0', 'http://192.168.1.10:8080/v1/@gpu0'],
  ]) {
    const parsed = compatibleBaseUrlSchema.safeParse(input);
    assert.equal(parsed.success, true, `expected ${input} to be accepted`);
    assert.equal(parsed.data, expected);
  }
});

test('compatibleBaseUrlSchema rejects userinfo, query, fragment, non-http schemes and oversized URLs', () => {
  const tooLong = `http://192.168.1.10:8080/${'a'.repeat(MAX_COMPATIBLE_BASE_URL_BYTES)}`;
  for (const invalid of [
    '',
    '   ',
    'not-a-url',
    'ftp://192.168.1.10:8080/v1',
    'ws://192.168.1.10:8080/v1',
    'file:///tmp/v1',
    'http://user@192.168.1.10:8080/v1',
    'http://user:pass@192.168.1.10:8080/v1',
    'http://:pass@192.168.1.10:8080/v1',
    'http://192.168.1.10:8080/v1?api_key=secret',
    'http://192.168.1.10:8080/v1?',
    'http://192.168.1.10:8080/v1#section',
    'http://192.168.1.10:8080/v1#',
    'http://192.168.1.10:8080/v1\n/extra',
    tooLong,
  ]) {
    const parsed = compatibleBaseUrlSchema.safeParse(invalid);
    assert.equal(
      parsed.success,
      false,
      `expected ${JSON.stringify(invalid)} to be rejected`,
    );
  }
});
