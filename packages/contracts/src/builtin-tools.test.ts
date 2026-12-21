import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import {
  builtinTool,
  builtinTools,
  isBuiltinToolName,
} from './builtin-tools.js';

describe('builtin tools', () => {
  it('match the list exported from Rust', () => {
    const snapshot: unknown = JSON.parse(
      readFileSync(new URL('./builtin-tools.json', import.meta.url), 'utf8'),
    );
    expect(builtinTools).toEqual(snapshot);
  });

  it('classify names', () => {
    expect(builtinTool('skill')).toMatchObject({
      declared: 'always',
      effect: 'none',
    });
    expect(builtinTool('call_tool')?.eventName).toBe('target');
    expect(isBuiltinToolName('mcp_orders_cancel_order')).toBe(false);
  });
});
