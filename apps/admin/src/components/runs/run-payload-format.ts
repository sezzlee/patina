import { m } from '@/paraglide/messages';
import { formatNumber } from '@/lib/format';

export function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes < 0) return m.common_unknown();
  if (bytes < 1_024) return `${formatNumber(Math.round(bytes))} B`;
  const kb = bytes / 1_024;
  if (kb < 1_024)
    return `${formatNumber(kb, { minimumFractionDigits: 1, maximumFractionDigits: 1 })} KB`;
  const mb = kb / 1_024;
  return `${formatNumber(mb, { minimumFractionDigits: 2, maximumFractionDigits: 2 })} MB`;
}

export function prettyJson(value: unknown): string {
  try {
    return JSON.stringify(value, null, 2);
  } catch {
    return String(value);
  }
}

export function tryParseStructuredJson(text: string): string | null {
  const trimmed = text.trim();
  if (!(
    (trimmed.startsWith('{') && trimmed.endsWith('}')) ||
    (trimmed.startsWith('[') && trimmed.endsWith(']'))
  )) {
    return null;
  }
  try {
    const parsed: unknown = JSON.parse(trimmed);
    if (typeof parsed === 'object' && parsed !== null) {
      return JSON.stringify(parsed, null, 2);
    }
    return null;
  } catch {
    return null;
  }
}

export function isWebUrl(value: string): boolean {
  try {
    const { protocol } = new URL(value);
    return protocol === 'https:' || protocol === 'http:';
  } catch {
    return false;
  }
}
