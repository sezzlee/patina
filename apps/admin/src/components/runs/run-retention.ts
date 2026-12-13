import { m } from '@/paraglide/messages';
import { formatNumber } from '@/lib/format';

export type RetentionSummary = {
  kind: 'not_retained';
  label: string;
  details: Array<{ label: string; value: string }>;
};

const SIZE_FIELD_LABELS: Record<string, string> = {
  get bytes() {
    return m.retention_size();
  },
  get sizeBytes() {
    return m.retention_size();
  },
  get textBytes() {
    return m.retention_text();
  },
  get outputBytes() {
    return m.retention_output();
  },
  get inputBytes() {
    return m.retention_input();
  },
  get resultBytes() {
    return m.retention_result();
  },
  get systemBytes() {
    return m.retention_system();
  },
  get developerBytes() {
    return m.retention_developer();
  },
  get instructionsBytes() {
    return m.retention_instructions();
  },
  get textLength() {
    return m.retention_length();
  },
  get length() {
    return m.retention_total_length();
  },
  get chars() {
    return m.retention_char();
  },
  get imageCount() {
    return m.retention_images();
  },
  get imagesCount() {
    return m.retention_images();
  },
  get imagesBytes() {
    return m.retention_image();
  },
  get citationCount() {
    return m.retention_citations();
  },
};

const BYTE_KEYS = new Set([
  'bytes',
  'sizeBytes',
  'textBytes',
  'outputBytes',
  'inputBytes',
  'resultBytes',
  'systemBytes',
  'developerBytes',
  'instructionsBytes',
  'imagesBytes',
]);

export function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes < 0) return 'bilinmiyor';
  if (bytes < 1_024) return `${formatNumber(Math.round(bytes))} B`;
  const kb = bytes / 1_024;
  if (kb < 1_024)
    return `${formatNumber(kb, { minimumFractionDigits: 1, maximumFractionDigits: 1 })} KB`;
  const mb = kb / 1_024;
  return `${formatNumber(mb, { minimumFractionDigits: 2, maximumFractionDigits: 2 })} MB`;
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/**
 * Recognizes payloads whose content was withheld (e.g. `retention: "none"`
 * storing byte counts/metadata, or `[redacted]` markers in tool events).
 */
export function detectNotRetained(value: unknown): RetentionSummary | null {
  if (value === '[redacted]') {
    return {
      kind: 'not_retained',
      label: m.retention_missing(),
      details: [],
    };
  }
  if (!isPlainRecord(value)) return null;

  const explicitMarker =
    value.retained === false ||
    value.notRetained === true ||
    value.not_retained === true ||
    value.omitted === true ||
    value.redacted === true ||
    value.kind === 'not_retained' ||
    value.kind === 'unretained' ||
    value.kind === 'omitted' ||
    value.retention === 'none';

  const keys = Object.keys(value);
  const details: Array<{ label: string; value: string }> = [];
  let hasContentField = false;

  for (const key of keys) {
    const entry = value[key];
    if (
      (key === 'text' || key === 'system' || key === 'developer') &&
      typeof entry === 'string'
    ) {
      hasContentField = true;
    }
    const label = SIZE_FIELD_LABELS[key];
    if (label !== undefined && typeof entry === 'number') {
      details.push({
        label,
        value: BYTE_KEYS.has(key) ? formatBytes(entry) : formatNumber(entry),
      });
    }
  }

  if (explicitMarker) {
    return {
      kind: 'not_retained',
      label: m.retention_none(),
      details,
    };
  }

  if (
    !hasContentField &&
    details.length > 0 &&
    details.length >= keys.length - 1
  ) {
    return {
      kind: 'not_retained',
      label: m.retention_size_only(),
      details,
    };
  }

  return null;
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
