import { m } from '@/paraglide/messages';
import { getLocale, type Locale } from '@/paraglide/runtime';

export function formatNumber(
  value: number,
  options?: Intl.NumberFormatOptions,
): string {
  return value.toLocaleString(getLocale(), options);
}

export function formatPercent(value: number, digits = 0): string {
  return formatNumber(value / 100, {
    style: 'percent',
    minimumFractionDigits: digits,
    maximumFractionDigits: digits,
  });
}

export function compareLabels(left: string, right: string): number {
  return left.localeCompare(right, getLocale());
}

function timestampFormatter(timeStyle: 'short' | 'medium') {
  const formatters: Partial<Record<Locale, Intl.DateTimeFormat>> = {};
  return (timestamp: string) => {
    const locale = getLocale();
    const formatter = (formatters[locale] ??= new Intl.DateTimeFormat(locale, {
      dateStyle: 'medium',
      timeStyle,
      timeZone: 'Europe/Istanbul',
    }));
    return formatter.format(new Date(timestamp));
  };
}

export const formatTimestamp = timestampFormatter('short');
export const formatTimestampWithSeconds = timestampFormatter('medium');

export function formatRelativeTime(timestamp: string, nowMs: number): string {
  const diffMs = nowMs - new Date(timestamp).getTime();
  if (!Number.isFinite(diffMs)) return formatTimestamp(timestamp);
  const absSeconds = Math.floor(Math.abs(diffMs) / 1_000);
  const relative = new Intl.RelativeTimeFormat(getLocale(), {
    style: 'short',
    numeric: absSeconds < 5 ? 'auto' : 'always',
  });
  if (absSeconds < 5) return relative.format(0, 'second');
  const direction = diffMs >= 0 ? -1 : 1;
  if (absSeconds < 60) return relative.format(direction * absSeconds, 'second');
  const minutes = Math.floor(absSeconds / 60);
  if (minutes < 60) return relative.format(direction * minutes, 'minute');
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return relative.format(direction * hours, 'hour');
  const days = Math.floor(hours / 24);
  if (days < 30) return relative.format(direction * days, 'day');
  const months = Math.floor(days / 30);
  if (months < 12) return relative.format(direction * months, 'month');
  return relative.format(direction * Math.floor(days / 365), 'year');
}

function unitLabel(
  value: number,
  unit: string,
  unitDisplay: 'long' | 'short' = 'short',
): string {
  return formatNumber(value, { style: 'unit', unit, unitDisplay });
}

function unitPair(
  value: number,
  unit: string,
  rest: number,
  restUnit: string,
): string {
  const first = unitLabel(value, unit);
  return rest === 0 ? first : `${first} ${unitLabel(rest, restUnit)}`;
}

export function formatElapsedMs(durationMs: number): string {
  if (!Number.isFinite(durationMs) || durationMs < 0) return '—';
  if (durationMs < 1_000)
    return unitLabel(Math.round(durationMs), 'millisecond');
  const totalSeconds = Math.floor(durationMs / 1_000);
  if (totalSeconds < 60) {
    return unitLabel(
      totalSeconds < 10 ? Math.floor(durationMs / 100) / 10 : totalSeconds,
      'second',
    );
  }
  const minutes = Math.floor(totalSeconds / 60);
  if (minutes < 60)
    return unitPair(minutes, 'minute', totalSeconds % 60, 'second');
  return unitPair(Math.floor(minutes / 60), 'hour', minutes % 60, 'minute');
}

// null means the provider did not report the figure; it is not a zero.
export function formatTokens(tokens: number | null): string {
  return tokens === null ? m.common_unknown() : formatNumber(tokens);
}

export function formatDuration(totalSeconds: number): string {
  if (totalSeconds % 86_400 === 0) {
    return unitLabel(totalSeconds / 86_400, 'day', 'long');
  }
  if (totalSeconds % 3_600 === 0) {
    return unitLabel(totalSeconds / 3_600, 'hour', 'long');
  }
  if (totalSeconds % 60 === 0) {
    return unitLabel(totalSeconds / 60, 'minute', 'long');
  }
  return unitLabel(totalSeconds, 'second', 'long');
}

export function formatCooldownRemaining(
  until: string,
  nowMs: number,
): string | undefined {
  const remainingMs = Date.parse(until) - nowMs;
  if (!Number.isFinite(remainingMs) || remainingMs <= 0) return undefined;
  if (remainingMs < 60_000)
    return unitLabel(Math.ceil(remainingMs / 1_000), 'second');
  return formatAgeSeconds(Math.ceil(remainingMs / 60_000) * 60);
}

export function formatAgeSeconds(totalSeconds: number): string {
  if (!Number.isFinite(totalSeconds) || totalSeconds < 0) return '—';
  if (totalSeconds < 60) return unitLabel(Math.floor(totalSeconds), 'second');
  const totalMinutes = Math.floor(totalSeconds / 60);
  if (totalMinutes < 60) return unitLabel(totalMinutes, 'minute');
  const hours = Math.floor(totalMinutes / 60);
  if (hours < 24) return unitPair(hours, 'hour', totalMinutes % 60, 'minute');
  return unitPair(Math.floor(hours / 24), 'day', hours % 24, 'hour');
}

export function shortId(id: string): string {
  return id.slice(0, 8);
}

export function parseUsdNumber(amount: string): number {
  const parsed = Number(amount);
  return Number.isFinite(parsed) ? parsed : 0;
}

export function formatUsd(value: number, maximumFractionDigits = 2): string {
  return formatNumber(value, {
    style: 'currency',
    currency: 'USD',
    minimumFractionDigits: Math.min(2, maximumFractionDigits),
    maximumFractionDigits,
  });
}

function usdLabel(
  amount: string,
  precisionThreshold: number,
  significantDigits: number,
): string {
  const value = parseUsdNumber(amount);
  const abs = Math.abs(value);
  if (abs === 0) return formatUsd(0);
  if (abs < 0.000_001)
    return `${value < 0 ? '-' : ''}<${formatUsd(0.000_001, 6)}`;
  if (abs < 0.01) {
    const leadingZeros = -Math.floor(Math.log10(abs)) - 1;
    return formatUsd(value, Math.min(8, leadingZeros + significantDigits));
  }
  return formatUsd(value, abs < precisionThreshold ? 4 : 2);
}

export function formatUsdPrecise(amount: string): string {
  return usdLabel(amount, 1, 2);
}

export function formatUsdTotal(amount: string): string {
  return usdLabel(amount, 0, 2);
}

export function formatUsdRate(amount: string): string {
  return usdLabel(amount, 10, 3);
}

export function isoToLocalInput(iso: string | undefined): string {
  if (iso === undefined) return '';
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return '';
  const pad = (value: number) => String(value).padStart(2, '0');
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

export function localInputToIso(localValue: string): string | undefined {
  const trimmed = localValue.trim();
  if (trimmed === '') return undefined;
  const date = new Date(trimmed);
  if (Number.isNaN(date.getTime())) return undefined;
  return date.toISOString();
}
