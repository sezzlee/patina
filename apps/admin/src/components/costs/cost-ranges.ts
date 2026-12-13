import { m } from '@/paraglide/messages';
import type { CostPeriod } from '@sezzlee/patina-contracts/admin';

export type CostPresetId =
  'today' | 'last_7_days' | 'this_month' | 'last_month';

export type CostRangePreset = {
  id: CostPresetId;
  label: string;
  from: string;
  to: string;
  period: CostPeriod;
};

const DAY_MS = 86_400_000;

function utcDateString(year: number, monthIndex: number, day: number): string {
  return new Date(Date.UTC(year, monthIndex, day)).toISOString().slice(0, 10);
}

export function buildUtcPresets(now = new Date()): CostRangePreset[] {
  const year = now.getUTCFullYear();
  const month = now.getUTCMonth();
  const day = now.getUTCDate();

  const today = utcDateString(year, month, day);
  const tomorrow = utcDateString(year, month, day + 1);
  const sixDaysAgo = utcDateString(year, month, day - 6);
  const thisMonthStart = utcDateString(year, month, 1);
  const nextMonthStart = utcDateString(year, month + 1, 1);
  const lastMonthStart = utcDateString(year, month - 1, 1);

  return [
    {
      id: 'today',
      label: m.costs_today(),
      from: today,
      to: tomorrow,
      period: 'day',
    },
    {
      id: 'last_7_days',
      label: m.costs_last_week(),
      from: sixDaysAgo,
      to: tomorrow,
      period: 'day',
    },
    {
      id: 'this_month',
      label: m.costs_month(),
      from: thisMonthStart,
      to: nextMonthStart,
      period: 'day',
    },
    {
      id: 'last_month',
      label: m.costs_previous_month(),
      from: lastMonthStart,
      to: thisMonthStart,
      period: 'day',
    },
  ];
}

export function matchingPresetId(
  from: string,
  to: string,
  presets: readonly CostRangePreset[],
): CostPresetId | undefined {
  return presets.find((preset) => preset.from === from && preset.to === to)?.id;
}

/**
 * Computes the immediately preceding UTC range of equal day length `[prevFrom, from)`.
 */
export function previousPeriodRange(
  from: string,
  to: string,
): { from: string; to: string; days: number } | null {
  const startMs = Date.parse(`${from}T00:00:00Z`);
  const endMs = Date.parse(`${to}T00:00:00Z`);
  if (
    !Number.isFinite(startMs) ||
    !Number.isFinite(endMs) ||
    endMs <= startMs
  ) {
    return null;
  }
  const days = Math.round((endMs - startMs) / DAY_MS);
  if (days <= 0) return null;
  const prevStart = new Date(startMs - days * DAY_MS);
  if (prevStart.getUTCFullYear() < 1) return null;
  return {
    from: prevStart.toISOString().slice(0, 10),
    to: from,
    days,
  };
}

/**
 * Generates inclusive UTC daily keys `[from, to)` when the span is <= maxDays.
 * Returns null if the range is wider or invalid.
 */
export function enumerateUtcDays(
  from: string,
  to: string,
  maxDays = 45,
): string[] | null {
  const startMs = Date.parse(`${from}T00:00:00Z`);
  const endMs = Date.parse(`${to}T00:00:00Z`);
  if (
    !Number.isFinite(startMs) ||
    !Number.isFinite(endMs) ||
    endMs <= startMs
  ) {
    return null;
  }
  const count = Math.round((endMs - startMs) / DAY_MS);
  if (count <= 0 || count > maxDays) return null;
  const days: string[] = [];
  for (let index = 0; index < count; index += 1) {
    days.push(new Date(startMs + index * DAY_MS).toISOString().slice(0, 10));
  }
  return days;
}
