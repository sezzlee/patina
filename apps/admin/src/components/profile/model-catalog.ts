import { m } from '@/paraglide/messages';
import {
  zReasoningEffort,
  type AdminModel,
  type AdminModelPricing,
  type ReasoningEffort,
} from '@sezzlee/patina-contracts/admin';
import { formatNumber, formatUsd } from '@/lib/format';

export const REASONING_EFFORTS: readonly ReasoningEffort[] =
  zReasoningEffort.options;

const EFFORT_ORDER = new Map<ReasoningEffort, number>(
  REASONING_EFFORTS.map((effort, index) => [effort, index]),
);

const EFFORT_LABELS: Record<ReasoningEffort, string> = {
  get none() {
    return m.effort_off();
  },
  get minimal() {
    return m.effort_minimal();
  },
  get low() {
    return m.effort_low();
  },
  get medium() {
    return m.effort_medium();
  },
  get high() {
    return m.effort_high();
  },
  get xhigh() {
    return m.effort_extra_high();
  },
};

const LEGACY_EFFORT_LABELS: Record<string, string> = {
  get default() {
    return m.effort_default();
  },
  get max() {
    return m.effort_max();
  },
};

export function effortLabel(effort: string): string {
  const parsed = zReasoningEffort.safeParse(effort);
  if (parsed.success) {
    return EFFORT_LABELS[parsed.data];
  }
  return LEGACY_EFFORT_LABELS[effort] ?? effort;
}

export function sortReasoningEfforts(
  efforts: readonly ReasoningEffort[],
): ReasoningEffort[] {
  const unique = new Set<ReasoningEffort>(efforts);
  return [...unique].sort(
    (left, right) =>
      (EFFORT_ORDER.get(left) ?? Number.MAX_SAFE_INTEGER) -
      (EFFORT_ORDER.get(right) ?? Number.MAX_SAFE_INTEGER),
  );
}

export function parseReasoningEfforts(raw: unknown): ReasoningEffort[] {
  if (!Array.isArray(raw)) return [];
  const valid: ReasoningEffort[] = [];
  for (const item of raw) {
    const parsed = zReasoningEffort.safeParse(item);
    if (parsed.success) {
      valid.push(parsed.data);
    }
  }
  return sortReasoningEfforts(valid);
}

export function parseReasoningEffortsByModel(
  raw: unknown,
): Record<string, ReasoningEffort[]> {
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) {
    return {};
  }
  const result: Record<string, ReasoningEffort[]> = {};
  for (const [modelId, value] of Object.entries(raw)) {
    if (!Array.isArray(value)) continue;
    result[modelId] = parseReasoningEfforts(value);
  }
  return result;
}

export function selectedProfileModels(
  defaultModel: string,
  allowedModels: readonly string[],
): string[] {
  const result: string[] = [];
  const seen = new Set<string>();
  const trimmedDefault = defaultModel.trim();
  if (trimmedDefault !== '') {
    result.push(trimmedDefault);
    seen.add(trimmedDefault);
  }
  for (const raw of allowedModels) {
    const id = raw.trim();
    if (id === '' || seen.has(id)) continue;
    seen.add(id);
    result.push(id);
  }
  return result;
}

export interface MinMaxOutputCeiling {
  tokens: number;
  models: string[];
}

export function findMinMaxOutput(
  models: readonly string[],
  catalogById: ReadonlyMap<string, AdminModel>,
): MinMaxOutputCeiling | undefined {
  let minTokens: number | undefined;
  let limitingModels: string[] = [];

  for (const modelId of models) {
    const maxOutput = catalogById.get(modelId)?.maxOutputTokens;
    if (maxOutput === undefined || maxOutput <= 0) continue;
    if (minTokens === undefined || maxOutput < minTokens) {
      minTokens = maxOutput;
      limitingModels = [modelId];
    } else if (maxOutput === minTokens) {
      limitingModels.push(modelId);
    }
  }

  return minTokens === undefined
    ? undefined
    : { tokens: minTokens, models: limitingModels };
}

export interface UnsupportedEffortViolation {
  model: string;
  efforts: ReasoningEffort[];
  defaultEffort: string | undefined;
}

export function findUnsupportedEfforts(
  models: readonly string[],
  reasoningEffortsByModel: Readonly<Record<string, readonly ReasoningEffort[]>>,
  allowedReasoningEfforts: readonly ReasoningEffort[],
  catalogById: ReadonlyMap<string, AdminModel>,
  defaultEffort: unknown,
): UnsupportedEffortViolation[] {
  const violations: UnsupportedEffortViolation[] = [];
  for (const modelId of models) {
    const model = catalogById.get(modelId);
    if (!model) continue;
    const requested =
      reasoningEffortsByModel[modelId] ?? allowedReasoningEfforts;
    const ruledOut = (effort: string) =>
      (model.thinkingMode === 'always_on_adaptive' && effort === 'none') ||
      (model.reasoningEfforts !== undefined &&
        !model.reasoningEfforts.some((level) => level === effort));
    const unsupported = requested.filter(ruledOut);
    const unsupportedDefault =
      typeof defaultEffort === 'string' && ruledOut(defaultEffort)
        ? defaultEffort
        : undefined;
    if (unsupported.length > 0 || unsupportedDefault !== undefined) {
      violations.push({
        model: modelId,
        efforts: sortReasoningEfforts(unsupported),
        defaultEffort: unsupportedDefault,
      });
    }
  }
  return violations;
}

export function sanitizeReasoningEffortsByModel(
  models: readonly string[],
  reasoningEffortsByModel: Readonly<Record<string, readonly ReasoningEffort[]>>,
): Record<string, ReasoningEffort[]> | undefined {
  const activeModels = new Set(models);
  const sanitized: Record<string, ReasoningEffort[]> = {};
  let hasEntries = false;

  for (const [modelId, efforts] of Object.entries(reasoningEffortsByModel)) {
    if (!activeModels.has(modelId)) continue;
    sanitized[modelId] = sortReasoningEfforts(efforts);
    hasEntries = true;
  }

  return hasEntries ? sanitized : undefined;
}

export function formatCompactTokenCount(tokens: number): string {
  if (!Number.isFinite(tokens) || tokens <= 0) return '0';
  if (tokens >= 1_000_000) {
    if (tokens % 1_000_000 === 0) {
      return `${String(tokens / 1_000_000)}M`;
    }
    if (tokens % 1_048_576 === 0) {
      return `${String(tokens / 1_048_576)}M`;
    }
    return `${formatNumber(tokens / 1_000_000, { maximumFractionDigits: 1 })}M`;
  }
  if (tokens >= 1_000) {
    if (tokens % 1_000 === 0) {
      return `${String(tokens / 1_000)}K`;
    }
    if (tokens % 1_024 === 0) {
      return `${String(tokens / 1_024)}K`;
    }
    return `${formatNumber(tokens / 1_000, { maximumFractionDigits: 1 })}K`;
  }
  return String(tokens);
}

function formatPricePerMTok(value: number): string {
  if (!Number.isFinite(value)) return formatUsd(0, 0);
  if (Number.isInteger(value)) return formatUsd(value, 0);
  const abs = Math.abs(value);
  return formatUsd(value, abs < 0.01 ? 4 : abs < 1 ? 3 : 2);
}

export function formatModelPricePair(pricing: AdminModelPricing): string {
  return `${formatPricePerMTok(pricing.inputPerMTok)} / ${formatPricePerMTok(pricing.outputPerMTok)}`;
}
