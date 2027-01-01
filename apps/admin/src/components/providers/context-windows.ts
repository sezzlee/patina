import type {
  ProviderKey,
  ProviderModel,
} from '@sezzlee/patina-contracts/admin';

export const MAX_PROVIDER_KEY_CONTEXT_WINDOWS = 200;
export const MAX_CONTEXT_WINDOW_TOKENS = 16_000_000;

export function hasUnknownContextWindows(
  providerKey: Pick<ProviderKey, 'provider' | 'models' | 'contextWindows'>,
): boolean {
  if (providerKey.provider !== 'openai_compatible') {
    return false;
  }
  return providerKey.models.some(
    (model) =>
      model.capabilities?.contextWindow === undefined &&
      providerKey.contextWindows[model.id] === undefined,
  );
}

export function initialContextWindowDrafts(
  models: readonly ProviderModel[],
  contextWindows: Readonly<Record<string, number>>,
): Record<string, string> {
  const drafts: Record<string, string> = {};
  for (const model of models) {
    if (model.capabilities?.contextWindow !== undefined) {
      continue;
    }
    const existing = contextWindows[model.id];
    drafts[model.id] = existing === undefined ? '' : String(existing);
  }
  return drafts;
}

export function parseContextWindowInput(
  raw: string,
): number | null | 'invalid' {
  const trimmed = raw.trim();
  if (trimmed === '') {
    return null;
  }
  if (!/^\d+$/.test(trimmed)) {
    return 'invalid';
  }
  const value = Number(trimmed);
  if (
    !Number.isSafeInteger(value) ||
    value < 1 ||
    value > MAX_CONTEXT_WINDOW_TOKENS
  ) {
    return 'invalid';
  }
  return value;
}

export type MergeContextWindowsResult =
  | { ok: true; contextWindows: Record<string, number> }
  | { ok: false; invalidModels: string[]; tooMany: boolean };

export function mergeContextWindows(
  existing: Readonly<Record<string, number>>,
  drafts: Readonly<Record<string, string>>,
): MergeContextWindowsResult {
  const merged: Record<string, number> = { ...existing };
  const invalidModels: string[] = [];

  for (const [modelId, raw] of Object.entries(drafts)) {
    const parsed = parseContextWindowInput(raw);
    if (parsed === 'invalid') {
      invalidModels.push(modelId);
    } else if (parsed === null) {
      delete merged[modelId];
    } else {
      merged[modelId] = parsed;
    }
  }

  const tooMany = Object.keys(merged).length > MAX_PROVIDER_KEY_CONTEXT_WINDOWS;
  if (invalidModels.length > 0 || tooMany) {
    return { ok: false, invalidModels, tooMany };
  }
  return { ok: true, contextWindows: merged };
}
