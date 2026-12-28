import { m } from '@/paraglide/messages';
import type {
  AdminModel,
  ProviderModel,
} from '@sezzlee/patina-contracts/admin';
import type { ComboboxOption } from '@/components/combobox';
import {
  ProviderLogo,
  providerFamilyForModel,
} from '@/components/providers/provider-logo';
import { formatCompactTokenCount } from './model-catalog';
import { renderCatalogMetadata } from './model-metadata';

function modelFamilyGroup(modelId: string): string {
  const lower = modelId.toLowerCase();
  if (lower.startsWith('gpt-5')) return 'GPT-5';
  if (lower.startsWith('gpt-4')) return 'GPT-4';
  if (lower.startsWith('gpt-')) return 'GPT';
  if (/^o[134](-|$)/.test(lower)) return m.profiles_openai_series();
  if (lower.includes('codex')) return 'Codex';
  if (lower.startsWith('claude-')) {
    if (lower.includes('opus')) return 'Claude Opus';
    if (lower.includes('sonnet')) return 'Claude Sonnet';
    if (lower.includes('haiku')) return 'Claude Haiku';
    return 'Claude';
  }
  if (lower.startsWith('gemini-2.5')) return 'Gemini 2.5';
  if (lower.startsWith('gemini-2.0') || lower.startsWith('gemini-2-')) {
    return 'Gemini 2';
  }
  if (lower.startsWith('gemini-')) return 'Gemini';
  return m.profiles_other();
}

export function buildCatalogComboboxOptions({
  catalogModels,
  pendingModels,
  catalogLoading,
}: {
  catalogModels: readonly AdminModel[];
  pendingModels: readonly ProviderModel[];
  catalogLoading: boolean;
}): ComboboxOption[] {
  const seen = new Set<string>();
  const options: ComboboxOption[] = [];

  for (const model of catalogModels) {
    seen.add(model.id);
    const family = providerFamilyForModel(model.id);
    const keywords: string[] = [];
    if (model.displayName !== undefined && model.displayName !== model.id) {
      keywords.push(model.displayName);
    }
    if (model.imageInput === true) {
      keywords.push('image', m.profiles_image(), 'vision');
    }
    if (model.reasoningEfforts !== undefined) {
      keywords.push(...model.reasoningEfforts);
    }

    const chipMeta =
      model.contextSource !== 'estimate' &&
      model.contextWindow !== undefined &&
      model.contextWindow > 0
        ? formatCompactTokenCount(model.contextWindow)
        : undefined;

    options.push({
      value: model.id,
      label: model.id,
      mono: true,
      group: modelFamilyGroup(model.id),
      description: renderCatalogMetadata(model),
      chipMeta,
      keywords,
      leading:
        family === undefined ? undefined : (
          <ProviderLogo provider={family} className="size-3.5" />
        ),
    });
  }

  if (catalogModels.length === 0) {
    for (const model of pendingModels) {
      if (seen.has(model.id)) continue;
      seen.add(model.id);
      const family = providerFamilyForModel(model.id);
      options.push({
        value: model.id,
        label: model.id,
        mono: true,
        group: modelFamilyGroup(model.id),
        description: catalogLoading
          ? m.profiles_catalog_loading()
          : m.profiles_no_info(),
        leading:
          family === undefined ? undefined : (
            <ProviderLogo provider={family} className="size-3.5" />
          ),
      });
    }
  }

  return options;
}
