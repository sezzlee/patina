import { m } from '@/paraglide/messages';
import type {
  AdminModel,
  ProviderModel,
} from '@sezzlee/patina-contracts/admin';
import { useCallback, useMemo } from 'react';
import { MAX_ALLOWED_MODELS } from './profile-form-values';
import type { ComboboxCustomAction } from '@/components/combobox';
import { toMessages } from '@/components/form/fields';
import { profileModelNameSchema } from '@/lib/form-contracts';
import {
  Field,
  FieldDescription,
  FieldError,
  FieldLabel,
} from '@/components/ui/field';
import { MultiSelectCombobox } from '@/components/multi-select-combobox';
import { ManualModelBadge } from '@/components/profile/manual-model-badge';
import { buildCatalogComboboxOptions } from './model-options';

export function AllowedModelsField({
  defaultModel,
  catalogModels,
  pendingModels,
  catalogLoading,
  isVerifiedApiKey,
  isManualModel,
  value,
  onChange,
  errors,
}: {
  defaultModel: string;
  catalogModels: readonly AdminModel[];
  pendingModels: readonly ProviderModel[];
  catalogLoading: boolean;
  isVerifiedApiKey: boolean;
  isManualModel: (modelId: string) => boolean;
  value: readonly string[];
  onChange: (value: string[]) => void;
  errors: readonly unknown[];
}) {
  const options = useMemo(() => {
    const filteredCatalog = catalogModels.filter(
      ({ id }) => id !== defaultModel,
    );
    const filteredPending = pendingModels.filter(
      ({ id }) => id !== defaultModel,
    );
    return buildCatalogComboboxOptions({
      catalogModels: filteredCatalog,
      pendingModels: filteredPending,
      catalogLoading,
    });
  }, [catalogModels, pendingModels, catalogLoading, defaultModel]);

  const filteredValue = value.filter((id) => id !== defaultModel);
  const undiscoveredSelected = isVerifiedApiKey
    ? filteredValue.filter((id) => isManualModel(id))
    : [];

  const resolveCustom = useCallback(
    (query: string): ComboboxCustomAction | undefined => {
      if (!profileModelNameSchema.safeParse(query).success) {
        return undefined;
      }
      const label = m.profiles_manual({ model: query });
      if (query === defaultModel) {
        return {
          kind: 'disabled',
          label,
          reason: m.profiles_already_default(),
        };
      }
      if (isVerifiedApiKey) {
        return {
          kind: 'disabled',
          label,
          reason: m.profiles_undiscovered(),
        };
      }
      return { kind: 'allow', label };
    },
    [defaultModel, isVerifiedApiKey],
  );

  const renderChipExtra = useCallback(
    (item: string) =>
      isManualModel(item) ? <ManualModelBadge compact /> : null,
    [isManualModel],
  );

  const combinedErrors = [
    ...(undiscoveredSelected.length > 0
      ? [
          {
            message: `${undiscoveredSelected.join(', ')}: ${m.profiles_undiscovered()}.`,
          },
        ]
      : []),
    ...toMessages([...errors]),
  ];

  const hidePicker =
    isVerifiedApiKey && options.length === 0 && filteredValue.length === 0;

  return (
    <Field data-invalid={combinedErrors.length > 0 || undefined}>
      <FieldLabel className="sr-only" htmlFor="profile-allowed-models">
        {m.profiles_allowed()}
      </FieldLabel>
      {hidePicker ? (
        <p className="rounded-lg border border-dashed bg-muted/20 px-3 py-2.5 text-xs text-muted-foreground">
          {m.profiles_no_additional()}
        </p>
      ) : (
        <MultiSelectCombobox
          id="profile-allowed-models"
          values={filteredValue}
          onValuesChange={onChange}
          options={options}
          placeholder={m.profiles_search_more()}
          searchPlaceholder={m.common_search_models()}
          emptyText={m.costs_no_model()}
          maxSelected={MAX_ALLOWED_MODELS}
          resolveCustom={resolveCustom}
          isCustomChip={isManualModel}
          renderChipExtra={renderChipExtra}
          mono
        />
      )}
      <FieldDescription>
        {options.length === 0
          ? isVerifiedApiKey
            ? m.profiles_none_left()
            : m.profiles_empty_manual({ max: String(MAX_ALLOWED_MODELS) })
          : isVerifiedApiKey
            ? m.profiles_more_count({
                count: String(options.length),
                max: String(MAX_ALLOWED_MODELS),
              })
            : m.profiles_more_manual({
                count: String(options.length),
                max: String(MAX_ALLOWED_MODELS),
              })}
      </FieldDescription>
      {combinedErrors.length === 0 ? null : (
        <FieldError errors={combinedErrors} />
      )}
    </Field>
  );
}
