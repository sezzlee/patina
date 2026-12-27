import { m } from '@/paraglide/messages';
import {
  type AdminModel,
  type ModelWarning,
  type ProviderModel,
  type SubscriptionProvider,
} from '@sezzlee/patina-contracts/admin';
import { profileModelNameSchema } from '@/lib/form-contracts';
import { useQueries, useQuery } from '@tanstack/react-query';
import { Link } from '@tanstack/react-router';
import { CircleAlertIcon, ImageIcon } from 'lucide-react';
import { useCallback, useMemo, type ReactNode } from 'react';
import type { ProfileFormApi } from '@/components/profile-revision-dialog';
import { EMPTY, MAX_ALLOWED_MODELS, parseObject } from './profile-form-values';
import { PageSection } from '@/components/page-section';
import { credentialKindOf } from '@/lib/adapters';
import { normalizeAsciiDashes } from '@/lib/identifiers';
import { Alert, AlertDescription } from '@/components/ui/alert';
import {
  Field,
  FieldDescription,
  FieldError,
  FieldLabel,
} from '@/components/ui/field';
import {
  Combobox,
  type ComboboxCustomAction,
  type ComboboxOption,
} from '@/components/combobox';
import { toMessages, type Choice } from '@/components/form/fields';
import { MultiSelectCombobox } from '@/components/multi-select-combobox';
import { ManualModelBadge } from '@/components/profile/manual-model-badge';
import {
  effortLabel,
  findMinMaxOutput,
  findUnsupportedEfforts,
  formatCompactTokenCount,
  formatModelPricePair,
  selectedProfileModels,
} from '@/components/profile/model-catalog';
import { ModelEffortSection } from '@/components/profile/model-effort-section';
import {
  PROVIDER_IDENTITY,
  ProviderLogo,
  ProviderMark,
  SubscriptionMark,
  SubscriptionProviderLogo,
  providerFamilyForModel,
  subscriptionFamilyOf,
  subscriptionKindLabel,
  type ProviderFamily,
} from '@/components/providers/provider-logo';
import { Badge } from '@/components/ui/badge';
import { Separator } from '@/components/ui/separator';
import { Spinner } from '@/components/ui/spinner';
import { formatNumber, formatTimestamp } from '@/lib/format';
import { credentialModelsQuery } from '@/queries';

export type CredentialOption =
  | {
      reference: string;
      name: string;
      kind: 'subscription';
      provider: SubscriptionProvider;
      /** What the connection reached when it was last checked. */
      models: readonly ProviderModel[];
    }
  | {
      reference: string;
      name: string;
      kind: 'api-key';
      provider: ProviderFamily;
      /** Whether the key has been verified against the provider. */
      verified: boolean;
      /** What the connection reached when it was last checked. */
      models: readonly ProviderModel[];
    };

const EMPTY_PROVIDER_MODELS: readonly ProviderModel[] = [];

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

function renderCatalogMetadata(model: AdminModel, exact = false): ReactNode {
  const count = exact ? formatNumber : formatCompactTokenCount;
  const parts: ReactNode[] = [];
  if (model.inputTokenLimit !== undefined) {
    parts.push(
      <span key="input">
        {m.profiles_input_limit({
          count: count(model.inputTokenLimit),
        })}
      </span>,
    );
  }
  if (
    model.contextSource !== 'estimate' &&
    model.contextWindow !== undefined &&
    model.contextWindow > 0
  ) {
    parts.push(
      <span key="context" className="tabular-nums">
        {m.profiles_context({
          count: count(model.contextWindow),
        })}
      </span>,
    );
  }
  if (model.maxOutputTokens !== undefined && model.maxOutputTokens > 0) {
    parts.push(
      <span key="output" className="tabular-nums">
        {m.profiles_output({
          count: count(model.maxOutputTokens),
        })}
      </span>,
    );
  }
  if (model.imageInput === true) {
    parts.push(
      <span
        key="image"
        title={m.profiles_image_input()}
        className="inline-flex items-center"
      >
        <ImageIcon aria-hidden="true" className="size-3 shrink-0" />
        <span className="sr-only">{m.profiles_image_input()}</span>
      </span>,
    );
  }
  if (model.pricing !== undefined) {
    const sourceHint =
      model.pricing.source === 'operator'
        ? m.profiles_operator_price()
        : m.profiles_catalog_price();
    parts.push(
      <span key="pricing" title={sourceHint} className="tabular-nums">
        {formatModelPricePair(model.pricing)} / 1M
      </span>,
    );
  }

  if (parts.length === 0) {
    return exact ? null : (thinkingLabel(model) ?? m.profiles_no_info());
  }
  return parts;
}

function buildCatalogComboboxOptions({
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

function CompactSection({
  title,
  description,
  children,
}: {
  title: ReactNode;
  description?: ReactNode;
  children: ReactNode;
}) {
  return (
    <>
      <Separator />
      <section className="flex flex-col gap-3">
        <div className="flex flex-col gap-0.5">
          <h3 className="text-sm font-semibold tracking-tight">{title}</h3>
          {description === undefined ? null : (
            <p className="text-xs text-muted-foreground">{description}</p>
          )}
        </div>
        {children}
      </section>
    </>
  );
}

export function useModelCatalog(
  credentialRef: string,
  selected: readonly string[],
) {
  const modelsQuery = useQuery({
    ...credentialModelsQuery(credentialRef),
    enabled: credentialRef !== '',
  });

  const catalogModels = useMemo<readonly AdminModel[]>(
    () => (modelsQuery.data?.kind === 'found' ? modelsQuery.data.models : []),
    [modelsQuery.data],
  );

  const catalogById = new Map(catalogModels.map((item) => [item.id, item]));
  const missing = useQueries({
    queries:
      modelsQuery.data?.kind === 'found'
        ? selected
            .filter((id) => !catalogById.has(id))
            .map((id) => credentialModelsQuery(credentialRef, id))
        : [],
  });
  for (const { data } of missing) {
    if (data?.kind === 'found' && data.resolvedModel) {
      catalogById.set(data.resolvedModel.id, data.resolvedModel);
    }
  }
  return { credentialRef, modelsQuery, catalogModels, catalogById };
}

function modelWarning(code: ModelWarning, model: AdminModel) {
  switch (code) {
    case 'context_unknown':
      return m.profiles_unknown_context({
        count: formatNumber(model.contextWindow ?? 128_000),
      });
    case 'thinking_unknown':
      return m.profiles_unknown_thinking();
    case 'model_not_listed':
      return m.profiles_not_listed();
    case 'price_missing':
      return m.profiles_missing_price();
  }
}

function thinkingLabel(model: AdminModel) {
  switch (model.thinkingMode) {
    case 'disabled':
      return m.profiles_thinking_disabled();
    case 'budget':
      return m.profiles_thinking_budget();
    case 'adaptive':
      return m.profiles_thinking_adaptive();
    case 'always_on_adaptive':
      return m.profiles_thinking_always();
    case 'level':
      return m.profiles_thinking_level();
    case 'variant':
      return m.profiles_thinking_variant();
    default:
      return model.thinkingSupported
        ? m.profiles_thinking_supported()
        : undefined;
  }
}

export function ModelDetails({
  model,
  warningsOnly = false,
}: {
  model: AdminModel;
  warningsOnly?: boolean;
}) {
  if (warningsOnly && !model.warnings?.length) return null;
  return (
    <div className="flex flex-col gap-1 text-xs">
      {warningsOnly ? null : (
        <div className="flex flex-wrap gap-x-3 gap-y-1 text-muted-foreground">
          <span className="font-mono-literal break-all text-foreground">
            {model.id}
          </span>
          {renderCatalogMetadata(model, true)}
          {model.contextSource === 'provider'
            ? m.profiles_provider_context()
            : model.contextSource === 'catalog'
              ? m.profiles_bundled_context()
              : null}
          {thinkingLabel(model)}
          {model.reasoningEfforts?.length
            ? m.profiles_model_levels({
                levels: model.reasoningEfforts.map(effortLabel).join(', '),
              })
            : null}
        </div>
      )}
      {model.warnings?.map((code) => (
        <div key={code} className="flex items-start gap-1.5">
          <CircleAlertIcon aria-hidden className="size-3.5 shrink-0" />
          <span className="break-words">
            {warningsOnly ? model.id + ' · ' : null}
            {modelWarning(code, model)}
          </span>
        </div>
      ))}
    </div>
  );
}

type ModelProps = {
  form: ProfileFormApi;
  catalog: ReturnType<typeof useModelCatalog>;
};

export function ModelFields({
  form,
  credentials,
  catalog,
  initialConnection,
}: ModelProps & {
  credentials: CredentialOption[];
  initialConnection?: string;
}) {
  const isNew = initialConnection === undefined;
  const Section = isNew ? CompactSection : PageSection;
  const { credentialRef, modelsQuery, catalogModels, catalogById } = catalog;
  const catalogLoading = credentialRef !== '' && modelsQuery.isPending;
  const catalogNotFound = modelsQuery.data?.kind === 'not_found';

  const selectedConnection = useMemo(
    () => credentials.find(({ reference }) => reference === credentialRef),
    [credentials, credentialRef],
  );
  const pendingModels = selectedConnection?.models ?? EMPTY_PROVIDER_MODELS;

  const isApiKeyRef = credentialKindOf(credentialRef) === 'api-key';
  const isVerifiedApiKey =
    isApiKeyRef &&
    (selectedConnection?.kind === 'api-key'
      ? selectedConnection.verified
      : catalogModels.length > 0);

  const discoveredModelIds = useMemo(() => {
    const ids = new Set<string>();
    for (const item of catalogModels) {
      ids.add(item.id);
    }
    if (catalogModels.length === 0) {
      for (const item of pendingModels) {
        ids.add(item.id);
      }
    }
    return ids;
  }, [catalogModels, pendingModels]);

  const waitingForUnknownConnection =
    credentialRef !== '' && selectedConnection === undefined && catalogLoading;

  const isManualModel = useCallback(
    (modelId: string) => {
      const normalized = normalizeAsciiDashes(modelId).trim();
      if (normalized === '' || waitingForUnknownConnection) return false;
      return !discoveredModelIds.has(normalized);
    },
    [discoveredModelIds, waitingForUnknownConnection],
  );

  const resolveCustomDefaultModel = useCallback(
    (query: string): ComboboxCustomAction | undefined => {
      if (!profileModelNameSchema.safeParse(query).success) {
        return undefined;
      }
      const label = m.profiles_manual({ model: query });
      if (isVerifiedApiKey) {
        return {
          kind: 'disabled',
          label,
          reason: m.profiles_undiscovered(),
        };
      }
      return { kind: 'allow', label };
    },
    [isVerifiedApiKey],
  );

  const modelOptions = useMemo(
    () =>
      buildCatalogComboboxOptions({
        catalogModels,
        pendingModels,
        catalogLoading,
      }),
    [catalogModels, pendingModels, catalogLoading],
  );

  const credentialChoices: Choice[] = useMemo(() => {
    const items: Choice[] = credentials.map((credential) => {
      const family =
        credential.kind === 'subscription'
          ? subscriptionFamilyOf(credential.provider)
          : credential.provider;
      const identity = PROVIDER_IDENTITY[family];
      return {
        value: credential.reference,
        title: credential.name,
        description:
          credential.kind === 'subscription'
            ? subscriptionKindLabel(credential.provider)
            : identity.apiKeyLabel,
        accentClass: identity.edgeClass,
        icon:
          credential.kind === 'subscription' ? (
            <SubscriptionMark provider={credential.provider} size="sm" />
          ) : (
            <ProviderMark provider={credential.provider} size="sm" />
          ),
        badge:
          credential.models.length > 0 ? (
            <Badge
              variant="outline"
              className="h-5 px-1.5 font-mono-literal text-[10px] font-normal tabular-nums"
            >
              {credential.models.length}
            </Badge>
          ) : undefined,
      };
    });
    const stale = initialConnection;
    if (
      stale !== undefined &&
      stale !== '' &&
      !credentials.some(({ reference }) => reference === stale)
    ) {
      items.push({
        value: stale,
        title: stale,
        description: m.profiles_invalid_connection(),
        icon: (
          <span className="flex size-8 items-center justify-center rounded-lg border border-destructive/30 bg-destructive/10 text-destructive">
            <CircleAlertIcon className="size-4" />
          </span>
        ),
      });
    }
    return items;
  }, [credentials, initialConnection]);

  const credentialComboboxOptions: ComboboxOption[] = useMemo(
    () =>
      credentials.map((credential) => {
        const family =
          credential.kind === 'subscription'
            ? subscriptionFamilyOf(credential.provider)
            : credential.provider;
        const identity = PROVIDER_IDENTITY[family];
        return {
          value: credential.reference,
          label: credential.name,
          description:
            credential.kind === 'subscription'
              ? subscriptionKindLabel(credential.provider)
              : identity.apiKeyLabel,
          group:
            credential.kind === 'subscription'
              ? m.providers_subscriptions()
              : m.providers_api_keys(),
          keywords: [credential.reference, identity.name],
          leading:
            credential.kind === 'subscription' ? (
              <SubscriptionProviderLogo
                provider={credential.provider}
                className="size-4"
              />
            ) : (
              <ProviderLogo provider={credential.provider} className="size-4" />
            ),
          trailing:
            credential.models.length > 0 ? (
              <span className="font-mono-literal text-[11px] text-muted-foreground tabular-nums">
                {m.profiles_model_count({ count: credential.models.length })}
              </span>
            ) : undefined,
        };
      }),
    [credentials],
  );

  const useCredentialCombobox = credentials.length > 6;

  return (
    <>
      <Section
        title={m.common_connection()}
        description={m.profiles_connection_hint()}
      >
        {useCredentialCombobox ? (
          <form.Field name="credentialRef">
            {(field) => (
              <form.Subscribe selector={(s) => s.submissionAttempts > 0}>
                {(submitted) => {
                  const invalid =
                    !field.state.meta.isValid &&
                    (field.state.meta.isBlurred || submitted);
                  return (
                    <Field data-invalid={invalid || undefined}>
                      <FieldLabel className="sr-only" htmlFor="credentialRef">
                        {m.profiles_select_connection()}
                      </FieldLabel>
                      <Combobox
                        id="credentialRef"
                        value={field.state.value}
                        onValueChange={field.handleChange}
                        onBlur={field.handleBlur}
                        options={credentialComboboxOptions}
                        placeholder={m.profiles_find_connection()}
                        searchPlaceholder={m.profiles_search_connection()}
                        emptyText={m.profiles_no_connection()}
                        invalid={invalid}
                      />
                      {invalid ? (
                        <FieldError
                          errors={toMessages(field.state.meta.errors)}
                        />
                      ) : null}
                    </Field>
                  );
                }}
              </form.Subscribe>
            )}
          </form.Field>
        ) : (
          <form.AppField name="credentialRef">
            {(field) => (
              <field.ChoiceField
                legendClassName="sr-only"
                label={m.profiles_credential()}
                choices={credentialChoices}
                empty={
                  <Alert>
                    <CircleAlertIcon />
                    <AlertDescription>
                      {m.profiles_first()}{' '}
                      <Link to="/providers" className="underline">
                        {m.nav_providers()}
                      </Link>{' '}
                      {m.profiles_connect()}
                    </AlertDescription>
                  </Alert>
                }
              />
            )}
          </form.AppField>
        )}
      </Section>

      <form.Subscribe
        selector={(state) => ({
          model: normalizeAsciiDashes(state.values.model).trim(),
          allowedModels: state.values.allowedModels,
          allowedReasoningEfforts: state.values.allowedReasoningEfforts,
          reasoningEffortsByModel: state.values.reasoningEffortsByModel,
          advancedText: state.values.advancedText,
          submitted: state.submissionAttempts > 0,
        })}
      >
        {({
          model,
          allowedModels,
          allowedReasoningEfforts,
          reasoningEffortsByModel,
          advancedText,
          submitted,
        }) => {
          const selectedModels = selectedProfileModels(model, allowedModels);

          const creationLimit = isNew
            ? findMinMaxOutput(selectedModels, catalogById)?.tokens
            : undefined;
          const unsupportedViolations = findUnsupportedEfforts(
            selectedModels,
            reasoningEffortsByModel,
            allowedReasoningEfforts,
            catalogById,
            parseObject(advancedText)?.effort,
          );

          const modelSectionDescription =
            credentialRef === '' ? (
              m.profiles_load_hint()
            ) : catalogLoading ? (
              <span className="inline-flex items-center gap-1.5">
                <Spinner className="size-3" />
                {m.profiles_loading_models()}
              </span>
            ) : modelsQuery.isError ? (
              isVerifiedApiKey ? (
                m.profiles_catalog_discovered()
              ) : (
                m.profiles_catalog_manual()
              )
            ) : catalogNotFound ? (
              isVerifiedApiKey ? (
                m.profiles_no_catalog()
              ) : (
                m.profiles_no_catalog_manual()
              )
            ) : discoveredModelIds.size === 0 ? (
              isVerifiedApiKey ? (
                m.profiles_no_discovery()
              ) : (
                m.profiles_no_list()
              )
            ) : isVerifiedApiKey ? (
              m.profiles_discovered({
                name: selectedConnection?.name ?? credentialRef,
                count: String(discoveredModelIds.size),
              })
            ) : (
              m.profiles_listed({
                name: selectedConnection?.name ?? credentialRef,
                count: String(discoveredModelIds.size),
              })
            );

          return (
            <>
              <Section
                title={m.common_model()}
                description={modelSectionDescription}
              >
                <form.Field name="model">
                  {(field) => {
                    const defaultModelManual = isManualModel(field.state.value);
                    const undiscoveredApiKeyError =
                      isVerifiedApiKey && defaultModelManual
                        ? `${m.profiles_undiscovered()}.`
                        : undefined;
                    const invalid =
                      undiscoveredApiKeyError !== undefined ||
                      (!field.state.meta.isValid &&
                        (field.state.meta.isBlurred || submitted));
                    const fieldErrors =
                      undiscoveredApiKeyError !== undefined
                        ? [{ message: undiscoveredApiKeyError }]
                        : field.state.value.trim() === ''
                          ? [{ message: m.common_required() }]
                          : toMessages(field.state.meta.errors);
                    return (
                      <Field data-invalid={invalid || undefined}>
                        <FieldLabel className="sr-only" htmlFor="profile-model">
                          {m.profiles_default_model()}
                        </FieldLabel>
                        <Combobox
                          id="profile-model"
                          value={field.state.value}
                          onValueChange={(next) =>
                            field.handleChange(normalizeAsciiDashes(next))
                          }
                          onBlur={field.handleBlur}
                          options={modelOptions}
                          placeholder={m.profiles_pick_model()}
                          searchPlaceholder={m.profiles_search_models()}
                          emptyText={m.costs_no_model()}
                          resolveCustom={resolveCustomDefaultModel}
                          mono
                          invalid={invalid}
                          renderValue={(selected) => {
                            if (selected !== undefined) {
                              return (
                                <>
                                  {selected.leading === undefined ? null : (
                                    <span className="shrink-0">
                                      {selected.leading}
                                    </span>
                                  )}
                                  <span className="truncate font-mono-literal text-xs">
                                    {selected.label}
                                  </span>
                                  {selected.chipMeta === undefined ? null : (
                                    <span className="shrink-0 text-[11px] text-muted-foreground tabular-nums">
                                      {selected.chipMeta}
                                    </span>
                                  )}
                                </>
                              );
                            }
                            if (field.state.value !== '') {
                              const family = providerFamilyForModel(
                                field.state.value,
                              );
                              return (
                                <>
                                  {family === undefined ? null : (
                                    <span className="shrink-0">
                                      <ProviderLogo
                                        provider={family}
                                        className="size-3.5"
                                      />
                                    </span>
                                  )}
                                  <span className="truncate font-mono-literal text-xs">
                                    {field.state.value}
                                  </span>
                                  {defaultModelManual ? (
                                    <ManualModelBadge
                                      compact
                                      interactive={false}
                                      className="shrink-0"
                                    />
                                  ) : null}
                                </>
                              );
                            }
                            return (
                              <span className="truncate text-muted-foreground">
                                {m.profiles_pick_model()}
                              </span>
                            );
                          }}
                        />
                        {invalid ? <FieldError errors={fieldErrors} /> : null}
                      </Field>
                    );
                  }}
                </form.Field>
                {selectedModels.map((id) => {
                  const item = catalogById.get(id);
                  return item ? <ModelDetails key={id} model={item} /> : null;
                })}
                {modelsQuery.data?.kind === 'found' &&
                modelsQuery.data.modelsRefreshedAt ? (
                  <FieldDescription>
                    {m.profiles_models_refreshed({
                      time: formatTimestamp(modelsQuery.data.modelsRefreshedAt),
                    })}
                  </FieldDescription>
                ) : null}
              </Section>

              {creationLimit !== undefined ? (
                <FieldDescription>
                  {m.profiles_create_output({
                    tokens: formatNumber(
                      Math.min(EMPTY.maxOutputTokens, creationLimit),
                    ),
                  })}
                </FieldDescription>
              ) : null}
              {isNew ? null : (
                <>
                  <Section
                    title={m.profiles_more_models()}
                    description={m.profiles_more_hint()}
                  >
                    <form.Field name="allowedModels">
                      {(field) => (
                        <AllowedModelsField
                          defaultModel={model}
                          catalogModels={catalogModels}
                          pendingModels={pendingModels}
                          catalogLoading={catalogLoading}
                          isVerifiedApiKey={isVerifiedApiKey}
                          isManualModel={isManualModel}
                          value={field.state.value}
                          onChange={field.handleChange}
                          errors={field.state.meta.errors}
                        />
                      )}
                    </form.Field>
                  </Section>

                  <Section
                    title={m.profiles_efforts()}
                    description={m.profiles_effort_hint()}
                  >
                    <form.Field name="allowedReasoningEfforts">
                      {(general) => (
                        <form.Field name="reasoningEffortsByModel">
                          {(byModel) => (
                            <ModelEffortSection
                              defaultModel={model}
                              selectedModels={selectedModels}
                              catalogById={catalogById}
                              catalogLoading={catalogLoading}
                              isManualModel={isManualModel}
                              allowedReasoningEfforts={allowedReasoningEfforts}
                              reasoningEffortsByModel={reasoningEffortsByModel}
                              unsupportedViolations={unsupportedViolations}
                              onAllowedReasoningEffortsChange={
                                general.handleChange
                              }
                              onReasoningEffortsByModelChange={
                                byModel.handleChange
                              }
                            />
                          )}
                        </form.Field>
                      )}
                    </form.Field>
                  </Section>
                </>
              )}
            </>
          );
        }}
      </form.Subscribe>
    </>
  );
}

export function OutputLimitField({ form, catalog }: ModelProps) {
  const { catalogById } = catalog;
  return (
    <form.Subscribe
      selector={(state) => ({
        model: normalizeAsciiDashes(state.values.model).trim(),
        allowedModels: state.values.allowedModels,
        maxOutputTokens: state.values.maxOutputTokens,
      })}
    >
      {({ model, allowedModels, maxOutputTokens }) => {
        const selectedModels = selectedProfileModels(model, allowedModels);
        const minMaxOutput = findMinMaxOutput(selectedModels, catalogById);
        const maxOutputExceeded =
          minMaxOutput !== undefined &&
          Number.isFinite(maxOutputTokens) &&
          maxOutputTokens > minMaxOutput.tokens;
        const maxOutputError = maxOutputExceeded
          ? m.profiles_output_warning({
              models: minMaxOutput.models.join(', '),
              tokens: formatNumber(minMaxOutput.tokens),
            })
          : undefined;

        return (
          <form.AppField name="maxOutputTokens">
            {(field) => (
              <field.NumberField
                label={m.profiles_max_output()}
                unit="token"
                externalError={maxOutputError}
                description={
                  minMaxOutput === undefined ? (
                    m.profiles_max_hint()
                  ) : (
                    <span className="flex flex-wrap items-center gap-x-2 gap-y-1">
                      <span className="tabular-nums">
                        {m.profiles_lowest()}{' '}
                        <span className="font-medium text-foreground">
                          {formatCompactTokenCount(minMaxOutput.tokens)}
                        </span>
                        {minMaxOutput.tokens % 1_000 !== 0
                          ? ` (${formatNumber(minMaxOutput.tokens)})`
                          : ''}
                      </span>
                      {maxOutputExceeded ? (
                        <button
                          type="button"
                          onClick={() =>
                            field.handleChange(minMaxOutput.tokens)
                          }
                          className="font-medium text-foreground underline underline-offset-2 hover:text-primary"
                        >
                          {m.profiles_reduce()}
                        </button>
                      ) : null}
                    </span>
                  )
                }
              />
            )}
          </form.AppField>
        );
      }}
    </form.Subscribe>
  );
}

function AllowedModelsField({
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
