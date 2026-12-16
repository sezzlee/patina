import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { m } from '@/paraglide/messages';
import {
  profileIdSchema,
  zReasoningEffort,
  zSandboxMode,
  zNativeTools,
  zAnomalyAction,
  zAnomalyPolicies,
  zTruncationRecovery,
  type AdminModel,
  type AdminProfile,
  type ProviderModel,
  type ReasoningEffort,
  type SubscriptionProvider,
} from '@sezzlee/patina-contracts/admin';
import {
  profileModelNameSchema,
  profileSettingsSchema,
  publishProfileRevisionRequestSchema,
} from '@/lib/form-contracts';
import { useStore } from '@tanstack/react-form';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Link } from '@tanstack/react-router';
import { useServerFn } from '@tanstack/react-start';
import { ChevronDownIcon, CircleAlertIcon, ImageIcon } from 'lucide-react';
import { useCallback, useMemo, useState, type ReactNode } from 'react';
import { z } from 'zod';
import {
  Combobox,
  type ComboboxCustomAction,
  type ComboboxOption,
} from '@/components/combobox';
import { toMessages, type Choice } from '@/components/form/fields';
import { useAppForm } from '@/components/form/form';
import { MultiSelectCombobox } from '@/components/multi-select-combobox';
import { ManualModelBadge } from '@/components/profile/manual-model-badge';
import {
  findMinMaxOutput,
  findUnsupportedEfforts,
  formatCompactTokenCount,
  formatModelPricePair,
  parseReasoningEfforts,
  parseReasoningEffortsByModel,
  sanitizeReasoningEffortsByModel,
  selectedProfileModels,
  sortReasoningEfforts,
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
import { RejectionAlert } from '@/components/rejection-alert';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
} from '@/components/ui/collapsible';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from '@/components/ui/dialog';
import {
  Field,
  FieldDescription,
  FieldError,
  FieldGroup,
  FieldLabel,
  FieldSet,
} from '@/components/ui/field';
import { Separator } from '@/components/ui/separator';
import { Switch } from '@/components/ui/switch';
import { Spinner } from '@/components/ui/spinner';
import { publishProfileRevision } from '@/functions/profiles.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import {
  capabilitiesFor,
  credentialKindOf,
  RUST_ADAPTER,
} from '@/lib/adapters';
import { formatNumber } from '@/lib/format';
import { normalizeAsciiDashes, normalizeSlugInput } from '@/lib/identifiers';
import type { AdminRejection } from '@/lib/outcome';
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

function skillNames(text: string) {
  return text
    .split(',')
    .map((name) => name.trim())
    .filter(Boolean);
}

const limitsSchema = publishProfileRevisionRequestSchema.shape.limits;
const MAX_ALLOWED_MODELS = 50;
const EMPTY_PROVIDER_MODELS: readonly ProviderModel[] = [];

function parseObject(text: string): Record<string, unknown> | undefined {
  try {
    const raw: unknown = JSON.parse(text);
    const parsed = z.record(z.string(), z.json()).safeParse(raw);
    return parsed.success ? parsed.data : undefined;
  } catch {
    return undefined;
  }
}

const formSchema = z
  .object({
    profileId: z
      .string()
      .min(1, { error: m.common_required })
      .pipe(profileIdSchema),
    displayName: publishProfileRevisionRequestSchema.shape.displayName,
    credentialRef: z
      .string()
      .min(1, { error: m.profiles_choose_connection })
      .pipe(publishProfileRevisionRequestSchema.shape.credentialRef),
    model: z
      .string()
      .transform(normalizeAsciiDashes)
      .pipe(
        z
          .string()
          .trim()
          .min(1, { error: m.profiles_choose_model })
          .pipe(profileModelNameSchema),
      ),
    allowedReasoningEfforts: z.array(zReasoningEffort),
    reasoningEffortsByModel: z.record(z.string(), z.array(zReasoningEffort)),
    allowedModels: z
      .array(z.string())
      .max(MAX_ALLOWED_MODELS, { error: m.profiles_max_models }),
    gateway: z.boolean(),
    sandboxMode: zSandboxMode,
    tools: zNativeTools,
    sessionBox: profileSettingsSchema.shape.sessionBox.unwrap(),
    sessionBoxIdleMs: profileSettingsSchema.shape.sessionBoxIdleMs.unwrap(),
    askUser: z.boolean(),
    anomalies: zAnomalyPolicies,
    truncationRecovery: zTruncationRecovery.optional(),
    requiredSkills: z.string().refine(
      (text) => {
        const names = skillNames(text);
        return (
          names.length <= 64 &&
          new Set(names).size === names.length &&
          names.every(
            (name) =>
              name.length <= 64 && /^[a-z0-9]+(-[a-z0-9]+)*$/.test(name),
          )
        );
      },
      { error: m.harness_invalid_skills },
    ),
    ...limitsSchema.shape,
    advancedText: z.string(),
  })
  .superRefine((values, context) => {
    const issue = (path: string, message: string) =>
      context.addIssue({ code: 'custom', path: [path], message });
    const advanced = parseObject(values.advancedText);
    if (advanced === undefined) {
      issue('advancedText', m.profiles_json());
      return;
    }
    if (
      [
        'sandboxMode',
        'rustBoxRequired',
        'tools',
        'sessionBox',
        'sessionBoxIdleMs',
        'harness',
      ].some((key) => key in advanced) ||
      !profileSettingsSchema.safeParse(advanced).success
    ) {
      issue('advancedText', m.profiles_settings_error());
    }
  });

type FormValues = z.input<typeof formSchema>;

const EMPTY: FormValues = {
  profileId: '',
  displayName: '',
  credentialRef: '',
  model: '',
  allowedReasoningEfforts: [],
  reasoningEffortsByModel: {},
  allowedModels: [],
  gateway: false,
  sandboxMode: 'on_demand',
  tools: 'none',
  sessionBox: false,
  sessionBoxIdleMs: 86_400_000,
  askUser: false,
  anomalies: {},
  requiredSkills: '',
  truncationRecovery: undefined,
  deadlineMs: 600_000,
  maxModelCalls: 1_000,
  maxOutputTokens: 8_192,
  advancedText: '{}',
};

function fromProfile(profile: AdminProfile): FormValues {
  const {
    model,
    allowedReasoningEfforts,
    reasoningEffortsByModel,
    rustBoxRequired,
    sandboxMode,
    tools,
    sessionBox,
    sessionBoxIdleMs,
    askUser,
    harness,
    ...rest
  } = profile.settings;
  const overrides = profileSettingsSchema.shape.harness.safeParse(harness).data;
  return {
    profileId: profile.id,
    displayName: profile.displayName,
    credentialRef: profile.credentialRef ?? '',
    model: typeof model === 'string' ? model : '',
    allowedReasoningEfforts: parseReasoningEfforts(allowedReasoningEfforts),
    reasoningEffortsByModel: parseReasoningEffortsByModel(
      reasoningEffortsByModel,
    ),
    allowedModels: profile.allowedModels,
    gateway: profile.capabilities.tools,
    sandboxMode:
      zSandboxMode.safeParse(sandboxMode).data ??
      (rustBoxRequired === true ? 'always' : 'on_demand'),
    tools: zNativeTools.safeParse(tools).data ?? 'none',
    sessionBox: sessionBox === true,
    sessionBoxIdleMs:
      profileSettingsSchema.shape.sessionBoxIdleMs.safeParse(sessionBoxIdleMs)
        .data ?? EMPTY.sessionBoxIdleMs,
    askUser: askUser === true,
    anomalies: overrides?.anomalies ?? {},
    requiredSkills: overrides?.mandatorySkills?.join(', ') ?? '',
    truncationRecovery: overrides?.truncationRecovery,
    ...profile.limits,
    advancedText: JSON.stringify(rest, null, 2),
  };
}

function toRequest(
  values: FormValues,
  current: AdminProfile | undefined,
): z.input<typeof publishProfileRevisionRequestSchema> {
  const mandatorySkills = skillNames(values.requiredSkills);
  const anomalies = Object.fromEntries(
    Object.entries(values.anomalies).filter(
      (entry): entry is [string, z.infer<typeof zAnomalyAction>] =>
        entry[1] !== undefined,
    ),
  );
  const hasPolicies = Object.keys(anomalies).length > 0;
  const model = normalizeAsciiDashes(values.model).trim();
  const allowedModels = values.allowedModels.filter((other) => other !== model);
  const activeModels = selectedProfileModels(model, allowedModels);
  const {
    allowedReasoningEfforts: _allowedEfforts,
    reasoningEffortsByModel: _effortsByModel,
    ...advanced
  } = parseObject(values.advancedText) ?? {};
  const allowedEfforts = sortReasoningEfforts(values.allowedReasoningEfforts);
  const byModel = sanitizeReasoningEffortsByModel(
    activeModels,
    values.reasoningEffortsByModel,
  );
  return {
    displayName: values.displayName,
    adapter: RUST_ADAPTER,
    adapterKind: 'agent',
    capabilities: capabilitiesFor(values.gateway, current?.capabilities),
    settings: {
      ...advanced,
      model,
      sandboxMode: values.sandboxMode,
      tools: values.tools,
      ...(values.sandboxMode !== 'off' && values.sessionBox
        ? { sessionBox: true, sessionBoxIdleMs: values.sessionBoxIdleMs }
        : {}),
      askUser: values.askUser,
      ...(hasPolicies || values.truncationRecovery || mandatorySkills.length
        ? {
            harness: {
              version: 'v1',
              ...(hasPolicies ? { anomalies } : {}),
              ...(values.truncationRecovery
                ? { truncationRecovery: values.truncationRecovery }
                : {}),
              ...(mandatorySkills.length ? { mandatorySkills } : {}),
            },
          }
        : {}),
      ...(allowedEfforts.length > 0
        ? { allowedReasoningEfforts: allowedEfforts }
        : {}),
      ...(byModel === undefined ? {} : { reasoningEffortsByModel: byModel }),
    },
    credentialRef: values.credentialRef,
    allowedModels,
    limits: {
      ...(values.deadlineMs === undefined
        ? {}
        : { deadlineMs: values.deadlineMs }),
      maxModelCalls: values.maxModelCalls,
      maxOutputTokens: values.maxOutputTokens,
    },
  };
}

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

function renderCatalogMetadata(model: AdminModel): ReactNode {
  if (model.catalogMatch === 'none') {
    return m.profiles_no_info();
  }

  const parts: ReactNode[] = [];
  if (model.contextWindow !== undefined && model.contextWindow > 0) {
    parts.push(
      <span key="context" className="tabular-nums">
        {m.profiles_context({
          count: formatCompactTokenCount(model.contextWindow),
        })}
      </span>,
    );
  }
  if (model.maxOutputTokens !== undefined && model.maxOutputTokens > 0) {
    parts.push(
      <span key="output" className="tabular-nums">
        {m.profiles_output({
          count: formatCompactTokenCount(model.maxOutputTokens),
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
    return m.profiles_no_info();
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
      model.catalogMatch !== 'none' &&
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

export function ProfileRevisionDialog({
  current,
  existingIds,
  credentials,
  trigger,
}: {
  current: AdminProfile | undefined;
  existingIds: ReadonlySet<string>;
  credentials: CredentialOption[];
  trigger: ReactNode;
}) {
  const [open, setOpen] = useState(false);
  const editable = current === undefined || current.adapter === RUST_ADAPTER;

  return (
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogTrigger asChild>{trigger}</DialogTrigger>
      <DialogContent className="max-h-[90vh] overflow-y-auto sm:max-w-3xl">
        <DialogHeader>
          <DialogTitle>
            {current === undefined
              ? m.profiles_new()
              : editable
                ? m.profiles_new_revision_for({ name: current.displayName })
                : current.displayName}
          </DialogTitle>
          <DialogDescription>
            {m.profiles_revision_hint()}
            {current === undefined
              ? m.profiles_no_auto_access()
              : m.profiles_current_revision({
                  revision: String(current.revision),
                })}
          </DialogDescription>
        </DialogHeader>
        {open && !editable ? (
          <Alert>
            <CircleAlertIcon />
            <AlertTitle>{m.profiles_read_only()}</AlertTitle>
            <AlertDescription>
              {m.profiles_summary({
                adapter: current?.adapter ?? '',
                revision: current?.revision ?? '',
                model:
                  typeof current?.settings.model === 'string'
                    ? current.settings.model
                    : m.common_none(),
              })}
            </AlertDescription>
          </Alert>
        ) : null}
        {open && editable ? (
          <ProfileForm
            initial={current === undefined ? EMPTY : fromProfile(current)}
            current={current}
            existingIds={existingIds}
            credentials={credentials}
            onDone={() => setOpen(false)}
          />
        ) : null}
      </DialogContent>
    </Dialog>
  );
}

function DialogSection({
  title,
  description,
  children,
}: {
  title: string;
  description?: ReactNode;
  children: ReactNode;
}) {
  return (
    <section className="flex flex-col gap-3">
      <div className="flex flex-col gap-0.5">
        <h3 className="text-sm font-semibold tracking-tight">{title}</h3>
        {description === undefined ? null : (
          <p className="text-xs text-muted-foreground">{description}</p>
        )}
      </div>
      {children}
    </section>
  );
}

function ProfileForm({
  initial,
  current,
  existingIds,
  credentials,
  onDone,
}: {
  initial: FormValues;
  current: AdminProfile | undefined;
  existingIds: ReadonlySet<string>;
  credentials: CredentialOption[];
  onDone: () => void;
}) {
  const isNew = current === undefined;
  const [advancedOpen, setAdvancedOpen] = useState(
    () => initial.advancedText.trim() !== '{}',
  );
  const [rejection, setRejection] = useState<AdminRejection>();
  const queryClient = useQueryClient();

  const publish = useAdminChange({
    change: useServerFn(publishProfileRevision),
    invalidates: [['profiles'], ['applications']],
    onDone,
  });

  const form = useAppForm({
    defaultValues: initial,
    validators: { onChange: formSchema },
    onSubmit: async ({ value }) => {
      const normalizedModel = normalizeAsciiDashes(value.model).trim();
      const activeModels = selectedProfileModels(
        normalizedModel,
        value.allowedModels,
      );
      const cached =
        value.credentialRef === ''
          ? undefined
          : queryClient.getQueryData(
              credentialModelsQuery(value.credentialRef).queryKey,
            );
      const cachedModels = cached?.kind === 'found' ? cached.models : [];
      const latestCatalog = new Map(
        cachedModels.map((item) => [item.id, item]),
      );
      const submittedConnection = credentials.find(
        ({ reference }) => reference === value.credentialRef,
      );
      const submittedIsVerifiedApiKey =
        credentialKindOf(value.credentialRef) === 'api-key' &&
        (submittedConnection?.kind === 'api-key'
          ? submittedConnection.verified
          : cachedModels.length > 0);
      if (submittedIsVerifiedApiKey) {
        const discovered = new Set(
          cachedModels.length > 0
            ? cachedModels.map((item) => item.id)
            : (submittedConnection?.models ?? EMPTY_PROVIDER_MODELS).map(
                (item) => item.id,
              ),
        );
        if (activeModels.some((id) => !discovered.has(id))) {
          return;
        }
      }
      const minMaxOutput = findMinMaxOutput(activeModels, latestCatalog);
      if (
        minMaxOutput !== undefined &&
        Number.isFinite(value.maxOutputTokens) &&
        value.maxOutputTokens > minMaxOutput.tokens
      ) {
        return;
      }
      if (
        findUnsupportedEfforts(
          activeModels,
          value.reasoningEffortsByModel,
          value.allowedReasoningEfforts,
          latestCatalog,
          parseObject(value.advancedText)?.effort,
        ).length > 0
      ) {
        return;
      }

      setRejection(undefined);
      const outcome = await publish.mutateAsync({
        data: {
          profileId: value.profileId,
          revision: toRequest(value, current),
        },
      });
      if (outcome.kind === 'rejected') {
        setRejection(outcome);
      }
    },
  });

  const sandboxMode = useStore(form.store, (state) => state.values.sandboxMode);
  const retainBox = useStore(form.store, (state) => state.values.sessionBox);
  const credentialRef = useStore(
    form.store,
    (state) => state.values.credentialRef,
  );

  const modelsQuery = useQuery({
    ...credentialModelsQuery(credentialRef),
    enabled: credentialRef !== '',
  });

  const catalogModels = useMemo<readonly AdminModel[]>(
    () => (modelsQuery.data?.kind === 'found' ? modelsQuery.data.models : []),
    [modelsQuery.data],
  );

  const catalogById = useMemo(
    () => new Map(catalogModels.map((item) => [item.id, item])),
    [catalogModels],
  );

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

  const handleAllowedEffortsChange = useCallback(
    (next: ReasoningEffort[]) => {
      form.setFieldValue('allowedReasoningEfforts', next);
    },
    [form],
  );

  const handleEffortsByModelChange = useCallback(
    (
      updater: (
        prev: Record<string, ReasoningEffort[]>,
      ) => Record<string, ReasoningEffort[]>,
    ) => {
      form.setFieldValue('reasoningEffortsByModel', updater);
    },
    [form],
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
    const stale = initial.credentialRef;
    if (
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
  }, [credentials, initial.credentialRef]);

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
    <form
      className="flex flex-col gap-5"
      onSubmit={(event) => {
        event.preventDefault();
        void form.handleSubmit();
      }}
    >
      <FieldGroup className="gap-5">
        <div className="grid gap-4 sm:grid-cols-2">
          {isNew ? (
            <form.AppField
              name="profileId"
              validators={{
                onChange: ({ value }) =>
                  existingIds.has(value) ? m.profiles_duplicate() : undefined,
              }}
            >
              {(field) => (
                <field.TextField
                  label={m.profiles_id()}
                  placeholder={m.profiles_id_example()}
                  mono
                  normalize={normalizeSlugInput}
                  invalidMessage={m.profiles_id_error()}
                  description={m.profiles_id_hint()}
                />
              )}
            </form.AppField>
          ) : null}
          <form.AppField name="displayName">
            {(field) => (
              <field.TextField
                label={m.profiles_display_name()}
                placeholder={m.profiles_name_example()}
              />
            )}
          </form.AppField>
        </div>

        <Separator />

        <DialogSection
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
                        <FieldLabel htmlFor="credentialRef">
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
        </DialogSection>

        <form.Subscribe
          selector={(state) => ({
            model: normalizeAsciiDashes(state.values.model).trim(),
            allowedModels: state.values.allowedModels,
            allowedReasoningEfforts: state.values.allowedReasoningEfforts,
            reasoningEffortsByModel: state.values.reasoningEffortsByModel,
            advancedText: state.values.advancedText,
            maxOutputTokens: state.values.maxOutputTokens,
            submitted: state.submissionAttempts > 0,
          })}
        >
          {({
            model,
            allowedModels,
            allowedReasoningEfforts,
            reasoningEffortsByModel,
            advancedText,
            maxOutputTokens,
            submitted,
          }) => {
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
                <Separator />

                <DialogSection
                  title={m.common_model()}
                  description={modelSectionDescription}
                >
                  <form.Field name="model">
                    {(field) => {
                      const defaultModelManual = isManualModel(
                        field.state.value,
                      );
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
                          <FieldLabel htmlFor="profile-model">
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
                </DialogSection>

                <Separator />

                <DialogSection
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
                </DialogSection>

                <Separator />

                <DialogSection
                  title={m.profiles_efforts()}
                  description={m.profiles_effort_hint()}
                >
                  <ModelEffortSection
                    defaultModel={model}
                    selectedModels={selectedModels}
                    catalogById={catalogById}
                    catalogLoading={catalogLoading}
                    isManualModel={isManualModel}
                    allowedReasoningEfforts={allowedReasoningEfforts}
                    reasoningEffortsByModel={reasoningEffortsByModel}
                    unsupportedViolations={unsupportedViolations}
                    onAllowedReasoningEffortsChange={handleAllowedEffortsChange}
                    onReasoningEffortsByModelChange={handleEffortsByModelChange}
                  />
                </DialogSection>

                <Separator />

                <DialogSection
                  title={m.harness_title()}
                  description={m.harness_help()}
                >
                  <div className="grid gap-3 sm:grid-cols-2">
                    {zAnomalyPolicies.keyof().options.map((kind) => (
                      <form.Field key={kind} name={`anomalies.${kind}`}>
                        {(field) => (
                          <Field>
                            <FieldLabel htmlFor={field.name}>
                              {
                                {
                                  unchanged_round: m.harness_unchanged(),
                                  repeated_request: m.harness_repeated(),
                                  retry_storm: m.harness_retry(),
                                  cost_outlier: m.harness_cost(),
                                  duration_outlier: m.harness_duration(),
                                  budget_burn_rate: m.harness_burn(),
                                }[kind]
                              }
                            </FieldLabel>
                            <Select
                              value={
                                field.state.value ??
                                (kind === 'unchanged_round'
                                  ? 'default'
                                  : 'report')
                              }
                              onValueChange={(value) =>
                                field.handleChange(
                                  zAnomalyAction.safeParse(value).data,
                                )
                              }
                            >
                              <SelectTrigger id={field.name} className="w-full">
                                <SelectValue />
                              </SelectTrigger>
                              <SelectContent>
                                <SelectGroup>
                                  {kind === 'unchanged_round' && (
                                    <SelectItem value="default">
                                      {m.harness_default_loop()}
                                    </SelectItem>
                                  )}
                                  <SelectItem value="report">
                                    {m.harness_report()}
                                  </SelectItem>
                                  <SelectItem value="warn">
                                    {m.harness_warn()}
                                  </SelectItem>
                                  <SelectItem value="stop">
                                    {m.harness_stop()}
                                  </SelectItem>
                                </SelectGroup>
                              </SelectContent>
                            </Select>
                          </Field>
                        )}
                      </form.Field>
                    ))}
                    <form.Field name="truncationRecovery">
                      {(field) => (
                        <Field>
                          <FieldLabel htmlFor={field.name}>
                            {m.harness_recovery()}
                          </FieldLabel>
                          <Select
                            value={field.state.value ?? 'once'}
                            onValueChange={(value) =>
                              field.handleChange(
                                zTruncationRecovery.parse(value),
                              )
                            }
                          >
                            <SelectTrigger id={field.name} className="w-full">
                              <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                              <SelectGroup>
                                <SelectItem value="once">
                                  {m.harness_once()}
                                </SelectItem>
                                <SelectItem value="off">
                                  {m.harness_off()}
                                </SelectItem>
                              </SelectGroup>
                            </SelectContent>
                          </Select>
                        </Field>
                      )}
                    </form.Field>
                    <form.AppField name="requiredSkills">
                      {(field) => (
                        <field.TextField
                          label={m.harness_skills()}
                          description={m.harness_skill_help()}
                        />
                      )}
                    </form.AppField>
                  </div>
                </DialogSection>
                <Separator />
                <DialogSection
                  title={m.profiles_limits()}
                  description={m.profiles_limits_hint()}
                >
                  <div className="flex flex-col gap-3 rounded-lg border bg-muted/20 p-3.5">
                    <form.AppField name="gateway">
                      {(field) => (
                        <field.SwitchField
                          label={m.profiles_tools()}
                          description={m.profiles_tools_hint()}
                        />
                      )}
                    </form.AppField>
                    <Separator />
                    <form.AppField name="askUser">
                      {(field) => (
                        <field.SwitchField
                          label={m.profiles_ask_user()}
                          description={m.profiles_ask_user_hint()}
                        />
                      )}
                    </form.AppField>
                    <form.AppField name="sandboxMode">
                      {(field) => (
                        <field.ChoiceField
                          label={m.profiles_box()}
                          choices={[
                            {
                              value: 'on_demand',
                              title: m.profiles_lazy(),
                              description: m.profiles_box_hint(),
                            },
                            {
                              value: 'always',
                              title: m.profiles_always(),
                              description: m.profiles_always_hint(),
                            },
                            {
                              value: 'off',
                              title: m.profiles_box_off(),
                              description: m.profiles_off_hint(),
                            },
                          ]}
                        />
                      )}
                    </form.AppField>
                    {sandboxMode !== 'off' && (
                      <>
                        <form.AppField name="tools">
                          {(field) => (
                            <field.ChoiceField
                              label={m.profiles_native()}
                              choices={zNativeTools.options.map((value) => ({
                                value,
                                title: value,
                              }))}
                            />
                          )}
                        </form.AppField>
                        <p className="text-xs text-muted-foreground">
                          {m.profiles_native_hint()}
                        </p>
                        <form.AppField name="sessionBox">
                          {(field) => (
                            <field.SwitchField
                              label={m.profiles_retain()}
                              description={m.profiles_retain_hint()}
                            />
                          )}
                        </form.AppField>
                        {retainBox && (
                          <form.AppField name="sessionBoxIdleMs">
                            {(field) => (
                              <field.NumberField
                                label={m.profiles_idle()}
                                unit="ms"
                                description={m.profiles_idle_hint()}
                              />
                            )}
                          </form.AppField>
                        )}
                      </>
                    )}
                  </div>

                  <FieldSet>
                    <div className="grid gap-4 sm:grid-cols-2">
                      <form.AppField name="deadlineMs">
                        {(field) => (
                          <FieldGroup>
                            <Field orientation="horizontal">
                              <Switch
                                id="no-time-limit"
                                checked={field.state.value === undefined}
                                onCheckedChange={(off) =>
                                  field.handleChange(
                                    off
                                      ? undefined
                                      : (initial.deadlineMs ??
                                          EMPTY.deadlineMs),
                                  )
                                }
                              />
                              <FieldLabel htmlFor="no-time-limit">
                                {m.profiles_no_timeout()}
                              </FieldLabel>
                            </Field>
                            {field.state.value !== undefined && (
                              <field.NumberField
                                label={m.profiles_timeout()}
                                unit="ms"
                                description={m.profiles_timeout_hint()}
                              />
                            )}
                          </FieldGroup>
                        )}
                      </form.AppField>
                      <form.AppField name="maxModelCalls">
                        {(field) => (
                          <FieldGroup>
                            <Field orientation="horizontal">
                              <Switch
                                id="no-call-limit"
                                checked={field.state.value === null}
                                onCheckedChange={(off) =>
                                  field.handleChange(
                                    off
                                      ? null
                                      : (initial.maxModelCalls ??
                                          EMPTY.maxModelCalls),
                                  )
                                }
                              />
                              <FieldLabel htmlFor="no-call-limit">
                                {m.profiles_no_call_limit()}
                              </FieldLabel>
                            </Field>
                            {field.state.value !== null && (
                              <field.NumberField
                                label={m.profiles_max_calls()}
                                description={m.profiles_max_calls_hint()}
                              />
                            )}
                          </FieldGroup>
                        )}
                      </form.AppField>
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
                                      {formatCompactTokenCount(
                                        minMaxOutput.tokens,
                                      )}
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
                    </div>
                  </FieldSet>
                </DialogSection>

                <Separator />

                <Collapsible open={advancedOpen} onOpenChange={setAdvancedOpen}>
                  <div className="flex items-center justify-between gap-2">
                    <div className="flex flex-col gap-0.5">
                      <h3 className="text-sm font-semibold tracking-tight">
                        {m.profiles_advanced()}
                      </h3>
                      <p className="text-xs text-muted-foreground">
                        {m.profiles_advanced_hint()}
                      </p>
                    </div>
                    <CollapsibleTrigger asChild>
                      <Button type="button" variant="ghost" size="sm">
                        <span>
                          {advancedOpen ? m.common_hide() : m.common_edit()}
                        </span>
                        <ChevronDownIcon
                          data-icon="inline-end"
                          className={
                            advancedOpen
                              ? 'rotate-180 transition-transform'
                              : 'transition-transform'
                          }
                        />
                      </Button>
                    </CollapsibleTrigger>
                  </div>
                  <CollapsibleContent className="pt-3">
                    <form.AppField name="advancedText">
                      {(field) => (
                        <field.TextAreaField
                          label={m.profiles_adapter_settings()}
                          description={m.profiles_adapter_hint()}
                        />
                      )}
                    </form.AppField>
                  </CollapsibleContent>
                </Collapsible>
              </>
            );
          }}
        </form.Subscribe>
      </FieldGroup>

      <RejectionAlert rejection={rejection} />

      <DialogFooter>
        <form.AppForm>
          <form.SubmitButton>{m.profiles_publish()}</form.SubmitButton>
        </form.AppForm>
      </DialogFooter>
    </form>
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

  const isCustomChip = useCallback(
    (item: string) => isManualModel(item),
    [isManualModel],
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
      <FieldLabel htmlFor="profile-allowed-models">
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
          isCustomChip={isCustomChip}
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
