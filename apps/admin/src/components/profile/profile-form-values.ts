import { m } from '@/paraglide/messages';
import {
  profileIdSchema,
  zFileGuidance,
  zReasoningEffort,
  zResourceLimits,
  zSandboxMode,
  zNativeTools,
  type zAnomalyAction,
  zAnomalyPolicies,
  zTruncationRecovery,
  type AdminProfile,
} from '@sezzlee/patina-contracts/admin';
import {
  profileModelNameSchema,
  profileSettingsSchema,
  publishProfileRevisionRequestSchema,
} from '@/lib/form-contracts';
import { z } from 'zod';
import {
  parseReasoningEfforts,
  parseReasoningEffortsByModel,
  sanitizeReasoningEffortsByModel,
  selectedProfileModels,
  sortReasoningEfforts,
} from '@/components/profile/model-catalog';
import { RUST_ADAPTER, capabilitiesFor } from '@/lib/adapters';
import { normalizeAsciiDashes, normalizeSlugInput } from '@/lib/identifiers';

function skillNames(text: string) {
  return text
    .split(',')
    .map((name) => name.trim())
    .filter(Boolean);
}

const limitsSchema = publishProfileRevisionRequestSchema.shape.limits;
export const MAX_ALLOWED_MODELS = 50;

export function profileIdFromName(name: string): string {
  return normalizeSlugInput(name)
    .replace(/[^a-z0-9-]/g, '')
    .replace(/-{2,}/g, '-')
    .replace(/^-+/, '')
    .slice(0, 63)
    .replace(/-+$/, '');
}

export function parseObject(text: string): Record<string, unknown> | undefined {
  try {
    const raw: unknown = JSON.parse(text);
    const parsed = z.record(z.string(), z.json()).safeParse(raw);
    return parsed.success ? parsed.data : undefined;
  } catch {
    return undefined;
  }
}

export const formSchema = z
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
    sessionBoxIdleMs: z.union([z.number(), z.nan()]),
    askUser: z.boolean(),
    delegate: profileSettingsSchema.shape.delegate.removeDefault().unwrap(),
    split: profileSettingsSchema.shape.split.removeDefault().unwrap(),
    planning: profileSettingsSchema.shape.planning.removeDefault().unwrap(),
    delegationResources: profileSettingsSchema.shape.delegationResources
      .removeDefault()
      .unwrap(),
    fileGuidance: zFileGuidance.optional(),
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
              name.split(':').length <= 2 &&
              name
                .split(':')
                .every(
                  (part) =>
                    part.length <= 64 && /^[a-z0-9]+(-[a-z0-9]+)*$/.test(part),
                ),
          )
        );
      },
      { error: m.harness_invalid_skills },
    ),
    ...limitsSchema.shape,
    resourceLimits: zResourceLimits.optional(),
    advancedText: z.string(),
  })
  .superRefine((values, context) => {
    const issue = (path: string, message: string) =>
      context.addIssue({ code: 'custom', path: [path], message });
    // An inactive lifetime is omitted from the request, even if its last edit was invalid.
    if (values.sandboxMode !== 'off' && values.sessionBox) {
      const idle = profileSettingsSchema.shape.sessionBoxIdleMs
        .unwrap()
        .safeParse(values.sessionBoxIdleMs);
      if (!idle.success) {
        for (const error of idle.error.issues)
          context.addIssue({ ...error, path: ['sessionBoxIdleMs'] });
      }
    }
    const advanced = parseObject(values.advancedText);
    if (advanced === undefined) {
      issue('advancedText', m.profiles_json());
      return;
    }
    if (
      [
        'delegate',
        'split',
        'planning',
        'delegationResources',
        'sandboxMode',
        'rustBoxRequired',
        'tools',
        'sessionBox',
        'sessionBoxIdleMs',
        'fileGuidance',
        'harness',
        'resourceLimits',
      ].some((key) => key in advanced) ||
      !profileSettingsSchema.safeParse(advanced).success
    ) {
      issue('advancedText', m.profiles_settings_error());
    }
  });

export type FormValues = z.input<typeof formSchema>;

export const EMPTY: FormValues = {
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
  delegate: false,
  split: false,
  planning: false,
  delegationResources: false,
  fileGuidance: undefined,
  anomalies: {},
  requiredSkills: '',
  truncationRecovery: undefined,
  deadlineMs: 600_000,
  maxModelCalls: 1_000,
  maxOutputTokens: 8_192,
  advancedText: '{}',
};

export function fromProfile(profile: AdminProfile): FormValues {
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
    delegate,
    split,
    planning,
    delegationResources,
    fileGuidance,
    harness,
    resourceLimits,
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
    delegate: delegate === true,
    split: split === true,
    planning: planning === true,
    delegationResources: delegationResources === true,
    fileGuidance: zFileGuidance.safeParse(fileGuidance).data,
    anomalies: overrides?.anomalies ?? {},
    requiredSkills: overrides?.mandatorySkills?.join(', ') ?? '',
    truncationRecovery: overrides?.truncationRecovery,
    ...profile.limits,
    resourceLimits: zResourceLimits.optional().parse(resourceLimits),
    advancedText: JSON.stringify(rest, null, 2),
  };
}

export function toRequest(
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
      ...(values.resourceLimits && Object.keys(values.resourceLimits).length
        ? {
            resourceLimits: Object.fromEntries(
              Object.entries(values.resourceLimits).filter(
                (entry): entry is [string, number] => entry[1] !== undefined,
              ),
            ),
          }
        : {}),
      model,
      sandboxMode: values.sandboxMode,
      tools: values.tools,
      ...(values.sandboxMode !== 'off' && values.sessionBox
        ? { sessionBox: true, sessionBoxIdleMs: values.sessionBoxIdleMs }
        : {}),
      askUser: values.askUser,
      delegate: values.delegate,
      split: values.split,
      ...(values.planning ? { planning: true } : {}),
      delegationResources: values.delegationResources,
      ...(values.fileGuidance ? { fileGuidance: values.fileGuidance } : {}),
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
    expectedRevision: current?.revision ?? 0,
    limits: {
      ...(values.deadlineMs === undefined
        ? {}
        : { deadlineMs: values.deadlineMs }),
      maxModelCalls: values.maxModelCalls,
      maxOutputTokens: values.maxOutputTokens,
    },
  };
}
