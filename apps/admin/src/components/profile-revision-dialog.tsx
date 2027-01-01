import { ResourceFields } from '@/components/resource-fields';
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
  zFileGuidance,
  zAnomalyAction,
  zAnomalyPolicies,
  zTruncationRecovery,
  type AdminProfile,
} from '@sezzlee/patina-contracts/admin';
import { useStore } from '@tanstack/react-form';
import { useQueryClient } from '@tanstack/react-query';
import { useNavigate } from '@tanstack/react-router';
import { ChevronDownIcon, CircleAlertIcon } from 'lucide-react';
import { useRef, useState, type ReactNode } from 'react';
import { PageSection, UnsavedChangesBar } from '@/components/page-section';
import {
  ModelFields,
  OutputLimitField,
  useModelCatalog,
  type CredentialOption,
} from '@/components/profile/model-fields';
import {
  EMPTY,
  formSchema,
  fromProfile,
  toRequest,
  profileIdFromName,
  parseObject,
} from '@/components/profile/profile-form-values';
import { useServerFn } from '@tanstack/react-start';
import { useAppForm } from '@/components/form/form';
import {
  findMinMaxOutput,
  findUnsupportedEfforts,
  selectedProfileModels,
} from '@/components/profile/model-catalog';
import { RejectionAlert } from '@/components/rejection-alert';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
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
import { Field, FieldGroup, FieldLabel, FieldSet } from '@/components/ui/field';
import { Separator } from '@/components/ui/separator';
import { Switch } from '@/components/ui/switch';
import { publishProfileRevision } from '@/functions/profiles.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { credentialKindOf, RUST_ADAPTER } from '@/lib/adapters';
import { normalizeAsciiDashes, normalizeSlugInput } from '@/lib/identifiers';
import type { AdminRejection } from '@/lib/outcome';
import { credentialModelsQuery } from '@/queries';

export type { CredentialOption } from '@/components/profile/model-fields';

export function NewProfileDialog({
  existingIds,
  credentials,
  trigger,
}: {
  existingIds: ReadonlySet<string>;
  credentials: CredentialOption[];
  trigger: ReactNode;
}) {
  const [open, setOpen] = useState(false);
  const navigate = useNavigate();

  return (
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogTrigger asChild>{trigger}</DialogTrigger>
      <DialogContent className="sm:max-w-xl">
        <DialogHeader>
          <DialogTitle>{m.profiles_new()}</DialogTitle>
          <DialogDescription>{m.profiles_create_hint()}</DialogDescription>
        </DialogHeader>
        {open ? (
          <CreateProfileForm
            existingIds={existingIds}
            credentials={credentials}
            onPublished={(profileId) => {
              setOpen(false);
              void navigate({
                to: '/profiles/$profileId',
                params: { profileId },
              });
            }}
          />
        ) : null}
      </DialogContent>
    </Dialog>
  );
}

export function ProfileEditor({
  profile,
  credentials,
}: {
  profile: AdminProfile;
  credentials: CredentialOption[];
}) {
  const [draftBase, setDraftBase] = useState<AdminProfile>();
  const base = draftBase ?? profile;
  if (profile.adapter !== RUST_ADAPTER) {
    return (
      <Alert>
        <CircleAlertIcon />
        <AlertTitle>{m.profiles_read_only()}</AlertTitle>
        <AlertDescription>
          {m.profiles_summary({
            adapter: profile.adapter,
            revision: profile.revision,
            model:
              typeof profile.settings.model === 'string'
                ? profile.settings.model
                : m.common_none(),
          })}
        </AlertDescription>
      </Alert>
    );
  }
  return (
    <EditProfileForm
      key={base.revision}
      current={base}
      latestRevision={profile.revision}
      onEditingChange={(editing) => setDraftBase(editing ? base : undefined)}
      credentials={credentials}
    />
  );
}

type EditProfileOptions = {
  credentials: CredentialOption[];
  current: AdminProfile;
  onEditingChange: (editing: boolean) => void;
  latestRevision: number;
};

type CreateProfileOptions = {
  credentials: CredentialOption[];
  onPublished: (profileId: string) => void;
  onIdTaken: (profileId: string) => void;
};

export type ProfileFormApi = ReturnType<typeof useProfileForm>['form'];

const CONTEXT_WINDOW_REQUIRED_RE =
  /context window for model (\S+) must be set on the provider key/i;

function describePublishRejection(rejection: AdminRejection): AdminRejection {
  if (rejection.code === 'invalid_request') {
    const match = CONTEXT_WINDOW_REQUIRED_RE.exec(rejection.message);
    if (match?.[1] !== undefined) {
      return {
        ...rejection,
        message: m.profiles_context_window_required({ model: match[1] }),
      };
    }
  }
  return rejection;
}

function useProfileForm(options: EditProfileOptions | CreateProfileOptions) {
  const { credentials } = options;
  const current = 'current' in options ? options.current : undefined;
  const initial = current === undefined ? EMPTY : fromProfile(current);
  const stale =
    'current' in options && options.current.revision !== options.latestRevision;
  const isNew = current === undefined;

  const [advancedOpen, setAdvancedOpen] = useState(false);
  const [rejection, setRejection] = useState<AdminRejection>();
  const [changedByOther, setChangedByOther] = useState(false);
  const queryClient = useQueryClient();

  const publish = useAdminChange({
    change: useServerFn(publishProfileRevision),
    invalidates: [['profiles'], ['applications']],
    quietOn: ['conflict', 'invalid_request'],
    success: isNew ? m.profiles_created() : m.profiles_published_toast(),
  });

  const form = useAppForm({
    defaultValues: initial,
    validators: { onChange: formSchema },

    listeners: {
      onChange: ({ formApi }) => {
        if ('current' in options)
          options.onEditingChange(!formApi.state.isDefaultValue);
        setRejection(undefined);
      },
    },
    onSubmitInvalid: ({ formApi }) => {
      const meta = formApi.state.fieldMeta;
      if (
        meta.advancedText?.errors.length ||
        meta.requiredSkills?.errors.length
      )
        setAdvancedOpen(true);
    },
    onSubmit: async ({ value, formApi }) => {
      if (stale || (!isNew && formApi.state.isDefaultValue)) return;
      const normalizedModel = normalizeAsciiDashes(value.model).trim();
      const activeModels = selectedProfileModels(
        normalizedModel,
        value.allowedModels,
      );

      const query = credentialModelsQuery(value.credentialRef);
      const cached = queryClient.isFetching({ queryKey: query.queryKey })
        ? await queryClient
            .query(query)
            .catch(() => queryClient.getQueryData(query.queryKey))
        : queryClient.getQueryData(query.queryKey);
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
            : (submittedConnection?.models ?? []).map((item) => item.id),
        );
        if (activeModels.some((id) => !discovered.has(id))) {
          return;
        }
      }

      await Promise.all(
        activeModels
          .filter((id) => !latestCatalog.has(id))
          .map(async (id) => {
            const result = await queryClient
              .query(credentialModelsQuery(value.credentialRef, id))
              .catch(() => undefined);
            if (result?.kind === 'found' && result.resolvedModel)
              latestCatalog.set(id, result.resolvedModel);
          }),
      );
      const ceiling = findMinMaxOutput(activeModels, latestCatalog)?.tokens;
      let revisionValues = value;
      if (ceiling !== undefined && value.maxOutputTokens > ceiling) {
        if (!isNew) return;
        revisionValues = { ...value, maxOutputTokens: ceiling };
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
          revision: toRequest(revisionValues, current),
        },
      });
      if (outcome.kind === 'rejected') {
        if (outcome.code !== 'conflict') {
          setRejection(describePublishRejection(outcome));
        } else if ('current' in options) {
          await queryClient.invalidateQueries({ queryKey: ['profiles'] });
          setChangedByOther(true);
        } else {
          options.onIdTaken(value.profileId);
          void formApi.validateField('profileId', 'change');
        }
      } else if ('current' in options) {
        options.onEditingChange(false);
      } else {
        options.onPublished(value.profileId);
      }
    },
  });

  const credentialRef = useStore(
    form.store,
    (state) => state.values.credentialRef,
  );
  const model = useStore(form.store, (state) => state.values.model);
  const allowedModels = useStore(
    form.store,
    (state) => state.values.allowedModels,
  );
  const catalog = useModelCatalog(
    credentialRef,
    selectedProfileModels(normalizeAsciiDashes(model), allowedModels),
  );
  return {
    form,
    catalog,
    initial,
    stale,
    rejection,
    setRejection,
    changedByOther,
    setChangedByOther,
    advancedOpen,
    setAdvancedOpen,
  };
}

function CreateProfileForm({
  existingIds,
  credentials,
  onPublished,
}: Omit<CreateProfileOptions, 'onIdTaken'> & {
  existingIds: ReadonlySet<string>;
}) {
  const takenIds = useRef(new Set<string>());
  const [idEdited, setIdEdited] = useState(false);
  const { form, catalog, rejection } = useProfileForm({
    credentials,
    onPublished,
    onIdTaken: (profileId) => {
      takenIds.current.add(profileId);
      setIdEdited(true);
    },
  });

  const idInvalid = useStore(
    form.store,
    (state) =>
      (state.values.displayName.trim() !== '' &&
        state.values.profileId === '') ||
      (state.fieldMeta.profileId?.errors.length ?? 0) > 0,
  );
  return (
    <form
      className="flex flex-col gap-5"
      onSubmit={(event) => {
        event.preventDefault();
        void form.handleSubmit();
      }}
    >
      <FieldGroup className="gap-5">
        <div className="flex flex-col gap-2">
          <form.AppField
            name="displayName"
            listeners={{
              onChange: ({ value }) => {
                if (!idEdited) {
                  form.setFieldValue('profileId', profileIdFromName(value));
                }
              },
            }}
          >
            {(field) => <field.TextField label={m.common_name()} />}
          </form.AppField>

          <form.AppField
            name="profileId"
            validators={{
              onChange: ({ value }) =>
                existingIds.has(value)
                  ? m.profiles_duplicate()
                  : takenIds.current.has(value)
                    ? m.profiles_id_taken()
                    : undefined,
            }}
          >
            {(field) =>
              idEdited || idInvalid ? (
                // Focusing the field latches it open, so it does not
                // collapse once the operator's edit becomes valid.
                <div onFocusCapture={() => setIdEdited(true)}>
                  <field.TextField
                    label={m.profiles_id()}
                    mono
                    normalize={normalizeSlugInput}
                    invalidMessage={m.profiles_id_error()}
                    description={m.profiles_id_hint()}
                  />
                </div>
              ) : field.state.value === '' ? null : (
                <p className="flex items-center gap-1 text-xs text-muted-foreground">
                  {m.profiles_id_preview()}
                  <span className="font-mono-literal text-foreground">
                    {field.state.value}
                  </span>
                  <Button
                    type="button"
                    variant="link"
                    size="sm"
                    className="h-auto px-1 text-xs"
                    onClick={() => setIdEdited(true)}
                  >
                    {m.common_edit()}
                  </Button>
                </p>
              )
            }
          </form.AppField>
        </div>
        <ModelFields form={form} catalog={catalog} credentials={credentials} />
      </FieldGroup>
      <RejectionAlert rejection={rejection} />
      <DialogFooter>
        <form.AppForm>
          <form.SubmitButton>{m.profiles_create()}</form.SubmitButton>
        </form.AppForm>
      </DialogFooter>
    </form>
  );
}

function EditProfileForm({
  current,
  credentials,
  onEditingChange,
  latestRevision,
}: EditProfileOptions) {
  const {
    form,
    catalog,
    initial,
    stale,
    rejection,
    setRejection,
    changedByOther,
    setChangedByOther,
    advancedOpen,
    setAdvancedOpen,
  } = useProfileForm({ current, credentials, onEditingChange, latestRevision });
  const sandboxMode = useStore(form.store, (state) => state.values.sandboxMode);
  const retainBox = useStore(form.store, (state) => state.values.sessionBox);

  return (
    <form
      noValidate
      className="flex flex-col gap-5"
      onSubmit={(event) => {
        event.preventDefault();
        void form.handleSubmit();
      }}
    >
      <FieldGroup className="gap-0 divide-y">
        <PageSection
          title={m.profiles_display_name()}
          description={m.profiles_display_name_hint()}
        >
          <form.AppField name="displayName">
            {(field) => (
              <field.TextField
                labelClassName="sr-only"
                label={m.profiles_display_name()}
              />
            )}
          </form.AppField>
        </PageSection>
        <ModelFields
          form={form}
          catalog={catalog}
          credentials={credentials}
          initialConnection={initial.credentialRef}
        />
        <PageSection
          title={m.profiles_capabilities()}
          description={m.profiles_capabilities_hint()}
        >
          <div className="flex flex-col gap-4">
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
            <form.AppField name="delegate">
              {(field) => (
                <field.SwitchField
                  label={m.profiles_delegate()}
                  description={m.profiles_delegate_hint()}
                />
              )}
            </form.AppField>
            <form.AppField name="split">
              {(field) => (
                <field.SwitchField
                  label={m.profiles_split()}
                  description={m.profiles_split_hint()}
                />
              )}
            </form.AppField>
            <form.AppField name="planning">
              {(field) => (
                <field.SwitchField
                  disabled
                  label={m.profiles_planning()}
                  description={m.profiles_planning_hint()}
                />
              )}
            </form.AppField>
            <form.AppField name="delegationResources">
              {(field) => (
                <field.SwitchField
                  label={m.profiles_delegation_resources()}
                  description={m.profiles_delegation_resources_hint()}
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
                        unit={m.profiles_unit_hours()}
                        scale={3_600_000}
                        description={m.profiles_idle_hint()}
                      />
                    )}
                  </form.AppField>
                )}
              </>
            )}
          </div>
        </PageSection>
        <PageSection
          title={m.profiles_limits()}
          description={m.profiles_limits_hint()}
        >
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
                              : (initial.deadlineMs ?? EMPTY.deadlineMs),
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
                        unit={m.profiles_unit_minutes()}
                        scale={60_000}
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
                              : (initial.maxModelCalls ?? EMPTY.maxModelCalls),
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

              <OutputLimitField form={form} catalog={catalog} />
            </div>
          </FieldSet>
        </PageSection>

        <PageSection
          title={m.profiles_advanced()}
          description={m.profiles_advanced_hint()}
        >
          <Collapsible open={advancedOpen} onOpenChange={setAdvancedOpen}>
            <CollapsibleTrigger asChild>
              <Button type="button" variant="outline" size="sm">
                <span>{advancedOpen ? m.common_hide() : m.common_show()}</span>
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
            <CollapsibleContent
              forceMount
              className="flex flex-col gap-6 pt-4 data-[state=closed]:hidden"
            >
              <div className="flex flex-col gap-3">
                <div className="flex flex-col gap-0.5">
                  <h3 className="text-sm font-medium">{m.harness_title()}</h3>
                  <p className="text-xs text-muted-foreground">
                    {m.harness_help()}
                  </p>
                </div>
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
                                value === 'report' &&
                                  kind !== 'unchanged_round' &&
                                  initial.anomalies[kind] === undefined
                                  ? undefined
                                  : zAnomalyAction.safeParse(value).data,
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
                              value === 'once' &&
                                initial.truncationRecovery === undefined
                                ? undefined
                                : zTruncationRecovery.parse(value),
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
              </div>
              <form.Field name="resourceLimits">
                {(field) => (
                  <fieldset className="space-y-3">
                    <legend className="text-sm font-medium">
                      {m.ledger_profile()}
                    </legend>
                    <p className="text-sm text-muted-foreground">
                      {m.ledger_profile_help()}
                    </p>
                    <ResourceFields
                      value={field.state.value ?? {}}
                      onChange={(value) => field.handleChange(value)}
                    />
                  </fieldset>
                )}
              </form.Field>
              <form.Field name="fileGuidance">
                {(field) => (
                  <Field>
                    <FieldLabel htmlFor={field.name}>
                      {m.profiles_file_guidance()}
                    </FieldLabel>
                    <Select
                      value={field.state.value ?? 'default'}
                      onValueChange={(value) =>
                        field.handleChange(
                          value === 'default'
                            ? undefined
                            : zFileGuidance.parse(value),
                        )
                      }
                    >
                      <SelectTrigger id={field.name} className="w-full">
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        <SelectGroup>
                          <SelectItem value="default">
                            {m.profiles_file_guidance_default()}
                          </SelectItem>
                          <SelectItem value="instruction">
                            {m.profiles_file_guidance_instruction()}
                          </SelectItem>
                          <SelectItem value="neutral">
                            {m.profiles_file_guidance_neutral()}
                          </SelectItem>
                          <SelectItem value="none">
                            {m.profiles_file_guidance_none()}
                          </SelectItem>
                        </SelectGroup>
                      </SelectContent>
                    </Select>
                    <p className="text-xs text-muted-foreground">
                      {m.profiles_file_guidance_hint()}
                    </p>
                  </Field>
                )}
              </form.Field>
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
        </PageSection>
      </FieldGroup>
      <form.Subscribe selector={(s) => !s.isDefaultValue}>
        {(dirty) =>
          dirty ? (
            <>
              <RejectionAlert rejection={rejection} />
              {changedByOther ? (
                <Alert variant="destructive">
                  <CircleAlertIcon />
                  <AlertDescription>
                    {m.profiles_changed_by_other({
                      latest: String(latestRevision),
                    })}
                  </AlertDescription>
                </Alert>
              ) : null}
              <UnsavedChangesBar
                message={
                  stale ? m.profiles_newer_revision() : m.profiles_unpublished()
                }
                discardLabel={m.profiles_discard()}
                onDiscard={() => {
                  form.reset();
                  onEditingChange(false);
                  setRejection(undefined);
                  setChangedByOther(false);
                }}
                submit={
                  stale ? null : (
                    <form.AppForm>
                      <form.SubmitButton>
                        {m.profiles_publish()}
                      </form.SubmitButton>
                    </form.AppForm>
                  )
                }
              />
            </>
          ) : null
        }
      </form.Subscribe>
    </form>
  );
}
