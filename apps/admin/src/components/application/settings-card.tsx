import { ResourceFields, ServiceFields } from '@/components/resource-fields';
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  applicationEnvelopeSchema,
  applicationLimitsSchema,
  applicationRetentionSchema,
  applicationSchema,
  zExecutionPolicyVersion,
  zRootDefaults,
  type ApplicationDetail,
} from '@sezzlee/patina-contracts/admin';
import { useState } from 'react';
import { z } from 'zod';
import { useServerFn } from '@tanstack/react-start';
import { CostInput } from '@/components/costs/money-fields';
import { costBudgetsQuery } from '@/queries';
import { useAppForm } from '@/components/form/form';
import { PageSection, UnsavedChangesBar } from '@/components/page-section';
import { Button } from '@/components/ui/button';
import {
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
} from '@/components/ui/collapsible';
import { ChevronDownIcon } from 'lucide-react';
import {
  Field,
  FieldContent,
  FieldDescription,
  FieldError,
  FieldGroup,
  FieldLabel,
  FieldSet,
} from '@/components/ui/field';
import { Input } from '@/components/ui/input';
import { Switch } from '@/components/ui/switch';
import { Textarea } from '@/components/ui/textarea';
import { updateApplication } from '@/functions/applications.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { toolGatewayRegistrationSchema } from '@/lib/form-contracts';
import { formatNumber } from '@/lib/format';
import { m } from '@/paraglide/messages';
import { settingsPatch } from './settings-patch';

// The form starts with every stored value. Only changed groups go on the wire.
const settingsSchema = z.strictObject({
  rootDefaults: zRootDefaults.optional(),
  monthlyBudgetUsd: applicationSchema.shape.monthlyBudgetUsd.refine(
    (amount) => amount === null || Number(amount) > 0,
  ),
  executionPolicyVersion: zExecutionPolicyVersion.nullable(),
  limits: applicationLimitsSchema.safeExtend({
    maxRunMcpServers: applicationLimitsSchema.shape.maxRunMcpServers.unwrap(),
    maxActiveWorkflowRuns:
      applicationLimitsSchema.shape.maxActiveWorkflowRuns.unwrap(),
    weight: applicationLimitsSchema.shape.weight.unwrap(),
    workflowCreditLimit:
      applicationLimitsSchema.shape.workflowCreditLimit.unwrap(),
  }),
  retention: applicationRetentionSchema,
  attentionTimeoutHours: applicationSchema.shape.attentionTimeoutHours,
  envelope: applicationEnvelopeSchema,
});

const DEFAULT_TENANT_LIMIT = 1;
const DEFAULT_TENANT_QUEUE_LIMIT = 10;
const DEFAULT_QUOTA = { runs: 100, windowSeconds: 3_600 };

export function ApplicationSettings({
  application,
  onEditingChange,
}: {
  onEditingChange: (editing: boolean) => void;
  application: Pick<
    ApplicationDetail,
    | 'id'
    | 'rootDefaults'
    | 'executionPolicyVersion'
    | 'defaultExecutionPolicyVersion'
    | 'settingsVersion'
    | 'monthlyBudgetUsd'
    | 'limits'
    | 'retention'
    | 'attentionTimeoutHours'
    | 'envelope'
  > & {
    toolGateway?: Pick<
      NonNullable<ApplicationDetail['toolGateway']>,
      'name'
    > | null;
  };
}) {
  const [hostReset, setHostReset] = useState(0);
  const [advancedOpen, setAdvancedOpen] = useState(false);
  const update = useServerFn(updateApplication);
  const change = useAdminChange({
    change: update,
    invalidates: [['applications'], costBudgetsQuery.queryKey],
    success: m.applications_settings_saved(),
  });

  const initial = settingsSchema.parse({
    monthlyBudgetUsd: application.monthlyBudgetUsd,
    rootDefaults: application.rootDefaults ?? undefined,
    executionPolicyVersion: application.executionPolicyVersion,
    limits: application.limits,
    retention: application.retention,
    attentionTimeoutHours: application.attentionTimeoutHours,
    envelope: application.envelope,
  });
  const form = useAppForm({
    defaultValues: initial,
    validators: { onChange: settingsSchema },
    listeners: {
      onChange: ({ formApi }) => onEditingChange(!formApi.state.isDefaultValue),
    },
    onSubmitInvalid: ({ formApi }) => {
      const meta = formApi.state.fieldMeta;
      if (
        meta.executionPolicyVersion?.errors.length ||
        meta['limits.weight']?.errors.length ||
        meta['limits.maxActiveRunsPerTenant']?.errors.length ||
        meta['limits.maxQueuedRunsPerTenant']?.errors.length ||
        meta['limits.maxActiveWorkflowRuns']?.errors.length ||
        meta['limits.workflowCreditLimit']?.errors.length ||
        meta['limits.maxRunMcpServers']?.errors.length
      )
        setAdvancedOpen(true);
    },
    onSubmit: async ({ value }) => {
      const patch = settingsPatch(initial, value);
      if (initial.monthlyBudgetUsd !== value.monthlyBudgetUsd) {
        patch.monthlyBudgetUsd = value.monthlyBudgetUsd;
      }
      if (!Object.keys(patch).length) return;
      const outcome = await change.mutateAsync({
        data: {
          applicationId: application.id,
          update: {
            ...patch,
            expectedSettingsVersion: application.settingsVersion,
          },
        },
      });
      if (outcome.kind === 'done') onEditingChange(false);
    },
  });

  return (
    <form
      noValidate
      className="flex flex-col"
      onSubmit={(event) => {
        event.preventDefault();
        void form.handleSubmit();
      }}
    >
      <div className="divide-y">
        <PageSection
          id="permissions"
          title={m.applications_section_permissions()}
          description={m.applications_section_permissions_help()}
        >
          <FieldGroup>
            <form.Field name="envelope.allowSubscription">
              {(field) => (
                <OptionalToggle
                  id="allow-subscription"
                  label={m.applications_settings_subscriptions()}
                  description={m.applications_settings_subscriptions_help()}
                  enabled={field.state.value}
                  onChange={(enabled) => field.handleChange(enabled)}
                />
              )}
            </form.Field>
            <form.Field name="envelope.maxWebSearch">
              {(field) => (
                <>
                  <OptionalToggle
                    id="web-search"
                    label={m.applications_settings_search()}
                    description={m.applications_settings_search_help()}
                    enabled={field.state.value !== 'off'}
                    onChange={(enabled) =>
                      field.handleChange(enabled ? 'cached' : 'off')
                    }
                  />
                  {field.state.value === 'off' ? null : (
                    <OptionalToggle
                      id="web-search-live"
                      label={m.applications_settings_live()}
                      description={m.applications_settings_live_help()}
                      enabled={field.state.value === 'live'}
                      onChange={(enabled) =>
                        field.handleChange(enabled ? 'live' : 'cached')
                      }
                    />
                  )}
                </>
              )}
            </form.Field>
            <form.Field name="envelope.maxNativeTools">
              {(field) => (
                <>
                  <OptionalToggle
                    id="native-shell"
                    label={m.applications_settings_read_shell()}
                    description={m.applications_settings_read_shell_help()}
                    enabled={field.state.value !== 'none'}
                    onChange={(enabled) =>
                      field.handleChange(enabled ? 'read-only-shell' : 'none')
                    }
                  />
                  {field.state.value === 'none' ? null : (
                    <OptionalToggle
                      id="native-full-shell"
                      label={m.applications_settings_full_shell()}
                      description={m.applications_settings_full_shell_help()}
                      enabled={field.state.value === 'full'}
                      onChange={(enabled) =>
                        field.handleChange(enabled ? 'full' : 'read-only-shell')
                      }
                    />
                  )}
                </>
              )}
            </form.Field>
            <form.Field name="envelope.boxNetworkPackageSources">
              {(field) => (
                <OptionalToggle
                  id="box-network-package-sources"
                  label={m.applications_settings_packages()}
                  description={m.applications_settings_packages_help()}
                  enabled={field.state.value}
                  onChange={(enabled) => field.handleChange(enabled)}
                />
              )}
            </form.Field>
            <form.Field name="envelope.boxNetworkHosts">
              {(field) => (
                <HostList
                  key={hostReset}
                  id="box-network-hosts"
                  label={m.applications_settings_hosts()}
                  description={m.applications_settings_hosts_help()}
                  hosts={field.state.value}
                  invalid={field.state.meta.errors.length > 0}
                  onChange={(hosts) => field.handleChange(hosts)}
                />
              )}
            </form.Field>
            <form.Field name="envelope.allowApprovalForwarding">
              {(field) => (
                <OptionalToggle
                  id="allow-approval-forwarding"
                  label={m.applications_settings_approvals()}
                  description={m.applications_settings_approvals_help()}
                  enabled={field.state.value}
                  onChange={(enabled) => field.handleChange(enabled)}
                />
              )}
            </form.Field>
            <form.Field name="envelope.catalogManagement">
              {(field) => (
                <OptionalToggle
                  id="catalog-management"
                  label={m.catalog_management()}
                  description={m.catalog_management_help()}
                  enabled={field.state.value}
                  onChange={(enabled) => field.handleChange(enabled)}
                />
              )}
            </form.Field>
          </FieldGroup>
        </PageSection>
        <PageSection
          id="capacity"
          title={m.applications_section_capacity()}
          description={m.applications_section_capacity_help()}
        >
          <FieldGroup>
            <form.Field name="monthlyBudgetUsd">
              {(field) => (
                <CostInput
                  label={m.budget_monthly()}
                  description={m.budget_help()}
                  error={
                    field.state.meta.errors.length > 0
                      ? m.budget_invalid()
                      : undefined
                  }
                  name={field.name}
                  inputMode="decimal"
                  className="max-w-xs tabular-nums"
                  value={field.state.value ?? ''}
                  onBlur={field.handleBlur}
                  onChange={(event) =>
                    field.handleChange(
                      event.currentTarget.value.replace(',', '.') || null,
                    )
                  }
                />
              )}
            </form.Field>
            <div className="grid gap-4 sm:grid-cols-2">
              <form.AppField name="limits.maxActiveRuns">
                {(field) => (
                  <field.NumberField
                    label={m.applications_active_limit()}
                    description={m.applications_settings_active_help()}
                  />
                )}
              </form.AppField>
              <form.AppField name="limits.maxQueuedRuns">
                {(field) => (
                  <field.NumberField
                    label={m.applications_settings_queue()}
                    description={m.applications_settings_queue_help()}
                  />
                )}
              </form.AppField>
              <form.AppField name="limits.maxInputWaitMs">
                {(field) => (
                  <field.NumberField
                    label={m.applications_input_wait()}
                    unit={m.profiles_unit_minutes()}
                    scale={60_000}
                  />
                )}
              </form.AppField>
              <form.AppField name="envelope.maxGatewayToolTimeoutSeconds">
                {(field) => (
                  <field.NumberField
                    label={m.applications_settings_wait()}
                    unit={m.unit_seconds()}
                    description={m.applications_settings_wait_help({
                      limit: formatNumber(3600),
                    })}
                  />
                )}
              </form.AppField>
            </div>
            <form.Field name="limits.runQuota">
              {(field) => (
                <>
                  <OptionalToggle
                    id="run-quota"
                    label={m.applications_settings_quota()}
                    description={m.applications_settings_quota_help()}
                    enabled={field.state.value !== null}
                    onChange={(enabled) =>
                      field.handleChange(enabled ? DEFAULT_QUOTA : null)
                    }
                  />
                  {field.state.value === null ? null : (
                    <div className="grid gap-4 sm:grid-cols-2">
                      <form.AppField name="limits.runQuota.runs">
                        {(quotaField) => (
                          <quotaField.NumberField
                            label={m.applications_settings_count()}
                          />
                        )}
                      </form.AppField>
                      <form.AppField name="limits.runQuota.windowSeconds">
                        {(quotaField) => (
                          <quotaField.NumberField
                            label={m.applications_settings_window()}
                            unit={m.unit_seconds()}
                            description={m.applications_settings_window_help()}
                          />
                        )}
                      </form.AppField>
                    </div>
                  )}
                </>
              )}
            </form.Field>
          </FieldGroup>
        </PageSection>
        <PageSection
          id="retention"
          title={m.applications_settings_retention()}
          description={m.applications_section_retention_help()}
        >
          <div className="grid gap-4 sm:grid-cols-3">
            <form.AppField name="retention.eventRetentionDays">
              {(field) => (
                <field.NumberField
                  label={m.applications_settings_events()}
                  unit={m.unit_days()}
                  description={m.applications_settings_events_help()}
                />
              )}
            </form.AppField>
            <form.AppField name="retention.runRetentionDays">
              {(field) => (
                <field.NumberField
                  label={m.applications_settings_runs()}
                  unit={m.unit_days()}
                  description={m.applications_settings_runs_help()}
                />
              )}
            </form.AppField>
            <form.AppField name="attentionTimeoutHours">
              {(field) => (
                <field.NumberField
                  label={m.applications_settings_decision()}
                  unit={m.unit_hours()}
                  description={m.applications_settings_decision_help()}
                />
              )}
            </form.AppField>
          </div>
        </PageSection>
        <PageSection
          id="advanced"
          title={m.profiles_advanced()}
          description={m.applications_section_advanced_help()}
        >
          <Collapsible open={advancedOpen} onOpenChange={setAdvancedOpen}>
            <CollapsibleTrigger asChild>
              <Button type="button" variant="outline" size="sm">
                {advancedOpen ? m.common_hide() : m.common_show()}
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
              className="pt-4 data-[state=closed]:hidden"
            >
              <FieldGroup>
                <form.Field name="executionPolicyVersion">
                  {(field) => (
                    <Field>
                      <FieldLabel htmlFor="execution-policy">
                        {m.policy_pin()}
                      </FieldLabel>
                      <Select
                        value={field.state.value ?? 'inherit'}
                        onValueChange={(value) =>
                          field.handleChange(
                            value === 'inherit'
                              ? null
                              : zExecutionPolicyVersion.parse(value),
                          )
                        }
                      >
                        <SelectTrigger id="execution-policy" className="w-full">
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                          <SelectGroup>
                            <SelectItem value="inherit">
                              {m.policy_inherit({
                                version:
                                  application.defaultExecutionPolicyVersion,
                              })}
                            </SelectItem>
                            {zExecutionPolicyVersion.options.map((version) => (
                              <SelectItem key={version} value={version}>
                                {version}
                              </SelectItem>
                            ))}
                          </SelectGroup>
                        </SelectContent>
                      </Select>
                      <FieldDescription>{m.policy_help()}</FieldDescription>
                    </Field>
                  )}
                </form.Field>
                <form.Field name="rootDefaults">
                  {(field) => (
                    <fieldset className="space-y-3">
                      <legend className="text-sm font-medium">
                        {m.ledger_defaults()}
                      </legend>
                      <p className="text-sm text-muted-foreground">
                        {m.ledger_defaults_help()}
                      </p>
                      <ResourceFields
                        value={field.state.value?.limits ?? {}}
                        onChange={(limits) =>
                          field.handleChange({ ...field.state.value, limits })
                        }
                      />
                      <ServiceFields
                        value={field.state.value ?? { limits: {} }}
                        onChange={(value) => field.handleChange(value)}
                      />
                    </fieldset>
                  )}
                </form.Field>
                <form.AppField name="limits.weight">
                  {(field) => (
                    <field.NumberField
                      label={m.applications_settings_weight()}
                      description={m.applications_settings_weight_help()}
                    />
                  )}
                </form.AppField>
                <form.Field name="limits.maxActiveRunsPerTenant">
                  {(field) => (
                    <>
                      <OptionalToggle
                        id="tenant-limit"
                        label={m.applications_tenant_limit()}
                        description={m.applications_settings_tenant_help()}
                        enabled={field.state.value !== null}
                        onChange={(enabled) =>
                          field.handleChange(
                            enabled ? DEFAULT_TENANT_LIMIT : null,
                          )
                        }
                      />
                      {field.state.value === null ? null : (
                        <form.AppField name="limits.maxActiveRunsPerTenant">
                          {(tenantField) => (
                            <tenantField.NumberField
                              label={m.applications_settings_tenant_active()}
                            />
                          )}
                        </form.AppField>
                      )}
                    </>
                  )}
                </form.Field>
                <form.Field name="limits.maxQueuedRunsPerTenant">
                  {(field) => (
                    <>
                      <OptionalToggle
                        id="tenant-queue-limit"
                        label={m.applications_settings_tenant_queue_limit()}
                        description={m.applications_settings_tenant_queue_help()}
                        enabled={field.state.value !== null}
                        onChange={(enabled) =>
                          field.handleChange(
                            enabled ? DEFAULT_TENANT_QUEUE_LIMIT : null,
                          )
                        }
                      />
                      {field.state.value === null ? null : (
                        <form.AppField name="limits.maxQueuedRunsPerTenant">
                          {(tenantField) => (
                            <tenantField.NumberField
                              label={m.applications_settings_tenant_queued()}
                            />
                          )}
                        </form.AppField>
                      )}
                    </>
                  )}
                </form.Field>
                <form.AppField name="limits.maxActiveWorkflowRuns">
                  {(field) => (
                    <field.NumberField
                      label={m.applications_settings_workflows()}
                      description={m.applications_settings_workflows_help()}
                    />
                  )}
                </form.AppField>
                <form.Field name="limits.workflowCreditLimit">
                  {(field) => (
                    <>
                      <OptionalToggle
                        id="workflow-credit-limit"
                        label={m.applications_workflow_credit_limit()}
                        description={m.applications_workflow_credit_help()}
                        enabled={field.state.value !== null}
                        onChange={(enabled) =>
                          field.handleChange(
                            enabled
                              ? (application.limits.workflowCreditLimit ?? 1)
                              : null,
                          )
                        }
                      />
                      {field.state.value !== null && (
                        <form.AppField name="limits.workflowCreditLimit">
                          {(credit) => (
                            <credit.NumberField
                              label={m.applications_workflow_credit_amount()}
                            />
                          )}
                        </form.AppField>
                      )}
                    </>
                  )}
                </form.Field>
                <form.AppField name="limits.maxRunMcpServers">
                  {(field) => (
                    <field.NumberField label={m.applications_run_mcp_limit()} />
                  )}
                </form.AppField>
              </FieldGroup>
            </CollapsibleContent>
          </Collapsible>
        </PageSection>
      </div>
      <form.Subscribe selector={(state) => !state.isDefaultValue}>
        {(dirty) =>
          dirty ? (
            <UnsavedChangesBar
              message={m.applications_unsaved()}
              discardLabel={m.profiles_discard()}
              onDiscard={() => {
                form.reset();
                setHostReset((count) => count + 1);
                onEditingChange(false);
              }}
              submit={
                <form.AppForm>
                  <form.SubmitButton>{m.common_save()}</form.SubmitButton>
                </form.AppForm>
              }
            />
          ) : null
        }
      </form.Subscribe>
    </form>
  );
}

export function GatewayRegistrationForm({
  applicationId,
  gatewayName,
}: {
  applicationId: ApplicationDetail['id'];
  gatewayName: string | undefined;
}) {
  const change = useAdminChange({
    change: useServerFn(updateApplication),
    invalidates: [['applications']],
    success: m.applications_settings_gateway_saved(),
  });
  const form = useAppForm({
    defaultValues: { name: gatewayName ?? '', url: '' },
    validators: { onChange: toolGatewayRegistrationSchema },
    onSubmit: async ({ value, formApi }) => {
      const outcome = await change.mutateAsync({
        data: { applicationId, update: { toolGateway: value } },
      });
      if (outcome.kind === 'done') {
        formApi.reset({ name: value.name, url: '' });
      }
    },
  });

  return (
    <div id="gateway-registration" className="scroll-mt-6">
      <form
        onSubmit={(event) => {
          event.preventDefault();
          void form.handleSubmit();
        }}
      >
        <FieldSet>
          <form.AppField name="name">
            {(field) => (
              <field.TextField
                label={m.applications_settings_gateway_name()}
                invalidMessage={m.applications_settings_gateway_name_invalid()}
              />
            )}
          </form.AppField>
          <form.Field name="url">
            {(field) => (
              <Field data-invalid={!field.state.meta.isValid || undefined}>
                <FieldLabel htmlFor="gateway-url">
                  {m.applications_settings_gateway_url()}
                </FieldLabel>
                <Input
                  id="gateway-url"
                  name={field.name}
                  type="password"
                  autoComplete="off"
                  value={field.state.value}
                  onBlur={field.handleBlur}
                  onChange={(event) => field.handleChange(event.target.value)}
                  aria-invalid={!field.state.meta.isValid || undefined}
                  aria-describedby="gateway-url-description"
                />
                <FieldDescription id="gateway-url-description">
                  {m.applications_settings_gateway_url_help()}
                </FieldDescription>
                {!field.state.meta.isValid && (
                  <FieldError>
                    {m.applications_settings_gateway_url_invalid()}
                  </FieldError>
                )}
              </Field>
            )}
          </form.Field>
          <div className="flex justify-end">
            <form.AppForm>
              <form.SubmitButton>
                {m.applications_settings_gateway_save()}
              </form.SubmitButton>
            </form.AppForm>
          </div>
        </FieldSet>
      </form>
    </div>
  );
}

function OptionalToggle({
  id,
  label,
  description,
  enabled,
  onChange,
}: {
  id: string;
  label: string;
  description: string;
  enabled: boolean;
  onChange: (enabled: boolean) => void;
}) {
  return (
    <Field orientation="horizontal">
      <FieldContent>
        <FieldLabel htmlFor={id}>{label}</FieldLabel>
        <FieldDescription>{description}</FieldDescription>
      </FieldContent>
      <Switch id={id} checked={enabled} onCheckedChange={onChange} />
    </Field>
  );
}

function HostList({
  id,
  label,
  description,
  hosts,
  invalid,
  onChange,
}: {
  id: string;
  label: string;
  description: string;
  hosts: readonly string[];
  invalid: boolean;
  onChange: (hosts: string[]) => void;
}) {
  // The text is kept as typed: rebuilding it from the parsed list would eat
  // the line break that starts the next entry.
  const [text, setText] = useState(() => hosts.join('\n'));
  return (
    <Field data-invalid={invalid || undefined}>
      <FieldLabel htmlFor={id}>{label}</FieldLabel>
      <Textarea
        id={id}
        value={text}
        onChange={(event) => {
          setText(event.target.value);
          onChange(
            event.target.value
              .split('\n')
              .map((line) => line.trim().toLowerCase())
              .filter((line) => line !== ''),
          );
        }}
        aria-invalid={invalid || undefined}
        className="min-h-24 font-mono"
        spellCheck={false}
      />
      <FieldDescription>{description}</FieldDescription>
    </Field>
  );
}
