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
  type ApplicationDetail,
} from '@sezzlee/patina-contracts/admin';
import { useState } from 'react';
import { z } from 'zod';
import { useServerFn } from '@tanstack/react-start';
import { useAppForm } from '@/components/form/form';
import {
  Card,
  CardContent,
  CardDescription,
  CardFooter,
  CardHeader,
  CardTitle,
} from '@/components/ui/card';
import {
  Field,
  FieldContent,
  FieldDescription,
  FieldError,
  FieldGroup,
  FieldLabel,
  FieldLegend,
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

export function SettingsCard({
  application,
}: {
  application: Pick<
    ApplicationDetail,
    | 'id'
    | 'executionPolicyVersion'
    | 'defaultExecutionPolicyVersion'
    | 'settingsVersion'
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
  const update = useServerFn(updateApplication);
  const change = useAdminChange({
    change: update,
    invalidates: [['applications']],
    success: m.applications_settings_saved(),
  });

  const initial = settingsSchema.parse({
    executionPolicyVersion: application.executionPolicyVersion,
    limits: application.limits,
    retention: application.retention,
    attentionTimeoutHours: application.attentionTimeoutHours,
    envelope: application.envelope,
  });
  const form = useAppForm({
    defaultValues: initial,
    validators: { onChange: settingsSchema },
    onSubmit: async ({ value }) => {
      const patch = settingsPatch(initial, value);
      if (!Object.keys(patch).length) return;
      await change.mutateAsync({
        data: {
          applicationId: application.id,
          update: {
            ...patch,
            expectedSettingsVersion: application.settingsVersion,
          },
        },
      });
    },
  });

  return (
    <Card>
      <form
        className="flex flex-col gap-6"
        onSubmit={(event) => {
          event.preventDefault();
          void form.handleSubmit();
        }}
      >
        <CardHeader>
          <CardTitle>{m.applications_settings_title()}</CardTitle>
          <CardDescription>{m.applications_settings_help()}</CardDescription>
        </CardHeader>
        <CardContent>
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
                            version: application.defaultExecutionPolicyVersion,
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
            <FieldSet>
              <FieldLegend>{m.applications_settings_capacity()}</FieldLegend>
              <form.AppField name="limits.maxActiveRuns">
                {(field) => (
                  <field.NumberField
                    label={m.applications_active_limit()}
                    description={m.applications_settings_active_help()}
                  />
                )}
              </form.AppField>
              <form.AppField name="limits.maxInputWaitMs">
                {(field) => (
                  <field.NumberField
                    label={m.applications_input_wait()}
                    unit="ms"
                  />
                )}
              </form.AppField>
              <form.AppField name="limits.maxRunMcpServers">
                {(field) => (
                  <field.NumberField label={m.applications_run_mcp_limit()} />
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
            </FieldSet>
            <FieldSet>
              <FieldLegend>{m.applications_quota()}</FieldLegend>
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
            </FieldSet>
            <FieldSet>
              <FieldLegend>{m.applications_settings_retention()}</FieldLegend>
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
            </FieldSet>
            <FieldSet>
              <FieldLegend>{m.applications_settings_execution()}</FieldLegend>
              <FieldDescription>
                {m.applications_settings_execution_help()}
              </FieldDescription>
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
                          field.handleChange(
                            enabled ? 'full' : 'read-only-shell',
                          )
                        }
                      />
                    )}
                  </>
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
              <form.Field name="envelope.boxNetworkHosts">
                {(field) => (
                  <HostList
                    id="box-network-hosts"
                    label={m.applications_settings_hosts()}
                    description={m.applications_settings_hosts_help()}
                    hosts={field.state.value}
                    invalid={field.state.meta.errors.length > 0}
                    onChange={(hosts) => field.handleChange(hosts)}
                  />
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
            </FieldSet>
          </FieldGroup>
        </CardContent>
        <CardFooter className="justify-end">
          <form.AppForm>
            <form.SubmitButton>{m.common_save()}</form.SubmitButton>
          </form.AppForm>
        </CardFooter>
      </form>
      <GatewayRegistrationForm
        key={application.toolGateway?.name}
        applicationId={application.id}
        gatewayName={application.toolGateway?.name}
      />
    </Card>
  );
}

function GatewayRegistrationForm({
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
    <CardContent
      id="gateway-registration"
      className="scroll-mt-6 border-t pt-4"
    >
      <form
        onSubmit={(event) => {
          event.preventDefault();
          void form.handleSubmit();
        }}
      >
        <FieldSet>
          <FieldLegend>{m.applications_settings_gateway()}</FieldLegend>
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
    </CardContent>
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
