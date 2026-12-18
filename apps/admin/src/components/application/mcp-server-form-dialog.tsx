import type { ApplicationId } from '@sezzlee/patina-contracts/admin';
import { useQueryClient } from '@tanstack/react-query';
import { useServerFn } from '@tanstack/react-start';
import {
  AlertTriangleIcon,
  ChevronDownIcon,
  PencilIcon,
  PlusIcon,
  RadarIcon,
  Trash2Icon,
} from 'lucide-react';
import { useRef, useState } from 'react';
import { toast } from 'sonner';
import { z } from 'zod';
import { useAppForm } from '@/components/form/form';
import { Alert, AlertDescription } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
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
import { FieldGroup } from '@/components/ui/field';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { Spinner } from '@/components/ui/spinner';
import { Switch } from '@/components/ui/switch';
import {
  configureApplicationMcpServerOAuth,
  createApplicationMcpServer,
  probeApplicationMcpServer,
  putApplicationMcpServerSecretHeaders,
  updateApplicationMcpServer,
} from '@/functions/applications.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import {
  newMcpServerSchema,
  probeMcpServerSchema,
  putMcpSecretHeadersSchema,
} from '@/lib/form-contracts';
import { m } from '@/paraglide/messages';
import {
  ALL_MCP_AUTH_MODES,
  authModeLabel,
  headerInputs,
  mcpServersQueryKey,
  newHeaderRowDraft,
  parseToolNames,
  type HeaderRowDraft,
  type McpAuthModeValue,
  type McpProbeResult,
  type McpServer,
} from './mcp-server-types';

const MAX_HEADERS = 16;

const serverFormSchema = z.object({
  name: newMcpServerSchema.shape.name,
  url: newMcpServerSchema.shape.url,
  tools: z.string().max(128 * (512 + 2)),
  maxConcurrentCalls: newMcpServerSchema.shape.maxConcurrentCalls
    .unwrap()
    .unwrap(),
});

function probeAuthLabel(auth: McpProbeResult['auth']): string {
  switch (auth) {
    case 'none':
      return m.applications_mcp_probe_auth_none();
    case 'oauth':
      return m.applications_mcp_probe_auth_oauth();
    case 'headers_required':
      return m.applications_mcp_probe_auth_headers_required();
    default:
      return m.applications_mcp_probe_auth_unknown();
  }
}

function toggleMode(
  current: readonly McpAuthModeValue[],
  mode: McpAuthModeValue,
  checked: boolean,
): McpAuthModeValue[] {
  if (checked) {
    return current.includes(mode) ? [...current] : [...current, mode];
  }
  const next = current.filter((item) => item !== mode);
  return next.length > 0 ? next : [...current];
}

export function AddMcpServerDialog({
  applicationId,
}: {
  applicationId: ApplicationId;
}) {
  const queryClient = useQueryClient();
  const [open, setOpen] = useState(false);
  const [probeHeadersOpen, setProbeHeadersOpen] = useState(false);
  const [probeHeaders, setProbeHeaders] = useState<HeaderRowDraft[]>([
    newHeaderRowDraft(),
  ]);
  const [probeResult, setProbeResult] = useState<McpProbeResult | null>(null);
  const [authModes, setAuthModes] = useState<McpAuthModeValue[]>([
    'caller_bearer',
  ]);
  const [secretHeaders, setSecretHeaders] = useState<HeaderRowDraft[]>([
    newHeaderRowDraft(),
  ]);
  const [allowWrites, setAllowWrites] = useState(false);
  const [selectedTools, setSelectedTools] = useState<string[]>([]);

  const probe = useServerFn(probeApplicationMcpServer);
  const [testing, setTesting] = useState(false);
  const probeVersion = useRef(0);
  const clearProbe = () => {
    probeVersion.current += 1;
    setProbeResult(null);
    setTesting(false);
  };
  const createServer = useServerFn(createApplicationMcpServer);
  const putSecretHeaders = useServerFn(putApplicationMcpServerSecretHeaders);
  const configureOAuth = useServerFn(configureApplicationMcpServerOAuth);
  const patchServer = useServerFn(updateApplicationMcpServer);
  const [submitting, setSubmitting] = useState(false);

  const resetDialog = () => {
    setProbeHeadersOpen(false);
    setProbeHeaders([newHeaderRowDraft()]);
    clearProbe();
    setAuthModes(['caller_bearer']);
    setSecretHeaders([newHeaderRowDraft()]);
    setAllowWrites(false);
    setSelectedTools([]);
  };

  const form = useAppForm({
    defaultValues: { name: '', url: '', tools: '', maxConcurrentCalls: 4 },
    validators: { onChange: serverFormSchema },
    onSubmit: async ({ value, formApi }) => {
      if (testing || submitting) return;
      const wantSecret = authModes.includes('application_secret');
      const wantOAuth = authModes.includes('oauth_connection');
      const secretBody = putMcpSecretHeadersSchema.safeParse({
        headers: headerInputs(secretHeaders),
      });
      if (wantSecret && !secretBody.success) {
        toast.error(m.applications_mcp_headers_incomplete());
        return;
      }

      setSubmitting(true);
      let added = false;
      try {
        const tools = parseToolNames(value.tools);
        const directModes = authModes.filter(
          (mode): mode is 'caller_bearer' | 'none' =>
            mode === 'caller_bearer' || mode === 'none',
        );
        const initialAuthModes: McpAuthModeValue[] =
          directModes.length > 0 ? directModes : ['caller_bearer'];
        const needsSetup = wantOAuth || wantSecret;

        const created = await createServer({
          data: {
            applicationId,
            server: {
              name: value.name,
              url: value.url,
              authModes: initialAuthModes,
              enabled: !needsSetup,
              allowWrites,
              maxConcurrentCalls: value.maxConcurrentCalls,
              toolCeiling:
                tools.length === 0
                  ? { mode: 'all' }
                  : { mode: 'allowlist', tools },
            },
          },
        });
        if (created.kind === 'rejected') {
          toast.error(created.message);
          return;
        }
        added = true;
        const serverId = created.value.id;
        // A server stays disabled until all requested credentials are ready.
        if (wantSecret && secretBody.success) {
          const saved = await putSecretHeaders({
            data: { applicationId, serverId, body: secretBody.data },
          });
          if (saved.kind === 'rejected') {
            toast.error(m.applications_mcp_setup_incomplete(), {
              description: saved.message,
            });
            return;
          }
        }
        if (wantOAuth) {
          const configured = await configureOAuth({
            data: { applicationId, serverId, config: {} },
          });
          if (configured.kind === 'rejected') {
            toast.error(m.applications_mcp_oauth_setup_needed(), {
              description: configured.message,
            });
            return;
          }
        }
        if (needsSetup) {
          const activated = await patchServer({
            data: {
              applicationId,
              serverId,
              update: { authModes, enabled: true },
            },
          });
          if (activated.kind === 'rejected') {
            toast.error(m.applications_mcp_setup_incomplete(), {
              description: activated.message,
            });
            return;
          }
        }
        toast.success(m.applications_mcp_added());
      } catch {
        toast.error(
          added
            ? m.applications_mcp_setup_incomplete()
            : m.common_action_failed(),
        );
      } finally {
        if (added) {
          formApi.reset();
          resetDialog();
          setOpen(false);
          void queryClient.invalidateQueries({
            queryKey: mcpServersQueryKey(applicationId),
          });
        }
        setSubmitting(false);
      }
    },
  });

  const handleTestConnection = async () => {
    const url = form.state.values.url.trim();
    const headers = probeHeadersOpen ? headerInputs(probeHeaders) : [];
    const parsed = probeMcpServerSchema.safeParse({ url, headers });
    if (!parsed.success) {
      toast.error(
        newMcpServerSchema.shape.url.safeParse(url).success
          ? m.applications_mcp_headers_incomplete()
          : m.validation_https(),
      );
      return;
    }
    const version = ++probeVersion.current;
    setTesting(true);
    setProbeResult(null);
    try {
      const outcome = await probe({
        data: { applicationId, probe: parsed.data },
      });
      if (version !== probeVersion.current) return;
      if (outcome.kind === 'rejected') {
        toast.error(outcome.message);
        return;
      }
      const result = outcome.value;
      setProbeResult(result);
      if (result.auth === 'none') {
        setAuthModes(['none']);
      } else if (result.auth === 'oauth') {
        setAuthModes(['oauth_connection']);
      } else if (result.auth === 'headers_required') {
        setAuthModes(['application_secret']);
        if (headers.length > 0 && result.protocolVersion != null) {
          setSecretHeaders(
            headers.map(({ name, value }) => newHeaderRowDraft(name, value)),
          );
        }
      }
    } catch {
      if (version === probeVersion.current)
        toast.error(m.common_action_failed());
    } finally {
      if (version === probeVersion.current) setTesting(false);
    }
  };

  const toggleDiscoveredTool = (toolName: string, checked: boolean) => {
    const current = parseToolNames(form.state.values.tools);
    const next = checked
      ? current.includes(toolName)
        ? current
        : [...current, toolName]
      : current.filter((item) => item !== toolName);
    setSelectedTools(next);
    form.setFieldValue('tools', next.join(', '));
  };

  const hasSecretMode = authModes.includes('application_secret');

  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        if (submitting) return;
        setOpen(next);
        if (!next) {
          form.reset();
          resetDialog();
        }
      }}
    >
      <DialogTrigger asChild>
        <Button size="sm">
          <PlusIcon data-icon="inline-start" />
          {m.applications_mcp_add()}
        </Button>
      </DialogTrigger>
      <DialogContent className="max-h-[90vh] overflow-y-auto sm:max-w-2xl">
        <form
          className="flex flex-col gap-5"
          onSubmit={(event) => {
            event.preventDefault();
            void form.handleSubmit();
          }}
        >
          <DialogHeader>
            <DialogTitle>{m.applications_mcp_add()}</DialogTitle>
            <DialogDescription>{m.applications_mcp_public()}</DialogDescription>
          </DialogHeader>

          <FieldGroup>
            <form.AppField name="name">
              {(field) => (
                <field.TextField
                  label={m.common_name()}
                  description={m.applications_mcp_name_help()}
                  mono
                />
              )}
            </form.AppField>

            <div className="flex flex-col gap-2">
              <div className="flex items-end gap-2">
                <div className="flex-1">
                  <form.AppField
                    name="url"
                    listeners={{
                      onChange: () => {
                        clearProbe();
                        setProbeHeaders([newHeaderRowDraft()]);
                        setSecretHeaders([newHeaderRowDraft()]);
                      },
                    }}
                  >
                    {(field) => (
                      <field.TextField
                        label={m.applications_mcp_address()}
                        invalidMessage={m.validation_https()}
                        placeholder="https://mcp.example.com/mcp"
                        mono
                      />
                    )}
                  </form.AppField>
                </div>
                <form.Subscribe selector={(state) => state.values.url}>
                  {(url) => (
                    <Button
                      type="button"
                      variant="outline"
                      disabled={
                        testing || submitting || url.trim().length === 0
                      }
                      onClick={() => void handleTestConnection()}
                    >
                      {testing ? (
                        <Spinner data-icon="inline-start" />
                      ) : (
                        <RadarIcon data-icon="inline-start" />
                      )}
                      {testing
                        ? m.applications_mcp_testing()
                        : m.applications_mcp_test_connection()}
                    </Button>
                  )}
                </form.Subscribe>
              </div>

              <Collapsible
                open={probeHeadersOpen}
                onOpenChange={(next) => {
                  clearProbe();
                  setProbeHeadersOpen(next);
                }}
              >
                <CollapsibleTrigger asChild>
                  <Button
                    type="button"
                    variant="ghost"
                    size="sm"
                    className="h-auto px-1 py-1 text-xs text-muted-foreground"
                  >
                    <span>{m.applications_mcp_probe_headers_toggle()}</span>
                    <ChevronDownIcon
                      className={`ml-1 size-3.5 transition-transform ${probeHeadersOpen ? 'rotate-180' : ''}`}
                    />
                  </Button>
                </CollapsibleTrigger>
                <CollapsibleContent className="mt-2 flex flex-col gap-2 rounded-md border p-3">
                  <p className="text-xs text-muted-foreground">
                    {m.applications_mcp_probe_headers_help()}
                  </p>
                  <HeaderDraftEditor
                    rows={probeHeaders}
                    onChange={(rows) => {
                      clearProbe();
                      setProbeHeaders(rows);
                    }}
                    idPrefix="probe-header"
                  />
                </CollapsibleContent>
              </Collapsible>
            </div>

            {probeResult !== null && (
              <ProbeResultPanel
                result={probeResult}
                selectedTools={selectedTools}
                onToggleTool={toggleDiscoveredTool}
                onClearTools={() => {
                  setSelectedTools([]);
                  form.setFieldValue('tools', '');
                }}
              />
            )}

            <div className="flex flex-col gap-2">
              <Label>{m.applications_mcp_auth_modes()}</Label>
              <div className="grid gap-2 sm:grid-cols-2">
                {ALL_MCP_AUTH_MODES.map((mode) => (
                  <label
                    key={mode}
                    className="flex items-center gap-2 rounded-md border px-3 py-2 text-sm"
                  >
                    <Checkbox
                      checked={authModes.includes(mode)}
                      onCheckedChange={(checked) =>
                        setAuthModes((current) =>
                          toggleMode(current, mode, checked === true),
                        )
                      }
                    />
                    <span>{authModeLabel(mode)}</span>
                  </label>
                ))}
              </div>
              <p className="text-xs text-muted-foreground">
                {m.applications_mcp_auth_modes_help()}
              </p>
            </div>

            {hasSecretMode && (
              <div className="flex flex-col gap-2 rounded-md border p-3">
                <Label className="text-xs">
                  {m.applications_mcp_auth_application_secret()}
                </Label>
                <p className="text-xs text-muted-foreground">
                  {m.applications_mcp_headers_help()}
                </p>
                <HeaderDraftEditor
                  rows={secretHeaders}
                  onChange={setSecretHeaders}
                  idPrefix="add-secret-header"
                />
              </div>
            )}

            <form.AppField
              name="tools"
              listeners={{
                onChange: ({ value }) =>
                  setSelectedTools(parseToolNames(value)),
              }}
            >
              {(field) => (
                <field.TextField
                  label={m.applications_mcp_tools()}
                  description={m.applications_mcp_tools_help()}
                  mono
                />
              )}
            </form.AppField>

            <div className="grid gap-4 sm:grid-cols-2">
              <form.AppField name="maxConcurrentCalls">
                {(field) => (
                  <field.NumberField label={m.applications_mcp_limit()} />
                )}
              </form.AppField>

              <div className="flex items-center justify-between rounded-md border px-3 py-2">
                <Label htmlFor="add-mcp-allow-writes">
                  {m.applications_mcp_write()}
                </Label>
                <Switch
                  id="add-mcp-allow-writes"
                  checked={allowWrites}
                  onCheckedChange={setAllowWrites}
                />
              </div>
            </div>

            {allowWrites && hasSecretMode && (
              <Alert>
                <AlertTriangleIcon className="size-4" />
                <AlertDescription>
                  {m.applications_mcp_writes_shared_secret_warning()}
                </AlertDescription>
              </Alert>
            )}
          </FieldGroup>

          <DialogFooter>
            <Button type="submit" disabled={submitting || testing}>
              {submitting && <Spinner data-icon="inline-start" />}
              {m.applications_mcp_add()}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}

export function EditMcpServerDialog({
  applicationId,
  server,
}: {
  applicationId: ApplicationId;
  server: McpServer;
}) {
  const [open, setOpen] = useState(false);
  const [enabled, setEnabled] = useState(server.enabled);
  const [allowWrites, setAllowWrites] = useState(server.allowWrites);
  const [authModes, setAuthModes] = useState<McpAuthModeValue[]>(
    server.authModes,
  );
  const [urlValue, setUrlValue] = useState(server.url);

  const update = useAdminChange({
    change: useServerFn(updateApplicationMcpServer),
    invalidates: [mcpServersQueryKey(applicationId)],
    success: m.applications_mcp_updated(),
    onDone: () => setOpen(false),
  });

  const initialTools =
    server.toolCeiling.mode === 'allowlist'
      ? server.toolCeiling.tools.join(', ')
      : '';

  const form = useAppForm({
    defaultValues: {
      name: server.name,
      url: server.url,
      tools: initialTools,
      maxConcurrentCalls: server.maxConcurrentCalls,
    },
    validators: { onChange: serverFormSchema },
    onSubmit: async ({ value }) => {
      const tools = parseToolNames(value.tools);
      await update.mutateAsync({
        data: {
          applicationId,
          serverId: server.id,
          update: {
            name: value.name,
            url: value.url,
            enabled,
            allowWrites,
            authModes,
            maxConcurrentCalls: value.maxConcurrentCalls,
            toolCeiling:
              value.tools === initialTools
                ? server.toolCeiling
                : tools.length === 0
                  ? { mode: 'all' }
                  : { mode: 'allowlist', tools },
          },
        },
      });
    },
  });

  const syncFromServer = () => {
    setEnabled(server.enabled);
    setAllowWrites(server.allowWrites);
    setUrlValue(server.url);
    setAuthModes(server.authModes);
    form.reset({
      name: server.name,
      url: server.url,
      tools: initialTools,
      maxConcurrentCalls: server.maxConcurrentCalls,
    });
  };

  const urlChanged = urlValue.trim() !== server.url;
  const droppingSecrets =
    server.secretHeadersConfigured && !authModes.includes('application_secret');
  const hasSecretMode = authModes.includes('application_secret');

  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        setOpen(next);
        if (next) syncFromServer();
      }}
    >
      <DialogTrigger asChild>
        <Button size="sm" variant="outline">
          <PencilIcon data-icon="inline-start" />
          {m.applications_mcp_edit()}
        </Button>
      </DialogTrigger>
      <DialogContent className="max-h-[90vh] overflow-y-auto sm:max-w-xl">
        <form
          className="flex flex-col gap-5"
          onSubmit={(event) => {
            event.preventDefault();
            void form.handleSubmit();
          }}
        >
          <DialogHeader>
            <DialogTitle>{m.applications_mcp_edit_title()}</DialogTitle>
            <DialogDescription>{m.applications_mcp_public()}</DialogDescription>
          </DialogHeader>

          <FieldGroup>
            <fieldset
              className="flex flex-col gap-4"
              disabled={!!server.pluginId}
            >
              <form.AppField name="name">
                {(field) => (
                  <field.TextField
                    label={m.common_name()}
                    description={m.applications_mcp_name_help()}
                    mono
                  />
                )}
              </form.AppField>

              <form.AppField
                name="url"
                listeners={{
                  onChange: ({ value }) => setUrlValue(value),
                }}
              >
                {(field) => (
                  <field.TextField
                    label={m.applications_mcp_address()}
                    invalidMessage={m.validation_https()}
                    mono
                  />
                )}
              </form.AppField>
            </fieldset>
            {urlChanged && server.secretHeadersConfigured && hasSecretMode && (
              <Alert variant="destructive">
                <AlertTriangleIcon />
                <AlertDescription>
                  {m.applications_mcp_secret_url_warning()}
                </AlertDescription>
              </Alert>
            )}
            {urlChanged && server.oauthConfigured && (
              <Alert>
                <AlertTriangleIcon className="size-4" />
                <AlertDescription>
                  {m.applications_mcp_url_change_warning()}
                </AlertDescription>
              </Alert>
            )}

            <div className="flex flex-col gap-2">
              <Label>{m.applications_mcp_auth_modes()}</Label>
              <div className="grid gap-2 sm:grid-cols-2">
                {ALL_MCP_AUTH_MODES.map((mode) => {
                  const disabled =
                    (mode === 'oauth_connection' && !server.oauthConfigured) ||
                    (mode === 'application_secret' &&
                      !server.secretHeadersConfigured);
                  return (
                    <label
                      key={mode}
                      className={`flex items-center gap-2 rounded-md border px-3 py-2 text-sm ${disabled ? 'opacity-50' : ''}`}
                    >
                      <Checkbox
                        checked={authModes.includes(mode)}
                        disabled={disabled}
                        onCheckedChange={(checked) =>
                          setAuthModes((current) =>
                            toggleMode(current, mode, checked === true),
                          )
                        }
                      />
                      <span>{authModeLabel(mode)}</span>
                    </label>
                  );
                })}
              </div>
              <p className="text-xs text-muted-foreground">
                {m.applications_mcp_auth_modes_help()}
              </p>
              {droppingSecrets && (
                <p className="text-xs text-destructive">
                  {m.applications_mcp_auth_secret_drop_note()}
                </p>
              )}
            </div>

            <form.AppField name="tools">
              {(field) => (
                <field.TextField
                  label={m.applications_mcp_tools()}
                  description={m.applications_mcp_tools_help()}
                  mono
                />
              )}
            </form.AppField>

            <form.AppField name="maxConcurrentCalls">
              {(field) => (
                <field.NumberField label={m.applications_mcp_limit()} />
              )}
            </form.AppField>

            <div className="grid gap-3 sm:grid-cols-2">
              <div className="flex items-center justify-between rounded-md border px-3 py-2">
                <Label htmlFor={`edit-mcp-writes-${server.id}`}>
                  {m.applications_mcp_write()}
                </Label>
                <Switch
                  id={`edit-mcp-writes-${server.id}`}
                  checked={allowWrites}
                  onCheckedChange={setAllowWrites}
                />
              </div>
              <div className="flex items-center justify-between rounded-md border px-3 py-2">
                <Label htmlFor={`edit-mcp-enabled-${server.id}`}>
                  {m.common_enabled()}
                </Label>
                <Switch
                  id={`edit-mcp-enabled-${server.id}`}
                  checked={enabled}
                  onCheckedChange={setEnabled}
                />
              </div>
            </div>

            {allowWrites && hasSecretMode && (
              <Alert>
                <AlertTriangleIcon className="size-4" />
                <AlertDescription>
                  {m.applications_mcp_writes_shared_secret_warning()}
                </AlertDescription>
              </Alert>
            )}
          </FieldGroup>

          <DialogFooter>
            <form.AppForm>
              <form.SubmitButton>{m.common_save()}</form.SubmitButton>
            </form.AppForm>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}

function ProbeResultPanel({
  result,
  selectedTools,
  onToggleTool,
  onClearTools,
}: {
  result: McpProbeResult;
  selectedTools: readonly string[];
  onToggleTool: (name: string, checked: boolean) => void;
  onClearTools: () => void;
}) {
  return (
    <div className="flex flex-col gap-3 rounded-md border bg-muted/30 p-3 text-sm">
      <div className="flex flex-wrap items-center gap-2">
        <Badge variant={result.reachable ? 'secondary' : 'destructive'}>
          {result.reachable
            ? m.applications_mcp_probe_reachable({
                status: String(result.httpStatus ?? 200),
              })
            : m.applications_mcp_probe_unreachable()}
        </Badge>
        {result.protocolVersion != null && (
          <Badge variant="outline" className="font-mono text-xs">
            {m.applications_mcp_probe_protocol({
              version: result.protocolVersion,
            })}
          </Badge>
        )}
        <Badge variant="outline">{probeAuthLabel(result.auth)}</Badge>
      </div>

      {result.oauth != null && (
        <div className="flex flex-col gap-1.5 text-xs">
          <div className="flex flex-wrap gap-1.5">
            <Badge variant={result.oauth.cimd ? 'secondary' : 'outline'}>
              {m.applications_mcp_probe_cimd()}{' '}
              {result.oauth.cimd
                ? m.applications_mcp_supported()
                : m.applications_mcp_unsupported()}
            </Badge>
            <Badge variant={result.oauth.dcr ? 'secondary' : 'outline'}>
              {m.applications_mcp_probe_dcr()}{' '}
              {result.oauth.dcr
                ? m.applications_mcp_supported()
                : m.applications_mcp_unsupported()}
            </Badge>
            <Badge variant={result.oauth.rfc9207 ? 'secondary' : 'outline'}>
              {m.applications_mcp_oauth_rfc9207()}{' '}
              {result.oauth.rfc9207
                ? m.applications_mcp_supported()
                : m.applications_mcp_unsupported()}
            </Badge>
          </div>
          <p className="font-mono break-all text-muted-foreground">
            {m.applications_mcp_oauth_issuer()}: {result.oauth.issuer}
          </p>
          <p className="font-mono break-all text-muted-foreground">
            {m.applications_mcp_oauth_resource()}: {result.oauth.resource}
          </p>
        </div>
      )}

      {result.tools.length > 0 && (
        <div className="flex flex-col gap-2 border-t pt-2">
          <div className="flex items-center justify-between gap-2">
            <div>
              <p className="text-xs font-medium">
                {m.applications_mcp_probe_tools_title({
                  count: String(result.tools.length),
                })}
              </p>
              <p className="text-xs text-muted-foreground">
                {m.applications_mcp_probe_tools_help()}
              </p>
            </div>
            {selectedTools.length > 0 && (
              <Button
                type="button"
                size="sm"
                variant="ghost"
                onClick={onClearTools}
              >
                {m.applications_mcp_probe_clear_selection()}
              </Button>
            )}
          </div>
          <div className="max-h-48 space-y-1.5 overflow-y-auto rounded border bg-background p-2">
            {result.tools.map((tool) => (
              <label
                key={tool.name}
                className="flex items-start gap-2 rounded p-1.5 hover:bg-muted/50"
              >
                <Checkbox
                  checked={selectedTools.includes(tool.name)}
                  onCheckedChange={(checked) =>
                    onToggleTool(tool.name, checked === true)
                  }
                  className="mt-0.5"
                />
                <div className="min-w-0 flex-1">
                  <div className="flex flex-wrap items-center gap-2">
                    <span className="font-mono text-xs font-medium break-all">
                      {tool.name}
                    </span>
                    <Badge
                      variant={tool.readOnly ? 'outline' : 'secondary'}
                      className="text-[11px]"
                    >
                      {tool.readOnly
                        ? m.applications_mcp_probe_read_only()
                        : m.applications_mcp_probe_mutating()}
                    </Badge>
                  </div>
                  {tool.description && (
                    <p className="truncate text-xs text-muted-foreground">
                      {tool.description}
                    </p>
                  )}
                </div>
              </label>
            ))}
          </div>
        </div>
      )}
    </div>
  );
}

function HeaderDraftEditor({
  rows,
  onChange,
  idPrefix,
}: {
  rows: readonly HeaderRowDraft[];
  onChange: (next: HeaderRowDraft[]) => void;
  idPrefix: string;
}) {
  return (
    <div className="flex flex-col gap-2">
      {rows.map((row) => (
        <div key={row.id} className="grid gap-2 sm:grid-cols-[1fr_1.4fr_auto]">
          <Input
            id={`${idPrefix}-name-${row.id}`}
            aria-label={m.applications_mcp_headers_name()}
            value={row.name}
            placeholder="Authorization"
            className="font-mono text-xs"
            onChange={(event) =>
              onChange(
                rows.map((item) =>
                  item.id === row.id
                    ? { ...item, name: event.target.value }
                    : item,
                ),
              )
            }
          />
          <Input
            id={`${idPrefix}-value-${row.id}`}
            aria-label={m.applications_mcp_headers_value()}
            type="password"
            autoComplete="off"
            value={row.value}
            placeholder="Bearer …"
            className="font-mono text-xs"
            onChange={(event) =>
              onChange(
                rows.map((item) =>
                  item.id === row.id
                    ? { ...item, value: event.target.value }
                    : item,
                ),
              )
            }
          />
          <Button
            type="button"
            size="icon-sm"
            variant="ghost"
            aria-label={m.common_remove()}
            disabled={rows.length === 1}
            onClick={() => onChange(rows.filter((item) => item.id !== row.id))}
          >
            <Trash2Icon className="size-4" />
          </Button>
        </div>
      ))}
      {rows.length < MAX_HEADERS && (
        <div>
          <Button
            type="button"
            size="sm"
            variant="outline"
            onClick={() => onChange([...rows, newHeaderRowDraft()])}
          >
            <PlusIcon data-icon="inline-start" />
            {m.applications_mcp_headers_add_row()}
          </Button>
        </div>
      )}
    </div>
  );
}
