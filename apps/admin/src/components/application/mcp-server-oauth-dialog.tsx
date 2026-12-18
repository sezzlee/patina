import type { ApplicationId } from '@sezzlee/patina-contracts/admin';
import { useQuery } from '@tanstack/react-query';
import { useServerFn } from '@tanstack/react-start';
import {
  ChevronDownIcon,
  CopyIcon,
  KeyRoundIcon,
  Trash2Icon,
} from 'lucide-react';
import { useState } from 'react';
import { toast } from 'sonner';
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
  AlertDialogTrigger,
} from '@/components/ui/alert-dialog';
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
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { Spinner } from '@/components/ui/spinner';
import {
  configureApplicationMcpServerOAuth,
  removeApplicationMcpServerOAuth,
} from '@/functions/applications.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { formatTimestamp } from '@/lib/format';
import { m } from '@/paraglide/messages';
import { applicationMcpServerOAuthQuery } from '@/queries';
import { mcpServersQueryKey, type McpServer } from './mcp-server-types';

export function McpServerOAuthDialog({
  applicationId,
  registration,
  server,
}: {
  applicationId: ApplicationId;
  server: McpServer;
  registration?: { redirectUri?: string | null | undefined };
}) {
  const [open, setOpen] = useState(false);
  const [advancedOpen, setAdvancedOpen] = useState(false);
  const [clientId, setClientId] = useState('');
  const [clientSecret, setClientSecret] = useState('');
  const [scopesText, setScopesText] = useState('');

  const oauthQuery = useQuery({
    ...applicationMcpServerOAuthQuery(applicationId, server.id),
    enabled: open,
  });

  const invalidates = [mcpServersQueryKey(applicationId)];

  const configure = useAdminChange({
    change: useServerFn(configureApplicationMcpServerOAuth),
    invalidates,
    success: m.applications_mcp_oauth_saved(),
    onDone: () => {
      setClientSecret('');
    },
  });

  const remove = useAdminChange({
    change: useServerFn(removeApplicationMcpServerOAuth),
    invalidates,
    success: m.applications_mcp_oauth_removed(),
  });

  const oauth = oauthQuery.data ?? null;
  const redirectUri = oauth?.redirectUri;
  const active = server.authModes.includes('oauth_connection');
  const onlyOAuth =
    server.authModes.length === 1 && server.authModes[0] === 'oauth_connection';

  const handleConfigure = (event: React.FormEvent) => {
    event.preventDefault();
    const trimmedClientId = advancedOpen ? clientId.trim() : '';
    const trimmedClientSecret = trimmedClientId ? clientSecret.trim() : '';
    const scopes = (advancedOpen ? scopesText : '')
      .split(/\s+/)
      .map((item) => item.trim())
      .filter((item) => item.length > 0);
    configure.mutate({
      data: {
        applicationId,
        serverId: server.id,
        config: {
          ...(trimmedClientId.length > 0 ? { clientId: trimmedClientId } : {}),
          ...(trimmedClientSecret.length > 0
            ? { clientSecret: trimmedClientSecret }
            : {}),
          ...(scopes.length > 0 ? { scopes } : {}),
        },
      },
    });
  };

  const copyRedirectUri = async (redirectUri: string) => {
    try {
      await navigator.clipboard.writeText(redirectUri);
      toast.success(m.applications_mcp_oauth_copied());
    } catch {
      toast.error(m.common_action_failed());
    }
  };

  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        setOpen(next);
        if (!next) {
          setClientId('');
          setClientSecret('');
          setScopesText('');
          setAdvancedOpen(false);
        } else if (registration) {
          setAdvancedOpen(true);
        }
      }}
    >
      <DialogTrigger asChild>
        <Button
          size="sm"
          variant={server.oauthConfigured ? 'secondary' : 'outline'}
        >
          <KeyRoundIcon data-icon="inline-start" />
          {m.applications_mcp_oauth_button()}
        </Button>
      </DialogTrigger>
      <DialogContent className="max-h-[90vh] overflow-y-auto sm:max-w-xl">
        <DialogHeader>
          <DialogTitle>
            {m.applications_mcp_oauth_title({ name: server.name })}
          </DialogTitle>
          <DialogDescription>
            {m.applications_mcp_oauth_help()}
          </DialogDescription>
        </DialogHeader>
        {registration && !oauth && (
          <div className="flex flex-col gap-2 text-sm">
            <p>{m.plugins_oauth_help()}</p>
            {registration.redirectUri && (
              <>
                <Label>{m.applications_mcp_oauth_redirect_uri()}</Label>
                <code className="break-all">{registration.redirectUri}</code>
              </>
            )}
          </div>
        )}

        {oauthQuery.isPending ? (
          <div className="flex items-center gap-2 py-4 text-sm text-muted-foreground">
            <Spinner />
            <span>{m.common_loading()}</span>
          </div>
        ) : oauthQuery.isError ? (
          <p role="alert" className="text-sm text-destructive">
            {m.applications_mcp_oauth_load_failed()}
          </p>
        ) : oauth === null ? (
          <p className="rounded-md border border-dashed p-3 text-sm text-muted-foreground">
            {m.applications_mcp_oauth_not_configured()}
          </p>
        ) : (
          <dl className="grid gap-3 rounded-md border p-3 text-sm">
            <div>
              <dt className="sr-only">{m.applications_mcp_oauth_button()}</dt>
              <dd>
                <Badge variant={active ? 'secondary' : 'outline'}>
                  {active
                    ? m.applications_mcp_oauth_active()
                    : m.applications_mcp_oauth_inactive()}
                </Badge>
              </dd>
            </div>
            <div>
              <dt className="text-xs text-muted-foreground">
                {m.applications_mcp_oauth_issuer()}
              </dt>
              <dd className="font-mono text-xs break-all">{oauth.issuer}</dd>
            </div>
            <div>
              <dt className="text-xs text-muted-foreground">
                {m.applications_mcp_oauth_resource()}
              </dt>
              <dd className="font-mono text-xs break-all">{oauth.resource}</dd>
            </div>
            <div className="flex flex-wrap gap-4">
              <div>
                <dt className="text-xs text-muted-foreground">
                  {m.applications_mcp_oauth_client_kind()}
                </dt>
                <dd className="mt-1">
                  <Badge variant="outline">{oauth.clientKind}</Badge>
                </dd>
              </div>
              <div>
                <dt className="text-xs text-muted-foreground">
                  {m.applications_mcp_oauth_rfc9207()}
                </dt>
                <dd className="mt-1">
                  <Badge
                    variant={oauth.issuerInCallback ? 'secondary' : 'outline'}
                  >
                    {oauth.issuerInCallback
                      ? m.applications_mcp_oauth_rfc9207_supported()
                      : m.applications_mcp_oauth_rfc9207_fallback()}
                  </Badge>
                </dd>
              </div>
            </div>
            <div>
              <dt className="text-xs text-muted-foreground">
                {m.applications_mcp_oauth_client_id()}
              </dt>
              <dd className="font-mono text-xs break-all">{oauth.clientId}</dd>
            </div>
            {oauth.scopes.length > 0 ? (
              <div>
                <dt className="text-xs text-muted-foreground">
                  {m.applications_mcp_oauth_scopes()}
                </dt>
                <dd className="mt-1 flex flex-wrap gap-1">
                  {oauth.scopes.map((scope) => (
                    <Badge
                      key={scope}
                      variant="outline"
                      className="font-mono text-xs"
                    >
                      {scope}
                    </Badge>
                  ))}
                </dd>
              </div>
            ) : (
              <div>
                <dt className="text-xs text-muted-foreground">
                  {m.applications_mcp_oauth_scopes()}
                </dt>
                <dd>{m.applications_mcp_oauth_no_scopes()}</dd>
              </div>
            )}
            {redirectUri != null && (
              <div>
                <dt className="text-xs text-muted-foreground">
                  {m.applications_mcp_oauth_redirect_uri()}
                </dt>
                <dd className="mt-1 flex items-center gap-2">
                  <code className="flex-1 rounded bg-muted px-2 py-1 font-mono text-xs break-all">
                    {redirectUri}
                  </code>
                  <Button
                    type="button"
                    size="icon-sm"
                    variant="outline"
                    aria-label={m.applications_mcp_oauth_copy_redirect()}
                    onClick={() => void copyRedirectUri(redirectUri)}
                  >
                    <CopyIcon className="size-3.5" />
                  </Button>
                </dd>
              </div>
            )}
            {oauth.clientSecretExpiresAt != null && (
              <div>
                <dt className="text-xs text-muted-foreground">
                  {m.applications_mcp_oauth_secret_expires()}
                </dt>
                <dd className="text-xs">
                  {formatTimestamp(oauth.clientSecretExpiresAt)}
                </dd>
              </div>
            )}
          </dl>
        )}

        <form onSubmit={handleConfigure} className="flex flex-col gap-4">
          <Collapsible open={advancedOpen} onOpenChange={setAdvancedOpen}>
            <CollapsibleTrigger asChild>
              <Button
                type="button"
                variant="ghost"
                size="sm"
                className="w-full justify-between px-2"
              >
                <span>{m.applications_mcp_oauth_advanced()}</span>
                <ChevronDownIcon
                  className={`size-4 transition-transform ${advancedOpen ? 'rotate-180' : ''}`}
                />
              </Button>
            </CollapsibleTrigger>
            <CollapsibleContent className="mt-3 flex flex-col gap-3 rounded-md border p-3">
              <div className="flex flex-col gap-1.5">
                <Label htmlFor={`oauth-client-id-${server.id}`}>
                  {m.applications_mcp_oauth_client_id()}
                </Label>
                <Input
                  id={`oauth-client-id-${server.id}`}
                  value={clientId}
                  onChange={(event) => setClientId(event.target.value)}
                  className="font-mono"
                />
              </div>
              <div className="flex flex-col gap-1.5">
                <Label htmlFor={`oauth-client-secret-${server.id}`}>
                  {m.applications_mcp_oauth_client_secret()}
                </Label>
                <Input
                  id={`oauth-client-secret-${server.id}`}
                  type="password"
                  autoComplete="off"
                  value={clientSecret}
                  onChange={(event) => setClientSecret(event.target.value)}
                  disabled={clientId.trim().length === 0}
                  className="font-mono"
                />
              </div>
              <div className="flex flex-col gap-1.5">
                <Label htmlFor={`oauth-scopes-${server.id}`}>
                  {m.applications_mcp_oauth_scopes()}
                </Label>
                <Input
                  id={`oauth-scopes-${server.id}`}
                  value={scopesText}
                  onChange={(event) => setScopesText(event.target.value)}
                  placeholder="read:issues write:issues"
                  className="font-mono"
                />
                <p className="text-xs text-muted-foreground">
                  {m.applications_mcp_oauth_scopes_help()}
                </p>
              </div>
            </CollapsibleContent>
          </Collapsible>

          {onlyOAuth && (
            <p className="text-xs text-muted-foreground">
              {m.applications_mcp_oauth_only_mode_note()}
            </p>
          )}
          <DialogFooter className="flex-wrap justify-between gap-2 sm:justify-between">
            {oauth !== null ? (
              <AlertDialog>
                <AlertDialogTrigger asChild>
                  <Button
                    type="button"
                    variant="destructive"
                    size="sm"
                    disabled={
                      remove.isPending || configure.isPending || onlyOAuth
                    }
                  >
                    <Trash2Icon data-icon="inline-start" />
                    {m.applications_mcp_oauth_remove()}
                  </Button>
                </AlertDialogTrigger>
                <AlertDialogContent>
                  <AlertDialogHeader>
                    <AlertDialogTitle>
                      {m.applications_mcp_oauth_remove()}
                    </AlertDialogTitle>
                    <AlertDialogDescription>
                      {m.applications_mcp_oauth_remove_warning()}
                    </AlertDialogDescription>
                  </AlertDialogHeader>
                  <AlertDialogFooter>
                    <AlertDialogCancel>{m.common_cancel()}</AlertDialogCancel>
                    <AlertDialogAction
                      variant="destructive"
                      onClick={() =>
                        remove.mutate({
                          data: { applicationId, serverId: server.id },
                        })
                      }
                    >
                      {m.applications_mcp_oauth_remove()}
                    </AlertDialogAction>
                  </AlertDialogFooter>
                </AlertDialogContent>
              </AlertDialog>
            ) : (
              <span />
            )}

            <Button
              type="submit"
              disabled={
                configure.isPending ||
                remove.isPending ||
                oauthQuery.isPending ||
                oauthQuery.isError
              }
            >
              {configure.isPending && <Spinner data-icon="inline-start" />}
              {oauth === null
                ? m.applications_mcp_oauth_enable()
                : m.applications_mcp_oauth_reconfigure()}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
