import { PageSection } from '@/components/page-section';
import type {
  ApplicationId,
  InstalledPlugin,
} from '@sezzlee/patina-contracts/admin';
import { useServerFn } from '@tanstack/react-start';
import { AlertTriangleIcon, Trash2Icon } from 'lucide-react';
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
import { Switch } from '@/components/ui/switch';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import {
  deleteApplicationMcpServer,
  updateApplicationMcpServer,
} from '@/functions/applications.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { formatNumber } from '@/lib/format';
import { m } from '@/paraglide/messages';
import { McpOAuthReturnUris } from './mcp-oauth-return-uris';
import {
  AddMcpServerDialog,
  EditMcpServerDialog,
} from './mcp-server-form-dialog';
import { McpServerOAuthDialog } from './mcp-server-oauth-dialog';
import { McpServerSecretHeadersDialog } from './mcp-server-secret-headers-dialog';
import {
  authModeLabel,
  mcpServersQueryKey,
  type McpReturnUri,
  type McpServer,
} from './mcp-server-types';

export function McpServersCard({
  applicationId,
  servers,
  plugins,
  returnUris,
}: {
  applicationId: ApplicationId;
  servers: readonly McpServer[];
  plugins: readonly InstalledPlugin[];
  returnUris: readonly McpReturnUri[];
}) {
  return (
    <PageSection
      title={m.applications_mcp_title()}
      description={m.applications_mcp_help()}
      actions={<AddMcpServerDialog applicationId={applicationId} />}
    >
      {servers.length === 0 ? (
        <p className="text-muted-foreground">{m.applications_mcp_empty()}</p>
      ) : (
        <Table aria-label={m.applications_mcp_title()}>
          <TableHeader>
            <TableRow>
              <TableHead>{m.applications_mcp_server()}</TableHead>
              <TableHead>{m.applications_mcp_auth_modes()}</TableHead>
              <TableHead>{m.applications_tool_scope()}</TableHead>
              <TableHead>{m.applications_mcp_calls()}</TableHead>
              <TableHead>{m.applications_mcp_write()}</TableHead>
              <TableHead>{m.common_enabled()}</TableHead>
              <TableHead />
            </TableRow>
          </TableHeader>
          <TableBody>
            {servers.map((server) => (
              <ServerRow
                key={server.id}
                applicationId={applicationId}
                plugin={plugins.find((p) => p.id === server.pluginId)?.name}
                server={server}
              />
            ))}
          </TableBody>
        </Table>
      )}
      <McpOAuthReturnUris
        applicationId={applicationId}
        returnUris={returnUris}
      />
    </PageSection>
  );
}

function ServerRow({
  plugin,
  applicationId,
  server,
}: {
  applicationId: ApplicationId;
  plugin: string | undefined;
  server: McpServer;
}) {
  const change = useAdminChange({
    change: useServerFn(updateApplicationMcpServer),
    invalidates: [mcpServersQueryKey(applicationId)],
  });
  const ceiling =
    server.toolCeiling.mode === 'all'
      ? server.allowWrites
        ? m.applications_mcp_all_with_writes()
        : m.applications_mcp_all()
      : server.toolCeiling.tools.join(', ') || m.applications_no_tools();
  const sharedSecretWrites =
    server.allowWrites && server.authModes.includes('application_secret');

  return (
    <TableRow>
      <TableCell className="min-w-44 whitespace-normal">
        <p className="font-medium">{server.name}</p>
        {plugin && (
          <Badge variant="outline" title={m.plugins_owned()}>
            {m.plugins_from({ name: plugin })}
          </Badge>
        )}
        <p className="font-mono text-xs break-all text-muted-foreground">
          {server.url}
        </p>
        <p className="font-mono text-xs break-all text-muted-foreground">
          {server.id}
        </p>
      </TableCell>
      <TableCell className="whitespace-normal">
        <div className="flex flex-wrap gap-1">
          {server.authModes.map((mode) => (
            <Badge key={mode} variant="secondary" className="text-xs">
              {authModeLabel(mode)}
            </Badge>
          ))}
        </div>
        {server.secretHeadersConfigured &&
          server.secretHeaderNames.length > 0 && (
            <p className="mt-1 font-mono text-[11px] text-muted-foreground">
              {server.secretHeaderNames.join(', ')}
            </p>
          )}
      </TableCell>
      <TableCell className="whitespace-normal wrap-anywhere text-muted-foreground">
        {ceiling}
      </TableCell>
      <TableCell>{formatNumber(server.maxConcurrentCalls)}</TableCell>
      <TableCell className="whitespace-normal">
        <Switch
          aria-label={m.applications_mcp_write_name({ name: server.name })}
          checked={server.allowWrites}
          disabled={change.isPending}
          onCheckedChange={(allowWrites) =>
            change.mutate({
              data: {
                applicationId,
                serverId: server.id,
                update: { allowWrites },
              },
            })
          }
        />
        {sharedSecretWrites && (
          <p className="mt-1 flex items-start gap-1 text-xs text-amber-600 dark:text-amber-400">
            <AlertTriangleIcon className="mt-0.5 size-3.5 shrink-0" />
            <span>{m.applications_mcp_writes_shared_secret_warning()}</span>
          </p>
        )}
      </TableCell>
      <TableCell>
        <Switch
          aria-label={m.common_enable_name({ name: server.name })}
          checked={server.enabled}
          disabled={change.isPending}
          onCheckedChange={(enabled) =>
            change.mutate({
              data: { applicationId, serverId: server.id, update: { enabled } },
            })
          }
        />
      </TableCell>
      <TableCell>
        <div className="flex flex-wrap items-center justify-end gap-1.5">
          <EditMcpServerDialog applicationId={applicationId} server={server} />
          <McpServerOAuthDialog applicationId={applicationId} server={server} />
          <McpServerSecretHeadersDialog
            applicationId={applicationId}
            server={server}
          />
          {!server.pluginId && (
            <DeleteServerButton applicationId={applicationId} server={server} />
          )}
        </div>
      </TableCell>
    </TableRow>
  );
}

function DeleteServerButton({
  applicationId,
  server,
}: {
  applicationId: ApplicationId;
  server: McpServer;
}) {
  const remove = useAdminChange({
    change: useServerFn(deleteApplicationMcpServer),
    invalidates: [mcpServersQueryKey(applicationId)],
    success: m.applications_mcp_deleted({ name: server.name }),
  });

  return (
    <AlertDialog>
      <AlertDialogTrigger asChild>
        <Button
          size="icon-sm"
          variant="ghost"
          aria-label={m.common_delete()}
          disabled={remove.isPending}
        >
          <Trash2Icon className="size-4" />
        </Button>
      </AlertDialogTrigger>
      <AlertDialogContent>
        <AlertDialogHeader>
          <AlertDialogTitle>{m.common_delete()}</AlertDialogTitle>
          <AlertDialogDescription>
            {m.applications_mcp_warning()}
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogCancel>{m.common_cancel()}</AlertDialogCancel>
          <AlertDialogAction
            variant="destructive"
            onClick={() =>
              remove.mutate({ data: { applicationId, serverId: server.id } })
            }
          >
            {m.common_delete()}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}
