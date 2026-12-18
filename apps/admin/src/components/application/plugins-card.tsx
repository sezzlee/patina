import type {
  ApplicationId,
  InstalledPlugin,
  PluginServer,
  PluginSetup,
  PluginUpdate,
} from '@sezzlee/patina-contracts/admin';
import { useServerFn } from '@tanstack/react-start';
import { useState } from 'react';
import { PageSection } from '@/components/page-section';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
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
import {
  Dialog,
  DialogContent,
  DialogHeader,
  DialogTitle,
  DialogDescription,
  DialogFooter,
  DialogTrigger,
} from '@/components/ui/dialog';
import {
  checkPluginUpdate,
  uninstallPlugin,
  updatePlugin,
} from '@/functions/plugins.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { m } from '@/paraglide/messages';
import { McpServerOAuthDialog } from './mcp-server-oauth-dialog';
import { McpServerSecretHeadersDialog } from './mcp-server-secret-headers-dialog';
import type { McpServer } from './mcp-server-types';
import {
  BrowsePlugins,
  Compatibility,
  PluginIssues,
  pluginQueries,
} from './plugin-catalog-dialog';

type Props = {
  applicationId: ApplicationId;
  plugins: readonly InstalledPlugin[];
  servers: readonly McpServer[];
};
type PluginProps = { applicationId: ApplicationId; plugin: InstalledPlugin };

export function PluginsCard({ applicationId, plugins, servers }: Props) {
  return (
    <PageSection
      title={m.plugins_title()}
      description={m.plugins_help()}
      actions={
        <BrowsePlugins applicationId={applicationId} plugins={plugins} />
      }
    >
      {plugins.length === 0 ? (
        <p className="text-muted-foreground">{m.plugins_empty()}</p>
      ) : (
        <ul className="divide-y">
          {plugins.map((plugin) => (
            <li key={plugin.id} className="flex flex-col gap-3 py-4 first:pt-0">
              <div className="flex flex-wrap items-center justify-between gap-3">
                <div className="flex flex-wrap items-center gap-2">
                  <h3 className="font-medium">{plugin.name}</h3>
                  <Compatibility value={plugin.compatibility} />
                  <span
                    className="font-mono text-xs text-muted-foreground"
                    title={plugin.commit}
                  >
                    {plugin.version} · {plugin.commit.slice(0, 8)}
                  </span>
                </div>
                <div className="flex gap-2">
                  <UpdateDialog
                    applicationId={applicationId}
                    plugin={plugin}
                    servers={servers}
                  />
                  <Uninstall applicationId={applicationId} plugin={plugin} />
                </div>
              </div>
              <p className="text-sm text-muted-foreground">
                {m.plugins_counts({
                  skills: plugin.skills.length,
                  servers: plugin.servers.length,
                })}
              </p>
              {plugin.servers.map((item) => (
                <ServerSetup
                  key={item.id}
                  item={item}
                  applicationId={applicationId}
                  server={servers.find((s) => s.id === item.id)}
                />
              ))}
            </li>
          ))}
        </ul>
      )}
    </PageSection>
  );
}

const statuses = {
  enabled: m.common_enabled,
  disabled: m.plugins_disabled,
  needs_oauth_client: m.plugins_needs_oauth,
  needs_secret_headers: m.plugins_needs_headers,
  unreachable: m.plugins_unreachable,
  url_changed: m.plugins_url_changed,
} satisfies Record<PluginSetup, () => string>;

function ServerSetup({
  item,
  server,
  applicationId,
}: {
  item: PluginServer;
  server: McpServer | undefined;
  applicationId: ApplicationId;
}) {
  const status = server?.enabled
    ? 'enabled'
    : item.status === 'enabled' ||
        (item.status === 'needs_oauth_client' && server?.oauthConfigured) ||
        (item.status === 'needs_secret_headers' &&
          server?.secretHeadersConfigured)
      ? 'disabled'
      : item.status;
  return (
    <div className="flex flex-wrap items-center gap-2 text-sm">
      <code>{item.name}</code>
      <Badge variant="secondary">{statuses[status]()}</Badge>
      {server && status === 'needs_oauth_client' && (
        <>
          <McpServerOAuthDialog
            applicationId={applicationId}
            server={server}
            registration={item}
          />
          <span className="basis-full text-muted-foreground">
            {m.plugins_oauth_help()}
          </span>
        </>
      )}
      {server && status === 'needs_secret_headers' && (
        <McpServerSecretHeadersDialog
          applicationId={applicationId}
          server={{ ...server, secretHeaderNames: item.headerNames }}
        />
      )}
      {status !== 'enabled' && (
        <a href="#mcp-servers" className="underline">
          {m.plugins_manage_server()}
        </a>
      )}
    </div>
  );
}

function Uninstall({ applicationId, plugin }: PluginProps) {
  const change = useAdminChange({
    change: useServerFn(uninstallPlugin),
    invalidates: pluginQueries(applicationId),
    success: m.plugins_removed(),
  });
  return (
    <AlertDialog>
      <AlertDialogTrigger asChild>
        <Button size="sm" variant="outline" disabled={change.isPending}>
          {m.plugins_uninstall()}
        </Button>
      </AlertDialogTrigger>
      <AlertDialogContent>
        <AlertDialogHeader>
          <AlertDialogTitle>
            {m.plugins_confirm({ name: plugin.name })}
          </AlertDialogTitle>
          <AlertDialogDescription>
            {m.plugins_confirm_help()}
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogCancel>{m.common_cancel()}</AlertDialogCancel>
          <AlertDialogAction
            onClick={() =>
              change.mutate({ data: { applicationId, pluginId: plugin.id } })
            }
          >
            {m.plugins_uninstall()}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}

function UpdateDialog({
  applicationId,
  plugin,
  servers,
}: PluginProps & Pick<Props, 'servers'>) {
  const [open, setOpen] = useState(false);
  const check = useAdminChange({
    change: useServerFn(checkPluginUpdate),
    invalidates: [],
  });
  const diff = check.data?.kind === 'done' ? check.data.value : null;
  const canRetry = plugin.servers.some(
    (item) =>
      !(
        servers.find((server) => server.id === item.id)?.enabled ??
        item.status === 'enabled'
      ),
  );
  const apply = useAdminChange({
    change: useServerFn(updatePlugin),
    invalidates: pluginQueries(applicationId),
    onDone: () => setOpen(false),
    success: diff?.upToDate ? m.plugins_retried() : m.plugins_updated(),
  });
  const data = { applicationId, pluginId: plugin.id };
  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        setOpen(next);
        if (next) check.mutate({ data });
      }}
    >
      <DialogTrigger asChild>
        <Button size="sm" variant="outline">
          {m.plugins_check()}
        </Button>
      </DialogTrigger>
      <DialogContent className="max-h-[85vh] overflow-y-auto sm:max-w-xl">
        <DialogHeader>
          <DialogTitle>{plugin.name}</DialogTitle>
          <DialogDescription>
            {diff?.upToDate ? m.plugins_current() : m.plugins_review()}
          </DialogDescription>
        </DialogHeader>
        {check.isPending ? (
          <p>{m.common_loading()}</p>
        ) : diff === null ? (
          <Button onClick={() => check.mutate({ data })}>
            {m.common_retry()}
          </Button>
        ) : (
          (!diff.upToDate || canRetry) && (
            <>
              {!diff.upToDate && (
                <div className="flex flex-col gap-3 text-sm">
                  <code>
                    {plugin.commit.slice(0, 8)} → {diff.commit.slice(0, 8)}{' '}
                    {diff.version}
                  </code>
                  <Changes diff={diff} />
                </div>
              )}
              {canRetry && (
                <p className="text-sm text-muted-foreground">
                  {m.plugins_retry_help()}
                </p>
              )}
              <DialogFooter>
                <Button
                  disabled={apply.isPending}
                  onClick={() =>
                    apply.mutate({
                      data: { ...data, body: { commit: diff.commit } },
                    })
                  }
                >
                  {diff.upToDate ? m.plugins_retry() : m.plugins_apply()}
                </Button>
              </DialogFooter>
            </>
          )
        )}
      </DialogContent>
    </Dialog>
  );
}

function Changes({ diff }: { diff: PluginUpdate }) {
  const groups = [
    [m.plugins_skills_added(), diff.skillsAdded],
    [m.plugins_skills_removed(), diff.skillsRemoved],
    [m.plugins_skills_changed(), diff.skillsChanged],
    [m.plugins_skills_unchanged(), diff.skillsUnchanged],
    [m.plugins_servers_added(), diff.serversAdded],
    [m.plugins_servers_removed(), diff.serversRemoved],
  ] as const;
  return (
    <>
      {groups.map(
        ([title, names]) =>
          names.length > 0 && (
            <div key={title}>
              <h4 className="font-medium">{title}</h4>
              <code className="break-all">{names.join(', ')}</code>
            </div>
          ),
      )}
      {diff.urlsChanged.length > 0 && (
        <div>
          <h4 className="font-medium">{m.plugins_url_warning()}</h4>
          {diff.urlsChanged.map((s) => (
            <p key={s.name} className="break-all">
              {s.name} · {s.oldUrl} → {s.newUrl}
            </p>
          ))}
        </div>
      )}
      <PluginIssues
        issues={diff.unsupportedAdded}
        title={m.plugins_issues_added()}
      />
      <PluginIssues
        issues={diff.unsupportedRemoved}
        title={m.plugins_issues_removed()}
      />
    </>
  );
}
