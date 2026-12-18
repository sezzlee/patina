import type {
  ApplicationId,
  InstalledPlugin,
  PluginCompatibility,
  PluginIssue,
  PluginReason,
  PluginAuth,
  PluginCatalog,
  PluginPreview,
} from '@sezzlee/patina-contracts/admin';
import { useServerFn } from '@tanstack/react-start';
import { useState } from 'react';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogHeader,
  DialogTitle,
  DialogDescription,
  DialogFooter,
  DialogTrigger,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  getPluginCatalog,
  previewPlugin,
  installPlugin,
} from '@/functions/plugins.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { m } from '@/paraglide/messages';
import {
  pluginsQuery,
  skillsQuery,
  applicationMcpServersQuery,
} from '@/queries';

const compatibility = {
  full: m.plugins_full,
  partial: m.plugins_partial,
  none: m.plugins_none,
} satisfies Record<PluginCompatibility, () => string>;
const reasons = {
  commands: m.plugins_commands,
  agents: m.plugins_agents,
  hooks: m.plugins_hooks,
  lsp: m.plugins_lsp,
  bin: m.plugins_bin,
  stdio: m.plugins_stdio,
  template: m.plugins_template,
  invalid_url: m.plugins_invalid_url,
  transport: m.plugins_transport,
  invalid_config: m.plugins_invalid_config,
  invalid_headers: m.plugins_invalid_headers,
  invalid_server_key: m.plugins_invalid_server_key,
  server_limit: m.plugins_server_limit,
  invalid_path: m.plugins_invalid_path,
  rejected_skill: m.plugins_rejected,
} satisfies Record<PluginReason, () => string>;
const auth = {
  none: m.applications_mcp_auth_none,
  oauth: m.applications_mcp_auth_oauth_connection,
  headers_required: m.applications_mcp_auth_application_secret,
  unknown: m.plugins_unknown,
} satisfies Record<PluginAuth, () => string>;

export function pluginQueries(id: ApplicationId) {
  return [
    pluginsQuery(id).queryKey,
    skillsQuery(id).queryKey,
    applicationMcpServersQuery(id).queryKey,
  ];
}
export function Compatibility({ value }: { value: PluginCompatibility }) {
  return (
    <Badge variant={value === 'full' ? 'secondary' : 'outline'}>
      {compatibility[value]()}
    </Badge>
  );
}
export function PluginIssues({
  issues,
  title,
}: {
  issues: readonly PluginIssue[];
  title: string;
}) {
  return issues.length > 0 ? (
    <div className="flex flex-col gap-1">
      <h4 className="font-medium">{title}</h4>
      {issues.map((i, index) => (
        <p key={index} className="text-muted-foreground">
          <code>{i.name}</code> {i.count > 1 && `(×${i.count})`} ·{' '}
          {reasons[i.reason]()} {i.detail}
        </p>
      ))}
    </div>
  ) : null;
}

type Props = {
  applicationId: ApplicationId;
  plugins: readonly InstalledPlugin[];
};

export function BrowsePlugins({ applicationId, plugins }: Props) {
  const [open, setOpen] = useState(false);
  const catalog = useAdminChange({
    change: useServerFn(getPluginCatalog),
    invalidates: [],
  });
  const preview = useAdminChange({
    change: useServerFn(previewPlugin),
    invalidates: [],
  });
  const install = useAdminChange({
    change: useServerFn(installPlugin),
    invalidates: pluginQueries(applicationId),
    onDone: () => setOpen(false),
    success: m.plugins_success(),
  });
  const selected = preview.data?.kind === 'done' ? preview.data.value : null;
  const load = (refresh: boolean) => catalog.mutate({ data: { refresh } });
  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        setOpen(next);
        if (next) {
          preview.reset();
          load(false);
        }
      }}
    >
      <DialogTrigger asChild>
        <Button variant="outline" size="sm">
          {m.plugins_browse()}
        </Button>
      </DialogTrigger>
      <DialogContent className="max-h-[88vh] overflow-y-auto sm:max-w-2xl">
        <DialogHeader>
          <DialogTitle>{selected?.name ?? m.plugins_browse()}</DialogTitle>
          <DialogDescription>
            {selected ? m.plugins_preview_help() : m.plugins_browse_help()}
          </DialogDescription>
        </DialogHeader>
        {catalog.isPending || preview.isPending ? (
          <output>{m.common_loading()}</output>
        ) : selected ? (
          <>
            <Preview plugin={selected} />
            <DialogFooter>
              <Button
                variant="outline"
                onClick={() => preview.reset()}
                disabled={install.isPending}
              >
                {m.common_back()}
              </Button>
              <Button
                disabled={
                  selected.compatibility === 'none' || install.isPending
                }
                onClick={() =>
                  install.mutate({
                    data: {
                      applicationId,
                      body: { name: selected.name, commit: selected.commit },
                    },
                  })
                }
              >
                {m.plugins_install()}
              </Button>
            </DialogFooter>
          </>
        ) : catalog.data?.kind === 'done' ? (
          <CatalogList
            catalog={catalog.data.value}
            installed={plugins}
            refresh={() => load(true)}
            select={(name) =>
              preview.mutate({ data: { applicationId, body: { name } } })
            }
          />
        ) : (
          <>
            <p role="alert">
              {catalog.data?.kind === 'rejected' &&
              catalog.data.code === 'unsupported_capability'
                ? m.plugins_catalog_disabled()
                : m.plugins_unavailable()}
            </p>
            <Button variant="outline" onClick={() => load(true)}>
              {m.common_retry()}
            </Button>
          </>
        )}
      </DialogContent>
    </Dialog>
  );
}

function CatalogList({
  catalog,
  installed,
  refresh,
  select,
}: {
  catalog: PluginCatalog;
  installed: readonly InstalledPlugin[];
  refresh: () => void;
  select: (name: string) => void;
}) {
  const [search, setSearch] = useState('');
  const [category, setCategory] = useState('*');
  const categories = [
    ...new Set(
      catalog.plugins.flatMap((p) => (p.category ? [p.category] : [])),
    ),
  ].sort((a, b) => a.localeCompare(b));
  const items = catalog.plugins.filter(
    (p) =>
      (category === '*' || p.category === category) &&
      [p.name, p.displayName, p.description].some((s) =>
        s?.toLowerCase().includes(search.trim().toLowerCase()),
      ),
  );
  return (
    <>
      <div className="flex flex-wrap items-center justify-between gap-2">
        <code className="break-all text-xs">
          {catalog.marketplace} · {catalog.commit.slice(0, 8)}
        </code>
        <Button size="sm" variant="outline" onClick={refresh}>
          {m.common_refresh()}
        </Button>
      </div>
      <div className="flex flex-wrap items-center gap-2">
        <Input
          className="min-w-36 flex-1"
          type="search"
          aria-label={m.plugins_search()}
          placeholder={m.plugins_search()}
          value={search}
          onChange={(event) => setSearch(event.target.value)}
        />
        <Select value={category} onValueChange={setCategory}>
          <SelectTrigger aria-label={m.plugins_categories()}>
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            <SelectGroup>
              <SelectItem value="*">{m.plugins_categories()}</SelectItem>
              {categories
                .filter((c) => c !== '*')
                .map((c) => (
                  <SelectItem value={c} key={c}>
                    {c}
                  </SelectItem>
                ))}
            </SelectGroup>
          </SelectContent>
        </Select>
      </div>
      {catalog.skippedEntries > 0 && (
        <p className="text-xs text-muted-foreground">
          {m.plugins_skipped({ count: catalog.skippedEntries })}
        </p>
      )}
      <ul className="max-h-[48vh] divide-y overflow-y-auto">
        {items.length === 0 && (
          <li className="text-muted-foreground">{m.plugins_no_matches()}</li>
        )}
        {items.map((p) => {
          const owned = installed.some((i) => i.name === p.name);
          const unsupported = p.source.kind === 'unsupported';
          return (
            <li key={p.name}>
              <button
                type="button"
                className="flex w-full flex-col gap-1 rounded-md p-3 text-left text-sm hover:bg-muted disabled:opacity-60"
                disabled={owned || unsupported}
                onClick={() => select(p.name)}
              >
                <span className="flex flex-wrap items-center gap-2">
                  <strong>{p.displayName || p.name}</strong>
                  {p.displayName && <code className="text-xs">{p.name}</code>}
                  {p.category && <Badge variant="outline">{p.category}</Badge>}
                  {owned && (
                    <Badge variant="secondary">{m.plugins_installed()}</Badge>
                  )}
                </span>
                {p.description && (
                  <span className="line-clamp-2 text-muted-foreground">
                    {p.description}
                  </span>
                )}
                {unsupported && <span>{m.plugins_source()}</span>}
              </button>
            </li>
          );
        })}
      </ul>
    </>
  );
}

function Preview({ plugin: p }: { plugin: PluginPreview }) {
  return (
    <div className="flex flex-col gap-4 text-sm wrap-anywhere">
      <div className="flex flex-wrap items-center gap-2">
        <Compatibility value={p.compatibility} />
        <code>
          {p.repository}
          {p.path && '/' + p.path} · {p.commit.slice(0, 8)}
        </code>
        {p.version}
      </div>
      {p.description && <p>{p.description}</p>}
      {p.skills.length > 0 && (
        <div className="flex flex-col gap-2">
          <h4 className="font-medium">{m.applications_skills()}</h4>
          {p.skills.map((s) => (
            <p key={s.path}>
              <code>
                {p.name}:{s.name}
              </code>{' '}
              ·{' '}
              {s.rejection
                ? m.plugins_invalid_skill({ reason: s.rejection })
                : m.plugins_supported()}
            </p>
          ))}
        </div>
      )}
      {p.servers.length > 0 && (
        <div className="flex flex-col gap-2">
          <h4 className="font-medium">{m.applications_mcp_title()}</h4>
          {p.servers.map((s) => (
            <div key={s.key}>
              <code>{s.name}</code> · {s.url}
              <p className="text-muted-foreground">
                {m.plugins_detected({ auth: auth[s.probe.auth]() })}{' '}
                {s.headerNames.join(', ')}
              </p>
            </div>
          ))}
        </div>
      )}
      <PluginIssues
        issues={p.unsupported.filter((i) => i.reason !== 'rejected_skill')}
        title={m.plugins_unsupported()}
      />
    </div>
  );
}
