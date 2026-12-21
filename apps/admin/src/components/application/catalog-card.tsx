import { PublicationReceipt } from '@/components/publication-receipt';
import { PageSection } from '@/components/page-section';
import {
  UnsafeJsonNumberError,
  type ApplicationId,
  type CatalogEntry,
  type RollbackCatalogWorkflow,
  zCreateCatalogEntry,
  zPublishCatalogVersion,
} from '@sezzlee/patina-contracts/admin';
import {
  useMutation,
  useQueryClient,
  useSuspenseQuery,
} from '@tanstack/react-query';
import { Suspense, useRef, useState } from 'react';
import { toast } from 'sonner';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { Textarea } from '@/components/ui/textarea';
import {
  archiveEntry,
  publishVersion,
  rollbackWorkflow,
  validateDefinition,
} from '@/functions/catalog.functions';
import { m } from '@/paraglide/messages';
import { catalogQuery, versionsQuery } from '@/queries';
import {
  canPublishDraft,
  draftFromHistory,
  parseCatalogDraft,
  rollbackFromHistory,
} from './catalog-draft';

const example = JSON.stringify(
  {
    kind: 'agent',
    definition: { formatVersion: 1, profile: { id: '', revision: 1 } },
  },
  null,
  2,
);

export function CatalogCard({
  applicationId,
}: {
  applicationId: ApplicationId;
}) {
  const { data: entries } = useSuspenseQuery(catalogQuery(applicationId));
  const [selected, select] = useState<string | null>(null);
  const entry = entries.find((item) => item.id === selected);
  return (
    <PageSection
      title={m.catalog_title()}
      description={m.catalog_help()}
      className="grid min-w-0 gap-4 md:grid-cols-[minmax(10rem,1fr)_3fr]"
    >
      <div className="md:col-span-2">
        <PublicationReceipt applicationId={applicationId} />
      </div>
      <div className="space-y-1">
        <Button
          variant={entry ? 'outline' : 'secondary'}
          onClick={() => select(null)}
        >
          {m.catalog_new()}
        </Button>
        {entries.map((item) => (
          <Button
            key={item.id}
            className="w-full justify-start"
            variant={item === entry ? 'secondary' : 'ghost'}
            onClick={() => select(item.id)}
          >
            <span className="truncate">{item.displayName}</span>
            <Badge variant="outline">
              {item.kind} v{item.latestVersion}
            </Badge>
            {item.archivedAt && m.catalog_archived()}
          </Button>
        ))}
      </div>
      <Suspense fallback={<div aria-busy="true">…</div>}>
        {entry ? (
          <History
            key={entry.id}
            applicationId={applicationId}
            entry={entry}
            select={select}
          />
        ) : (
          <Editor
            applicationId={applicationId}
            select={select}
            initial={{ json: example }}
          />
        )}
      </Suspense>
    </PageSection>
  );
}

type Props = {
  applicationId: ApplicationId;
  select: (id: string | null) => void;
};
function History({
  applicationId,
  entry,
  select,
}: Props & { entry: CatalogEntry }) {
  const { data: versions } = useSuspenseQuery(
    versionsQuery(applicationId, entry.id),
  );
  const client = useQueryClient();
  const [draft, setDraft] = useState(() => draftFromHistory(versions));
  const [revision, setRevision] = useState(0);
  const stale = !canPublishDraft(draft, versions, entry);
  function loadHead() {
    const fresh = client.getQueryData(
      versionsQuery(applicationId, entry.id).queryKey,
    );
    if (fresh?.length) {
      setDraft(draftFromHistory(fresh));
      setRevision((n) => n + 1);
    }
  }
  const [comparison, setComparison] = useState<number[]>([]);
  const rollback = useMutation({
    mutationFn: (request: { body: RollbackCatalogWorkflow; key: string }) =>
      rollbackWorkflow({ data: { applicationId, id: entry.id, ...request } }),
    onError: () => toast.error(m.catalog_failed()),
    onSuccess: async (result) => {
      if (result.kind === 'rejected') {
        toast.error(result.message);
      } else {
        toast.success(
          m.catalog_rollback_done({
            source: result.value.rollbackSourceVersion,
            version: result.value.previousVersion + 1,
          }),
        );
      }
      await client.invalidateQueries({ queryKey: ['catalog', applicationId] });
      if (result.kind === 'done') loadHead();
    },
  });
  function restore(body: RollbackCatalogWorkflow) {
    if (
      stale ||
      rollback.isPending ||
      !window.confirm(
        m.catalog_rollback_confirm({
          source: body.sourceVersion,
          latest: body.expectedLatestVersion,
          next: body.expectedLatestVersion + 1,
        }),
      )
    )
      return;
    const prior = rollback.variables;
    const retry =
      prior?.body.sourceVersion === body.sourceVersion &&
      prior.body.expectedLatestVersion === body.expectedLatestVersion &&
      prior.body.expectedSourceDigest === body.expectedSourceDigest;
    rollback.mutate(retry ? prior : { body, key: crypto.randomUUID() });
  }
  return (
    <div className="min-w-0 space-y-3">
      <p className="break-all font-mono text-xs">
        {entry.name} · {entry.id}
      </p>
      <h3 className="font-medium">{m.catalog_history()}</h3>
      {versions.length > 1 && (
        <fieldset className="min-w-0 space-y-2">
          <legend className="text-sm">{m.catalog_compare()}</legend>
          <div className="flex flex-wrap gap-1">
            {versions.map(({ version }) => {
              const pressed = comparison.includes(version);
              return (
                <Button
                  key={version}
                  size="sm"
                  variant={pressed ? 'default' : 'outline'}
                  aria-pressed={pressed}
                  onClick={() =>
                    setComparison((prior) =>
                      prior.includes(version)
                        ? prior.filter((n) => n !== version)
                        : [...prior.slice(-1), version],
                    )
                  }
                >
                  v{version}
                </Button>
              );
            })}
          </div>
          {comparison.length === 2 && (
            <div className="grid gap-2 md:grid-cols-2">
              {versions
                .filter((v) => comparison.includes(v.version))
                .map((v) => (
                  <figure key={v.version} className="min-w-0">
                    <figcaption className="text-sm">v{v.version}</figcaption>
                    <pre className="max-h-96 overflow-auto rounded-md bg-muted p-2 text-xs">
                      {v.json}
                    </pre>
                  </figure>
                ))}
            </div>
          )}
        </fieldset>
      )}
      {versions.map((version) => {
        const request = rollbackFromHistory(entry, versions[0], version);
        return (
          <details key={version.version} className="rounded-md border p-2">
            <summary className="cursor-pointer break-all text-sm">
              v{version.version} · {version.publishedBy} · {version.publishedAt}
            </summary>
            <p className="break-all font-mono text-xs text-muted-foreground">
              {version.digest}
            </p>
            <pre className="my-2 max-h-80 overflow-auto bg-muted p-2 text-xs">
              {version.json}
            </pre>
            {!entry.archivedAt && (
              <Button
                size="sm"
                variant="outline"
                disabled={stale}
                onClick={() => {
                  if (stale) return;
                  setDraft(draftFromHistory(versions, version));
                  setRevision((n) => n + 1);
                }}
              >
                {m.catalog_copy()}
              </Button>
            )}
            {request && (
              <Button
                size="sm"
                className="ml-2"
                variant="outline"
                disabled={stale || rollback.isPending}
                onClick={() => restore(request)}
              >
                {m.catalog_rollback({ version: version.version })}
              </Button>
            )}
          </details>
        );
      })}
      {!entry.archivedAt && stale && (
        <div role="alert" className="space-y-2 text-sm">
          <p>{m.catalog_stale()}</p>
          <Button
            variant="outline"
            onClick={() => {
              void client
                .invalidateQueries(
                  { queryKey: ['catalog', applicationId] },
                  { throwOnError: true },
                )
                .then(loadHead)
                .catch(() => toast.error(m.catalog_failed()));
            }}
          >
            {m.catalog_reload()}
          </Button>
        </div>
      )}
      {!entry.archivedAt && draft && (
        <Editor
          key={revision}
          applicationId={applicationId}
          entry={entry}
          select={select}
          initial={draft}
          stale={stale}
          onPublished={loadHead}
        />
      )}
    </div>
  );
}
function Editor({
  applicationId,
  entry,
  select,
  initial,
  stale = false,
  onPublished,
}: Props & {
  entry?: CatalogEntry;
  initial: { json: string; expectedLatestVersion?: number };
  stale?: boolean;
  onPublished?: () => void;
}) {
  const client = useQueryClient();
  const [draft, setDraft] = useState(initial.json);
  const [name, setName] = useState('');
  const [displayName, setDisplayName] = useState('');
  const validation = useMutation({
    mutationFn: (json: string) =>
      validateDefinition({ data: { applicationId, json } }),
    onError: () => toast.error(m.catalog_invalid()),
  });
  const retry = useRef<{ json: string; key: string } | null>(null);
  const mutation = useMutation({
    mutationFn: async (json: string | null) => {
      if (json === null && entry)
        return archiveEntry({ data: { applicationId, id: entry.id } });
      if (!json) throw new Error();
      if (retry.current?.json !== json)
        retry.current = { json, key: crypto.randomUUID() };
      return publishVersion({
        data: { applicationId, id: entry?.id ?? null, ...retry.current },
      });
    },
    onError: () => toast.error(m.catalog_failed()),
    onSuccess: async (result) => {
      if (result.kind === 'rejected') {
        toast.error(result.message);
        return;
      }
      retry.current = null;
      await client.invalidateQueries({ queryKey: ['catalog', applicationId] });
      if (entry && result.value) onPublished?.();
      select(result.value ?? null);
    },
  });
  function submit() {
    if (stale) return;
    try {
      const body = parseCatalogDraft(draft);
      const payload = entry
        ? { body, expectedLatestVersion: initial.expectedLatestVersion }
        : { body, name, displayName };
      const schema = entry ? zPublishCatalogVersion : zCreateCatalogEntry;
      if (!schema.safeParse(payload).success) {
        toast.error(m.catalog_invalid());
        return;
      }
      mutation.mutate(JSON.stringify(payload));
    } catch (error) {
      toast.error(
        error instanceof UnsafeJsonNumberError
          ? m.catalog_integer_range()
          : m.catalog_invalid(),
      );
    }
  }
  return (
    <div className="min-w-0 space-y-3">
      {!entry && (
        <>
          <Label htmlFor="catalog-name">{m.catalog_name()}</Label>
          <Input
            id="catalog-name"
            value={name}
            onChange={(e) => setName(e.target.value)}
          />
          <Label htmlFor="catalog-display">{m.catalog_display()}</Label>
          <Input
            id="catalog-display"
            value={displayName}
            onChange={(e) => setDisplayName(e.target.value)}
          />
        </>
      )}
      <Label htmlFor="catalog-json">{m.catalog_json()}</Label>
      <Textarea
        id="catalog-json"
        className="min-h-48 font-mono text-xs"
        value={draft}
        onChange={(e) => setDraft(e.target.value)}
      />
      <div className="flex flex-wrap gap-2">
        <Button
          variant="outline"
          disabled={validation.isPending}
          onClick={() => validation.mutate(draft)}
        >
          {m.catalog_validate()}
        </Button>
        <Button disabled={mutation.isPending || stale} onClick={submit}>
          {m.catalog_publish()}
        </Button>
        {entry && (
          <Button
            disabled={mutation.isPending}
            variant="outline"
            onClick={() => {
              if (window.confirm(m.catalog_confirm())) mutation.mutate(null);
            }}
          >
            {m.catalog_archive()}
          </Button>
        )}
      </div>
      {validation.isSuccess && validation.variables === draft && (
        <div aria-live="polite" className="text-sm">
          {validation.data.length === 0 ? (
            m.catalog_valid()
          ) : (
            <ul className="space-y-1">
              {validation.data.map(({ path, code, message }, i) => (
                <li key={`${path}-${code}-${i}`}>
                  <code>{path}</code> ({code}) {message}
                </li>
              ))}
            </ul>
          )}
        </div>
      )}
    </div>
  );
}
