import {
  safeJsonNumber,
  zPreviewPlanPublication,
  type PlanSummary,
  type PublicationDestination,
  type PreviewPlanPublication,
} from '@sezzlee/patina-contracts/admin';
import { useMutation, useQuery } from '@tanstack/react-query';
import { useServerFn } from '@tanstack/react-start';
import { useState } from 'react';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Textarea } from '@/components/ui/textarea';
import { previewPlanPublication } from '@/functions/runs.functions';
import { catalogQuery, versionsQuery } from '@/queries';
import { m } from '@/paraglide/messages';

export function PlanPublication({
  applicationId,
  plan,
}: {
  applicationId: string;
  plan: PlanSummary;
}) {
  const preview = useServerFn(previewPlanPublication);
  const [destination, setDestination] = useState<PublicationDestination>({
    type: 'create',
    name: '',
    displayName: '',
  });
  const [draft, setDraft] = useState('');
  const [invalid, setInvalid] = useState(false);
  const request = (body: PreviewPlanPublication) =>
    preview({
      data: {
        application_id: applicationId,
        root_id: plan.rootId,
        plan_id: plan.planId,
        body,
      },
    });
  const discovery = useMutation({
    mutationFn: request,
    onSuccess: ({ slots }) => {
      setDraft(
        JSON.stringify(
          {
            templates: slots.map(({ slot }) => ({
              slot,
              parts: [{ type: 'input', name: slot }],
            })),
          },
          null,
          2,
        ),
      );
    },
  });
  const review = useMutation({ mutationFn: request });
  const revision = plan.activeRevision;
  const source = discovery.data;
  const catalog = useQuery({
    ...catalogQuery(applicationId),
    enabled: !!source,
  });
  const selected = destination.type === 'version' ? destination : null;
  const history = useQuery({
    ...versionsQuery(applicationId, selected?.entryId ?? ''),
    enabled: !!selected,
  });
  const head = history.data?.[0];
  const stale =
    selected &&
    (head?.version !== selected.expectedLatestVersion ||
      !catalog.data?.some(
        (entry) =>
          entry.id === selected.entryId &&
          !entry.archivedAt &&
          entry.latestVersion === selected.expectedLatestVersion,
      ));
  const candidate = stale ? undefined : review.data;
  const change = candidate?.schemaChange;

  function choose(next: PublicationDestination) {
    setDestination(next);
    review.reset();
    setInvalid(false);
  }

  function check() {
    try {
      const mapping: unknown = JSON.parse(draft, safeJsonNumber);
      const parsed = zPreviewPlanPublication
        .omit({ revision: true, destination: true })
        .safeParse(mapping);
      if (parsed.success && parsed.data.templates) {
        review.mutate({ ...parsed.data, revision, destination });
        return;
      }
    } catch {
      // Parser errors can contain submitted text.
    }
    setInvalid(true);
  }

  return (
    <section className="mt-4 grid min-w-0 gap-3 border-t pt-4">
      <h4 className="font-medium">{m.plans_preview()}</h4>
      <p className="text-muted-foreground">{m.plans_preview_hint()}</p>
      {!source && (
        <Button
          variant="outline"
          className="justify-self-start"
          disabled={discovery.isPending}
          onClick={() => discovery.mutate({ revision })}
        >
          {discovery.isPending ? m.common_loading() : m.plans_discover()}
        </Button>
      )}
      {discovery.isError && <p role="alert">{m.plans_unavailable()}</p>}
      {source && (
        <>
          <ul className="grid gap-1 font-mono text-xs wrap-anywhere">
            {source.slots.map(({ slot, agent }) => (
              <li key={slot}>
                {slot} → {agent.id} · v{agent.version}
              </li>
            ))}
          </ul>
          <p>{m.plans_direct({ count: source.directInvocations })}</p>
          {source.nestedWorkflows && <p>{m.plans_nested()}</p>}
          <details>
            <summary className="cursor-pointer">{m.plans_output()}</summary>
            <pre className="overflow-auto p-2 text-xs">
              {source.outputSchema}
            </pre>
          </details>
          <fieldset className="grid min-w-0 gap-2" disabled={review.isPending}>
            <legend>{m.plans_destination()}</legend>
            <div className="flex flex-wrap gap-1">
              <Button
                variant={selected ? 'outline' : 'secondary'}
                aria-pressed={!selected}
                onClick={() =>
                  choose({ type: 'create', name: '', displayName: '' })
                }
              >
                {m.catalog_new()}
              </Button>
              {catalog.data
                ?.filter(
                  (entry) => entry.kind === 'workflow' && !entry.archivedAt,
                )
                .map((entry) => {
                  const active =
                    selected?.entryId === entry.id &&
                    selected.expectedLatestVersion === entry.latestVersion;
                  return (
                    <Button
                      key={entry.id}
                      variant={active ? 'secondary' : 'outline'}
                      aria-pressed={active}
                      className="max-w-full"
                      onClick={() => {
                        choose({
                          type: 'version',
                          entryId: entry.id,
                          expectedLatestVersion: entry.latestVersion,
                        });
                        if (selected?.entryId === entry.id)
                          void history.refetch();
                      }}
                    >
                      <span className="truncate">{entry.displayName}</span> · v
                      {entry.latestVersion}
                    </Button>
                  );
                })}
              <Button
                variant="ghost"
                disabled={catalog.isFetching}
                onClick={() => {
                  review.reset();
                  void catalog.refetch();
                  if (selected) void history.refetch();
                }}
              >
                {m.common_refresh()}
              </Button>
            </div>
            {destination.type === 'create' && (
              <div className="grid gap-2 md:grid-cols-2">
                <label>
                  {m.catalog_name()}
                  <Input
                    value={destination.name}
                    onChange={(e) =>
                      choose({ ...destination, name: e.target.value })
                    }
                  />
                </label>
                <label>
                  {m.catalog_display()}
                  <Input
                    value={destination.displayName}
                    onChange={(e) =>
                      choose({ ...destination, displayName: e.target.value })
                    }
                  />
                </label>
              </div>
            )}
            {selected && (
              <p className="font-mono text-xs wrap-anywhere">
                {selected.entryId} · v{selected.expectedLatestVersion}
              </p>
            )}
            {(catalog.isError || (selected && history.isError)) && (
              <p role="alert">{m.plans_review_failed()}</p>
            )}
            {stale && !history.isFetching && (
              <p role="alert">{m.plans_stale()}</p>
            )}
          </fieldset>
          <p className="text-muted-foreground">{m.plans_mapping_hint()}</p>
          <label className="grid min-w-0 gap-2">
            {m.plans_mapping()}
            <Textarea
              className="max-h-96 font-mono text-xs"
              spellCheck={false}
              value={draft}
              aria-invalid={invalid}
              disabled={review.isPending}
              onChange={(event) => {
                setDraft(event.target.value);
                setInvalid(false);
                review.reset();
              }}
            />
          </label>
          {invalid && <p role="alert">{m.plans_bad_json()}</p>}
          <Button
            variant="outline"
            className="justify-self-start"
            disabled={
              review.isPending ||
              !!stale ||
              (destination.type === 'create' &&
                (!destination.name || !destination.displayName.trim()))
            }
            onClick={check}
          >
            {review.isPending ? m.common_loading() : m.plans_review()}
          </Button>
          {review.isError && <p role="alert">{m.plans_review_failed()}</p>}
          <div aria-live="polite" className="grid min-w-0 gap-2 wrap-anywhere">
            {candidate?.issues.map(({ code, slot }) => (
              <p key={code}>
                {slot && <code>{slot} · </code>}
                {code}
              </p>
            ))}
            {candidate?.valid && (
              <>
                <p>
                  {m.plans_digest()} · <code>{candidate.definitionDigest}</code>
                </p>
                {change?.inputChanged && <p>{m.plans_input_changed()}</p>}
                {change?.outputChanged && <p>{m.plans_output_changed()}</p>}
                {change?.acknowledgmentRequired && (
                  <p className="font-medium">{m.plans_ack()}</p>
                )}
                <div
                  className={selected ? 'grid gap-2 md:grid-cols-2' : 'grid'}
                >
                  {selected && head && (
                    <figure className="min-w-0">
                      <figcaption>v{head.version}</figcaption>
                      <pre className="max-h-96 overflow-auto rounded-lg bg-muted p-3 text-xs">
                        {head.json}
                      </pre>
                    </figure>
                  )}
                  <figure className="min-w-0">
                    <figcaption>{m.plans_preview()}</figcaption>
                    <pre className="max-h-96 overflow-auto rounded-lg bg-muted p-3 text-xs">
                      {candidate.resolved}
                    </pre>
                  </figure>
                </div>
              </>
            )}
          </div>
        </>
      )}
    </section>
  );
}
