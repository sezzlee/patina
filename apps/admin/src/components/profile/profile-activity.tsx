import type {
  AdminProfile,
  ProfileRevisionSummary,
} from '@sezzlee/patina-contracts/admin';
import { useQuery } from '@tanstack/react-query';
import { Link, useLocation } from '@tanstack/react-router';
import { ChevronRightIcon } from 'lucide-react';
import { useEffect } from 'react';
import { PageSection } from '@/components/page-section';
import { Badge } from '@/components/ui/badge';
import { Skeleton } from '@/components/ui/skeleton';
import { useRelativeTimeNow } from '@/hooks/use-live-clock';
import { formatRelativeTime, formatTimestamp } from '@/lib/format';
import { m } from '@/paraglide/messages';
import { profileRevisionsQuery } from '@/queries';
import { ModelDetails, useModelCatalog } from './model-fields';
import { selectedProfileModels } from './model-catalog';

export function ProfileApplications({ profile }: { profile: AdminProfile }) {
  return (
    <PageSection
      title={m.profiles_used_by()}
      description={m.profiles_used_by_hint()}
    >
      {profile.applications.length === 0 ? (
        <p className="rounded-lg border border-dashed px-4 py-3 text-sm text-muted-foreground">
          {m.profiles_used_by_none()}
        </p>
      ) : (
        <ul className="divide-y overflow-hidden rounded-lg border bg-card">
          {profile.applications.map((application) => (
            <li key={application.id}>
              <Link
                to="/applications/$applicationId"
                params={{ applicationId: application.id }}
                className="flex items-center justify-between gap-3 px-4 py-2.5 text-sm hover:bg-accent/50"
              >
                <span className="font-medium">{application.name}</span>
                <ChevronRightIcon
                  aria-hidden
                  className="size-4 text-muted-foreground"
                />
              </Link>
            </li>
          ))}
        </ul>
      )}
    </PageSection>
  );
}

export function ProfileHistory({ profile }: { profile: AdminProfile }) {
  const nowMs = useRelativeTimeNow();
  const { data, isPending, isError } = useQuery(
    profileRevisionsQuery(profile.id),
  );

  const hash = useLocation({ select: (location) => location.hash });
  // The revision list can arrive after the router has tried to scroll.
  useEffect(() => {
    if (data && hash.startsWith('revision-')) {
      const target =
        document.getElementById(hash) ??
        document.getElementById('revision-history');
      target?.scrollIntoView({ block: 'center' });
    }
  }, [data, hash]);

  return (
    <PageSection
      id="revision-history"
      title={m.profiles_history()}
      description={m.profiles_history_hint()}
    >
      {isPending ? (
        <div className="flex flex-col gap-2">
          <Skeleton className="h-12" />
          <Skeleton className="h-12" />
        </div>
      ) : isError ? (
        <p className="text-sm text-muted-foreground">
          {m.profiles_history_unavailable()}
        </p>
      ) : (
        <ol className="flex flex-col">
          {data.map((revision, index) => (
            <li
              key={revision.revision}
              id={`revision-${revision.revision}`}
              className="relative flex gap-4 pb-5 last:pb-0 target:rounded-md target:bg-accent"
            >
              {index < data.length - 1 ? (
                <span
                  aria-hidden
                  className="absolute top-5 bottom-0 left-[5px] w-px bg-border"
                />
              ) : null}
              <span
                aria-hidden
                className={
                  revision.revision === profile.revision
                    ? 'mt-1.5 size-[11px] shrink-0 rounded-full bg-primary'
                    : 'mt-1.5 size-[11px] shrink-0 rounded-full border-2 border-border bg-background'
                }
              />
              <div className="flex min-w-0 flex-col gap-1">
                <div className="flex flex-wrap items-center gap-2 text-sm">
                  <span className="font-mono-literal font-medium">
                    r{revision.revision}
                  </span>
                  <span
                    className="text-muted-foreground"
                    title={formatTimestamp(revision.createdAt)}
                  >
                    {nowMs === undefined
                      ? formatTimestamp(revision.createdAt)
                      : formatRelativeTime(revision.createdAt, nowMs)}
                  </span>
                  {revision.revision === profile.revision ? (
                    <Badge variant="secondary">{m.profiles_live()}</Badge>
                  ) : null}
                </div>
                <ul className="flex flex-col gap-0.5 text-xs text-muted-foreground">
                  {describeChanges(revision, data[index + 1]).map((line) => (
                    <li key={line}>{line}</li>
                  ))}
                </ul>
                <RevisionWarnings revision={revision} />
              </div>
            </li>
          ))}
        </ol>
      )}
    </PageSection>
  );
}

function RevisionWarnings({ revision }: { revision: ProfileRevisionSummary }) {
  const selected = selectedProfileModels(
    revision.model ?? '',
    revision.allowedModels,
  );
  const { catalogById } = useModelCatalog(
    revision.credentialRef ?? '',
    selected,
  );
  return selected.map((id) => {
    const item = catalogById.get(id);
    return item ? <ModelDetails key={id} model={item} warningsOnly /> : null;
  });
}

function describeChanges(
  revision: ProfileRevisionSummary,
  previous: ProfileRevisionSummary | undefined,
): string[] {
  if (revision.revision === 1) {
    return [
      m.profiles_change_created({ model: revision.model ?? m.common_none() }),
    ];
  }
  if (previous === undefined || previous.revision !== revision.revision - 1)
    return [m.profiles_change_unavailable()];
  const changes: string[] = [];
  if (revision.model !== previous.model) {
    changes.push(
      m.profiles_change_model({
        from: previous.model ?? m.common_none(),
        to: revision.model ?? m.common_none(),
      }),
    );
  }
  if (revision.credentialRef !== previous.credentialRef) {
    changes.push(m.profiles_change_connection());
  }
  if (
    revision.allowedModels.length !== previous.allowedModels.length ||
    revision.allowedModels.some(
      (model) => !previous.allowedModels.includes(model),
    )
  ) {
    changes.push(
      m.profiles_change_more_models({ count: revision.allowedModels.length }),
    );
  }
  if (
    revision.limits.deadlineMs !== previous.limits.deadlineMs ||
    revision.limits.maxModelCalls !== previous.limits.maxModelCalls ||
    revision.limits.maxOutputTokens !== previous.limits.maxOutputTokens
  ) {
    changes.push(m.profiles_change_limits());
  }
  return changes.length === 0 ? [m.profiles_change_other()] : changes;
}
