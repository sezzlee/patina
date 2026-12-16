import { m } from '@/paraglide/messages';
import type { AdminProfile } from '@sezzlee/patina-contracts/admin';
import { useSuspenseQuery } from '@tanstack/react-query';
import { Link, createFileRoute, notFound } from '@tanstack/react-router';
import { ChevronLeftIcon } from 'lucide-react';
import { PageBody, PageHeader } from '@/components/page-header';
import {
  ProfileApplications,
  ProfileHistory,
} from '@/components/profile/profile-activity';
import { useProfileConnections } from '@/components/profile/use-profile-connections';
import { ProfileEditor } from '@/components/profile-revision-dialog';
import { useRelativeTimeNow } from '@/hooks/use-live-clock';
import { formatRelativeTime, formatTimestamp } from '@/lib/format';
import {
  profilesQuery,
  providerKeysQuery,
  subscriptionsQuery,
} from '@/queries';

export const Route = createFileRoute('/profiles/$profileId')({
  loader: async ({ context, params }) => {
    const [profiles] = await Promise.all([
      context.queryClient.query({ ...profilesQuery, staleTime: 0 }),
      context.queryClient.query({ ...subscriptionsQuery, staleTime: 'static' }),
      context.queryClient.query({ ...providerKeysQuery, staleTime: 'static' }),
    ]);
    if (!profiles.some(({ id }) => id === params.profileId)) {
      throw notFound();
    }
  },
  component: ProfilePage,
});

function PublishedRevision({ profile }: { profile: AdminProfile }) {
  const nowMs = useRelativeTimeNow();
  return (
    <span title={formatTimestamp(profile.createdAt)}>
      {m.profiles_revision_published({
        revision: String(profile.revision),
        when:
          nowMs === undefined
            ? formatTimestamp(profile.createdAt)
            : formatRelativeTime(profile.createdAt, nowMs),
      })}
    </span>
  );
}

function ProfilePage() {
  const { profileId } = Route.useParams();
  const { data: profiles } = useSuspenseQuery(profilesQuery);
  const { credentials } = useProfileConnections();
  const profile = profiles.find(({ id }) => id === profileId);
  if (profile === undefined) {
    throw notFound();
  }

  return (
    <>
      <PageHeader
        title={
          <span className="flex items-center gap-2">
            <Link
              to="/profiles"
              aria-label={m.nav_profiles()}
              className="-ml-1 rounded-md p-0.5 text-muted-foreground hover:bg-accent hover:text-foreground"
            >
              <ChevronLeftIcon className="size-5" />
            </Link>
            {profile.displayName}
          </span>
        }
        description={
          <span className="flex flex-wrap items-center gap-x-3 gap-y-1">
            <span className="font-mono-literal text-xs">{profile.id}</span>
            <PublishedRevision profile={profile} />
          </span>
        }
      />
      <PageBody>
        <div className="mx-auto w-full max-w-5xl">
          <div className="divide-y">
            <ProfileApplications profile={profile} />
            <ProfileEditor
              key={profile.id}
              profile={profile}
              credentials={credentials}
            />
            <ProfileHistory profile={profile} />
          </div>
        </div>
      </PageBody>
    </>
  );
}
