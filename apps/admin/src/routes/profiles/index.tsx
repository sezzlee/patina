import { m } from '@/paraglide/messages';
import type { AdminProfile } from '@sezzlee/patina-contracts/admin';
import { useSuspenseQuery } from '@tanstack/react-query';
import { Link, createFileRoute, useNavigate } from '@tanstack/react-router';
import { ChevronRightIcon, LayersIcon, PlusIcon } from 'lucide-react';
import { useMemo } from 'react';
import { PageBody, PageHeader } from '@/components/page-header';
import { ManualModelBadge } from '@/components/profile/manual-model-badge';
import {
  CredentialCell,
  credentialFamilyOf,
  modelOf,
} from '@/components/profile/profile-connection';
import { useProfileConnections } from '@/components/profile/use-profile-connections';
import { NewProfileDialog } from '@/components/profile-revision-dialog';
import { ProviderLogo } from '@/components/providers/provider-logo';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Empty,
  EmptyDescription,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from '@/components/ui/empty';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { useRelativeTimeNow } from '@/hooks/use-live-clock';
import { formatRelativeTime, formatTimestamp } from '@/lib/format';
import {
  profilesQuery,
  providerKeysQuery,
  subscriptionsQuery,
} from '@/queries';

export const Route = createFileRoute('/profiles/')({
  loader: ({ context }) =>
    Promise.all([
      context.queryClient.query({ ...profilesQuery, staleTime: 'static' }),
      context.queryClient.query({ ...subscriptionsQuery, staleTime: 'static' }),
      context.queryClient.query({ ...providerKeysQuery, staleTime: 'static' }),
    ]),
  component: ProfilesPage,
});

function ProfilesPage() {
  const { data: profiles } = useSuspenseQuery(profilesQuery);
  const connections = useProfileConnections();
  const existingIds = useMemo(
    () => new Set<string>(profiles.map(({ id }) => id)),
    [profiles],
  );

  return (
    <>
      <PageHeader
        title={m.nav_profiles()}
        description={m.profiles_description()}
        actions={
          <NewProfileDialog
            existingIds={existingIds}
            credentials={connections.credentials}
            trigger={
              <Button>
                <PlusIcon data-icon="inline-start" />
                {m.profiles_new()}
              </Button>
            }
          />
        }
      />
      <PageBody>
        {profiles.length === 0 ? (
          <Empty>
            <EmptyHeader>
              <EmptyMedia variant="icon">
                <LayersIcon />
              </EmptyMedia>
              <EmptyTitle>{m.profiles_empty()}</EmptyTitle>
              <EmptyDescription>{m.profiles_empty_help()}</EmptyDescription>
            </EmptyHeader>
          </Empty>
        ) : (
          <div className="overflow-hidden rounded-xl border bg-card">
            <ProfilesTable profiles={profiles} connections={connections} />
          </div>
        )}
      </PageBody>
    </>
  );
}

function ProfilesTable({
  profiles,
  connections,
}: {
  profiles: AdminProfile[];
  connections: ReturnType<typeof useProfileConnections>;
}) {
  const navigate = useNavigate();
  const nowMs = useRelativeTimeNow();
  const { credentials, apiKeyProviders, modelsByRef } = connections;
  const usable = useMemo(
    () => new Set(credentials.map(({ reference }) => reference)),
    [credentials],
  );
  return (
    <Table>
      <TableHeader>
        <TableRow>
          <TableHead>{m.applications_profiles_profile()}</TableHead>
          <TableHead>{m.common_model()}</TableHead>
          <TableHead>{m.common_connection()}</TableHead>
          <TableHead>{m.profiles_updated()}</TableHead>
          <TableHead className="w-0">
            <span className="sr-only">{m.common_action()}</span>
          </TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {profiles.map((profile) => {
          const model = modelOf(profile);
          const family = credentialFamilyOf(
            profile.credentialRef,
            apiKeyProviders,
            model,
          );
          const discoveredModels =
            profile.credentialRef === null
              ? undefined
              : modelsByRef.get(profile.credentialRef);
          const manual =
            model !== undefined &&
            discoveredModels !== undefined &&
            !discoveredModels.has(model);
          return (
            <TableRow
              key={profile.id}
              className="cursor-pointer"
              onClick={(event) => {
                if (
                  event.target instanceof Element &&
                  event.target.closest('a, button')
                )
                  return;
                void navigate({
                  to: '/profiles/$profileId',
                  params: { profileId: profile.id },
                });
              }}
            >
              <TableCell>
                <Link
                  to="/profiles/$profileId"
                  params={{ profileId: profile.id }}
                  className="flex flex-col gap-0.5 rounded-sm"
                >
                  <span className="font-medium">{profile.displayName}</span>
                  <span className="font-mono-literal text-xs text-muted-foreground">
                    {profile.id}
                  </span>
                </Link>
              </TableCell>
              <TableCell>
                <div className="flex items-center gap-2">
                  {family === undefined ? null : (
                    <ProviderLogo provider={family} className="size-4" />
                  )}
                  <span className="font-mono-literal text-xs">
                    {model ?? m.common_none()}
                  </span>
                  {manual ? <ManualModelBadge compact /> : null}
                  {profile.allowedModels.length > 0 ? (
                    <Badge
                      variant="outline"
                      className="h-5 px-1.5 text-[10px] font-normal tabular-nums"
                    >
                      +{profile.allowedModels.length}
                    </Badge>
                  ) : null}
                </div>
              </TableCell>
              <TableCell>
                <CredentialCell
                  reference={profile.credentialRef}
                  apiKeyProviders={apiKeyProviders}
                  usable={
                    profile.credentialRef !== null &&
                    usable.has(profile.credentialRef)
                  }
                />
              </TableCell>
              <TableCell className="text-xs text-muted-foreground">
                <span title={formatTimestamp(profile.createdAt)}>
                  {nowMs === undefined
                    ? formatTimestamp(profile.createdAt)
                    : formatRelativeTime(profile.createdAt, nowMs)}
                </span>
              </TableCell>
              <TableCell>
                <ChevronRightIcon
                  aria-hidden
                  className="size-4 text-muted-foreground"
                />
              </TableCell>
            </TableRow>
          );
        })}
      </TableBody>
    </Table>
  );
}
