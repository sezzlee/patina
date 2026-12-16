import { PageSection } from '@/components/page-section';
import type {
  AdminProfile,
  ApplicationDetail,
} from '@sezzlee/patina-contracts/admin';
import { useServerFn } from '@tanstack/react-start';
import { Badge } from '@/components/ui/badge';
import { Switch } from '@/components/ui/switch';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { setProfileAccess } from '@/functions/applications.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { profilesQuery } from '@/queries';
import { m } from '@/paraglide/messages';

export function ProfileAccessCard({
  application,
  profiles,
}: {
  application: Pick<ApplicationDetail, 'id' | 'profileIds'>;
  profiles: AdminProfile[];
}) {
  const access = useAdminChange({
    change: useServerFn(setProfileAccess),
    invalidates: [['applications', application.id], profilesQuery.queryKey],
  });
  const allowed = new Set(application.profileIds);

  return (
    <PageSection
      title={m.applications_profiles_title()}
      description={m.applications_profiles_help()}
    >
      {profiles.length === 0 ? (
        <p className="text-sm text-muted-foreground">
          {m.applications_profiles_empty()}
        </p>
      ) : (
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>{m.applications_profiles_profile()}</TableHead>
              <TableHead>{m.applications_profiles_type()}</TableHead>
              <TableHead>{m.applications_profiles_revision()}</TableHead>
              <TableHead className="text-right">
                {m.applications_profiles_access()}
              </TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {profiles.map((profile) => {
              const isAllowed = allowed.has(profile.id);
              const pending =
                access.isPending &&
                access.variables.data.profileId === profile.id;
              return (
                <TableRow key={profile.id}>
                  <TableCell>
                    <div className="flex flex-col">
                      <span className="font-medium">{profile.displayName}</span>
                      <span className="font-mono text-xs text-muted-foreground">
                        {profile.id}
                      </span>
                    </div>
                  </TableCell>
                  <TableCell>
                    <Badge variant="outline">{profile.adapterKind}</Badge>
                  </TableCell>
                  <TableCell>{profile.revision}</TableCell>
                  <TableCell className="text-right">
                    <Switch
                      aria-label={m.applications_profiles_access_name({
                        name: profile.displayName,
                      })}
                      checked={isAllowed}
                      disabled={pending}
                      onCheckedChange={(next) =>
                        access.mutate({
                          data: {
                            applicationId: application.id,
                            profileId: profile.id,
                            allowed: next,
                          },
                        })
                      }
                    />
                  </TableCell>
                </TableRow>
              );
            })}
          </TableBody>
        </Table>
      )}
    </PageSection>
  );
}
