import { applicationIdSchema } from '@sezzlee/patina-contracts/admin';
import { useSuspenseQuery } from '@tanstack/react-query';
import { Link, createFileRoute } from '@tanstack/react-router';
import { ActivityIcon } from 'lucide-react';
import { z } from 'zod';
import { GatewayCard } from '@/components/application/gateway-card';
import { KeysCard } from '@/components/application/keys-card';
import { McpServersCard } from '@/components/application/mcp-servers-card';
import { ProfileAccessCard } from '@/components/application/profile-access-card';
import { SettingsCard } from '@/components/application/settings-card';
import { PageBody, PageHeader } from '@/components/page-header';
import { SharedSkillsAccessCard } from '@/components/skills/shared-skills-access-card';
import { CatalogCard } from '@/components/application/catalog-card';
import { SkillsCard } from '@/components/skills/skills-card';
import { Button } from '@/components/ui/button';
import { formatTimestamp } from '@/lib/format';
import { m } from '@/paraglide/messages';
import {
  applicationGatewayQuery,
  applicationMcpServersQuery,
  applicationQuery,
  enabledSharedSkillsQuery,
  profilesQuery,
  skillsQuery,
  catalogQuery,
} from '@/queries';

const paramsSchema = z.object({ applicationId: applicationIdSchema });

export const Route = createFileRoute('/applications/$applicationId')({
  params: { parse: (params) => paramsSchema.parse(params) },
  loader: ({ context, params }) =>
    Promise.all([
      context.queryClient.query({
        ...applicationQuery(params.applicationId),
        staleTime: 'static',
      }),
      context.queryClient.query({ ...profilesQuery, staleTime: 'static' }),
      context.queryClient.query({
        ...applicationGatewayQuery(params.applicationId),
        staleTime: 'static',
      }),
      context.queryClient.query({
        ...applicationMcpServersQuery(params.applicationId),
        staleTime: 'static',
      }),
      context.queryClient.query(catalogQuery(params.applicationId)),
      context.queryClient.query(skillsQuery(params.applicationId)),
      context.queryClient.query(skillsQuery(null)),
      context.queryClient.query(enabledSharedSkillsQuery(params.applicationId)),
    ]),
  component: ApplicationPage,
});

function ApplicationPage() {
  const { applicationId } = Route.useParams();
  const { data: application } = useSuspenseQuery(
    applicationQuery(applicationId),
  );
  const { data: profiles } = useSuspenseQuery(profilesQuery);
  const { data: gateway } = useSuspenseQuery(
    applicationGatewayQuery(applicationId),
  );
  const { data: mcpServers } = useSuspenseQuery(
    applicationMcpServersQuery(applicationId),
  );
  const { data: ownSkills } = useSuspenseQuery(skillsQuery(applicationId));
  const { data: sharedSkills } = useSuspenseQuery(skillsQuery(null));
  const { data: enabledSharedSkills } = useSuspenseQuery(
    enabledSharedSkillsQuery(applicationId),
  );

  return (
    <>
      <PageHeader
        title={application.name}
        description={
          <>
            <span className="font-mono">{application.id}</span> ·{' '}
            {m.applications_created_on({
              date: formatTimestamp(application.createdAt),
            })}
          </>
        }
        actions={
          <Button variant="outline" asChild>
            <Link to="/runs" search={{ applicationId: application.id }}>
              <ActivityIcon data-icon="inline-start" />
              {m.nav_runs()}
            </Link>
          </Button>
        }
      />
      <PageBody>
        <div className="grid gap-6 xl:grid-cols-2">
          <div className="flex flex-col gap-6">
            <KeysCard application={application} />
            <ProfileAccessCard application={application} profiles={profiles} />
          </div>
          {/* Keyed so a refetch after saving starts the form from the stored values. */}
          <SettingsCard
            key={application.settingsVersion}
            application={application}
          />
        </div>
        {gateway === null ? (
          <p className="text-sm text-muted-foreground">
            {m.applications_no_gateway()}{' '}
            <Link
              to="."
              hash="gateway-registration"
              className="underline underline-offset-4"
            >
              {m.applications_add_gateway()}
            </Link>
          </p>
        ) : (
          <GatewayCard applicationId={applicationId} gateway={gateway} />
        )}
        <McpServersCard applicationId={applicationId} servers={mcpServers} />
        <CatalogCard key={applicationId} applicationId={applicationId} />
        <SkillsCard
          owner={applicationId}
          skills={ownSkills}
          title={m.applications_skills()}
          description={m.applications_skills_help()}
        />
        <SharedSkillsAccessCard
          applicationId={applicationId}
          shared={sharedSkills}
          enabled={enabledSharedSkills}
        />
      </PageBody>
    </>
  );
}
