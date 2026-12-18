import { applicationIdSchema } from '@sezzlee/patina-contracts/admin';
import { useSuspenseQuery } from '@tanstack/react-query';
import { Link, createFileRoute } from '@tanstack/react-router';
import { ActivityIcon } from 'lucide-react';
import { useState } from 'react';
import { z } from 'zod';
import { GatewayCard } from '@/components/application/gateway-card';
import { KeysCard } from '@/components/application/keys-card';
import { PluginsCard } from '@/components/application/plugins-card';
import { McpServersCard } from '@/components/application/mcp-servers-card';
import { ProfileAccessCard } from '@/components/application/profile-access-card';
import {
  ApplicationSettings,
  GatewayRegistrationForm,
} from '@/components/application/settings-card';
import { ApplicationReadiness } from '@/components/application/readiness';
import { PageSection } from '@/components/page-section';
import { SectionNav } from '@/components/section-nav';
import { PageBody, PageHeader } from '@/components/page-header';
import { SharedSkillsAccessCard } from '@/components/skills/shared-skills-access-card';
import { CatalogCard } from '@/components/application/catalog-card';
import { SkillsCard } from '@/components/skills/skills-card';
import { Button } from '@/components/ui/button';
import { formatTimestamp } from '@/lib/format';
import { m } from '@/paraglide/messages';
import {
  applicationGatewayQuery,
  applicationMcpOAuthReturnUrisQuery,
  applicationMcpServersQuery,
  applicationQuery,
  enabledSharedSkillsQuery,
  pluginsQuery,
  profilesQuery,
  skillsQuery,
  catalogQuery,
  providerKeysQuery,
  subscriptionsQuery,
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
      context.queryClient.query({ ...subscriptionsQuery, staleTime: 'static' }),
      context.queryClient.query({ ...providerKeysQuery, staleTime: 'static' }),
      context.queryClient.query({
        ...applicationGatewayQuery(params.applicationId),
        staleTime: 'static',
      }),
      context.queryClient.query({
        ...applicationMcpServersQuery(params.applicationId),
        staleTime: 'static',
      }),
      context.queryClient.query({
        ...applicationMcpOAuthReturnUrisQuery(params.applicationId),
        staleTime: 'static',
      }),
      context.queryClient.query(pluginsQuery(params.applicationId)),
      context.queryClient.query(catalogQuery(params.applicationId)),
      context.queryClient.query(skillsQuery(params.applicationId)),
      context.queryClient.query(skillsQuery(null)),
      context.queryClient.query(enabledSharedSkillsQuery(params.applicationId)),
    ]),
  remountDeps: ({ params }) => params.applicationId,
  component: ApplicationPage,
});

const SECTIONS = [
  { id: 'keys', label: m.applications_keys_title },
  { id: 'profiles', label: m.applications_profiles_title },
  { id: 'tools', label: m.applications_nav_tools },
  { id: 'plugins', label: m.plugins_title },
  { id: 'mcp-servers', label: m.applications_nav_mcp_servers },
  { id: 'skills', label: m.applications_nav_skills },
  { id: 'permissions', label: m.applications_section_permissions },
  { id: 'capacity', label: m.applications_section_capacity },
  { id: 'retention', label: m.applications_settings_retention },
  { id: 'advanced', label: m.profiles_advanced },
  { id: 'definitions', label: m.catalog_title },
] as const;

function ApplicationPage() {
  const { applicationId } = Route.useParams();
  const { data: application } = useSuspenseQuery(
    applicationQuery(applicationId),
  );
  // Preserve the original version for optimistic concurrency while editing.
  const [draftBase, setDraftBase] = useState<typeof application>();
  const settings = draftBase ?? application;
  const { data: profiles } = useSuspenseQuery(profilesQuery);
  const { data: gateway } = useSuspenseQuery(
    applicationGatewayQuery(applicationId),
  );
  const { data: mcpServers } = useSuspenseQuery(
    applicationMcpServersQuery(applicationId),
  );
  const { data: mcpReturnUris } = useSuspenseQuery(
    applicationMcpOAuthReturnUrisQuery(applicationId),
  );
  const { data: plugins } = useSuspenseQuery(pluginsQuery(applicationId));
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
        <div className="mx-auto grid w-full max-w-6xl gap-10 xl:grid-cols-[11rem_minmax(0,1fr)]">
          <SectionNav label={m.applications_sections()} sections={SECTIONS} />
          <div className="min-w-0">
            <ApplicationReadiness
              editingSettings={draftBase !== undefined}
              application={application}
              profiles={profiles}
            />
            <div className="divide-y">
              <div id="keys" className="scroll-mt-6">
                <KeysCard application={application} />
              </div>
              <div id="profiles" className="scroll-mt-6">
                <ProfileAccessCard
                  application={application}
                  profiles={profiles}
                />
              </div>
              <div id="tools" className="scroll-mt-6">
                <PageSection
                  title={m.applications_section_gateway()}
                  description={m.applications_section_gateway_help()}
                >
                  <GatewayRegistrationForm
                    key={application.toolGateway?.name}
                    applicationId={application.id}
                    gatewayName={application.toolGateway?.name}
                  />
                </PageSection>
                {gateway === null ? null : (
                  <GatewayCard
                    applicationId={applicationId}
                    gateway={gateway}
                  />
                )}
              </div>
              <div id="plugins" className="scroll-mt-6">
                <PluginsCard
                  applicationId={applicationId}
                  plugins={plugins}
                  servers={mcpServers}
                />
              </div>
              <div id="mcp-servers" className="scroll-mt-6">
                <McpServersCard
                  applicationId={applicationId}
                  plugins={plugins}
                  servers={mcpServers}
                  returnUris={mcpReturnUris}
                />
              </div>
              <div id="skills" className="scroll-mt-6">
                <SkillsCard
                  owner={applicationId}
                  skills={ownSkills}
                  title={m.applications_skills()}
                  description={m.applications_skills_help()}
                />
              </div>
              <SharedSkillsAccessCard
                applicationId={applicationId}
                shared={sharedSkills}
                enabled={enabledSharedSkills}
              />
            </div>
            <div className="border-t">
              <ApplicationSettings
                key={settings.settingsVersion}
                application={settings}
                onEditingChange={(editing) =>
                  setDraftBase(editing ? settings : undefined)
                }
              />
            </div>
            <div id="definitions" className="scroll-mt-6 border-t">
              <CatalogCard key={applicationId} applicationId={applicationId} />
            </div>
          </div>
        </div>
      </PageBody>
    </>
  );
}
