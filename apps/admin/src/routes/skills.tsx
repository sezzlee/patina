import { m } from '@/paraglide/messages';
import { useSuspenseQuery } from '@tanstack/react-query';
import { createFileRoute } from '@tanstack/react-router';
import { PageBody, PageHeader } from '@/components/page-header';
import { SkillsCard } from '@/components/skills/skills-card';
import { skillsQuery } from '@/queries';

export const Route = createFileRoute('/skills')({
  loader: ({ context }) => context.queryClient.query(skillsQuery(null)),
  component: SkillsPage,
});

function SkillsPage() {
  const { data: skills } = useSuspenseQuery(skillsQuery(null));

  return (
    <>
      <PageHeader title={m.nav_skills()} description={m.skills_description()} />
      <PageBody>
        <SkillsCard
          owner={null}
          skills={skills}
          title={m.skills_shared()}
          description={m.skills_shared_hint()}
        />
      </PageBody>
    </>
  );
}
