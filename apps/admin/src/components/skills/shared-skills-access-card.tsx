import type { ApplicationId } from '@sezzlee/patina-contracts/admin';
import { Link } from '@tanstack/react-router';
import { useServerFn } from '@tanstack/react-start';
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card';
import { Switch } from '@/components/ui/switch';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { setSharedSkillEnabled } from '@/functions/skills.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { m } from '@/paraglide/messages';
import { enabledSharedSkillsQuery } from '@/queries';
import { SkillStatus, type Skill } from './skills-card';

export function SharedSkillsAccessCard({
  applicationId,
  shared,
  enabled,
}: {
  applicationId: ApplicationId;
  shared: readonly Skill[];
  enabled: readonly Skill[];
}) {
  const enabledIds = new Set(enabled.map((skill) => skill.id));
  const change = useAdminChange({
    change: useServerFn(setSharedSkillEnabled),
    invalidates: [enabledSharedSkillsQuery(applicationId).queryKey],
  });

  return (
    <Card>
      <CardHeader>
        <CardTitle>{m.applications_shared_title()}</CardTitle>
        <CardDescription>{m.applications_shared_help()}</CardDescription>
      </CardHeader>
      <CardContent>
        {shared.length === 0 ? (
          <p className="text-muted-foreground">
            {m.applications_shared_empty()}{' '}
            <Link to="/skills" className="underline underline-offset-4">
              {m.applications_shared_upload()}
            </Link>
          </p>
        ) : (
          <Table aria-label={m.applications_shared_title()}>
            <TableHeader>
              <TableRow>
                <TableHead>{m.skills_skill()}</TableHead>
                <TableHead>{m.common_status()}</TableHead>
                <TableHead>{m.applications_shared_enabled()}</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {shared.map((skill) => (
                <TableRow key={skill.id}>
                  <TableCell className="min-w-56 whitespace-normal">
                    <p className="font-mono font-medium">{skill.name}</p>
                    {skill.description !== null && (
                      <p className="text-sm text-muted-foreground">
                        {skill.description}
                      </p>
                    )}
                  </TableCell>
                  <TableCell>
                    <SkillStatus skill={skill} />
                  </TableCell>
                  <TableCell>
                    <Switch
                      aria-label={m.applications_shared_enable({
                        name: skill.name,
                      })}
                      checked={enabledIds.has(skill.id)}
                      disabled={change.isPending}
                      onCheckedChange={(next) =>
                        change.mutate({
                          data: {
                            applicationId,
                            skillId: skill.id,
                            enabled: next,
                          },
                        })
                      }
                    />
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        )}
      </CardContent>
    </Card>
  );
}
