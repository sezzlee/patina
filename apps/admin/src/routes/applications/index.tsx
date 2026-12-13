import type { Application } from '@sezzlee/patina-contracts/admin';
import { useSuspenseQuery } from '@tanstack/react-query';
import { Link, createFileRoute } from '@tanstack/react-router';
import { BoxesIcon } from 'lucide-react';
import { useState } from 'react';
import { CreateApplicationDialog } from '@/components/create-application-dialog';
import { PageBody, PageHeader } from '@/components/page-header';
import { SecretDialog, type RevealedSecret } from '@/components/secret-dialog';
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
import { formatNumber, formatDuration, formatTimestamp } from '@/lib/format';
import { m } from '@/paraglide/messages';
import { applicationsQuery } from '@/queries';

export const Route = createFileRoute('/applications/')({
  loader: ({ context }) =>
    context.queryClient.query({ ...applicationsQuery, staleTime: 'static' }),
  component: ApplicationsPage,
});

function ApplicationsPage() {
  const { data: applications } = useSuspenseQuery(applicationsQuery);
  const [revealed, setRevealed] = useState<RevealedSecret>();

  return (
    <>
      <PageHeader
        title={m.applications_title()}
        description={m.applications_description()}
        actions={
          <CreateApplicationDialog
            onCreated={({ application, apiKey, secret }) =>
              setRevealed({
                title: m.applications_created({ name: application.name }),
                label: apiKey.label,
                secret,
              })
            }
          />
        }
      />
      <PageBody>
        {applications.length === 0 ? (
          <Empty>
            <EmptyHeader>
              <EmptyMedia variant="icon">
                <BoxesIcon />
              </EmptyMedia>
              <EmptyTitle>{m.applications_empty()}</EmptyTitle>
              <EmptyDescription>{m.applications_empty_help()}</EmptyDescription>
            </EmptyHeader>
          </Empty>
        ) : (
          <div className="overflow-hidden rounded-xl border bg-card">
            <ApplicationsTable applications={applications} />
          </div>
        )}
      </PageBody>
      <SecretDialog
        revealed={revealed}
        onClose={() => setRevealed(undefined)}
      />
    </>
  );
}

function ApplicationsTable({ applications }: { applications: Application[] }) {
  return (
    <Table>
      <TableHeader>
        <TableRow>
          <TableHead>{m.common_name()}</TableHead>
          <TableHead>{m.applications_active_limit()}</TableHead>
          <TableHead>{m.applications_tenant_limit()}</TableHead>
          <TableHead>{m.applications_quota()}</TableHead>
          <TableHead>{m.applications_retention()}</TableHead>
          <TableHead>{m.common_created()}</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {applications.map(({ id, name, limits, retention, createdAt }) => (
          <TableRow key={id}>
            <TableCell className="font-medium">
              <Link
                to="/applications/$applicationId"
                params={{ applicationId: id }}
                className="underline-offset-4 hover:underline"
              >
                {name}
              </Link>
            </TableCell>
            <TableCell>{formatNumber(limits.maxActiveRuns)}</TableCell>
            <TableCell>
              {limits.maxActiveRunsPerTenant == null
                ? m.common_none()
                : formatNumber(limits.maxActiveRunsPerTenant)}
            </TableCell>
            <TableCell>
              {limits.runQuota === null
                ? m.common_none()
                : m.applications_quota_value({
                    count: formatNumber(limits.runQuota.runs),
                    window: formatDuration(limits.runQuota.windowSeconds),
                  })}
            </TableCell>
            <TableCell>
              {m.applications_retention_value({
                events: formatNumber(retention.eventRetentionDays),
                runs: formatNumber(retention.runRetentionDays),
              })}
            </TableCell>
            <TableCell className="text-muted-foreground">
              {formatTimestamp(createdAt)}
            </TableCell>
          </TableRow>
        ))}
      </TableBody>
    </Table>
  );
}
