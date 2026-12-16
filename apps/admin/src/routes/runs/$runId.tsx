import { runIdSchema, type RunId } from '@sezzlee/patina-contracts/admin';
import { useSuspenseQuery } from '@tanstack/react-query';
import { Link, createFileRoute, notFound } from '@tanstack/react-router';
import {
  ArrowLeftIcon,
  ChevronLeftIcon,
  CircleAlertIcon,
  RefreshCwIcon,
} from 'lucide-react';
import { runCostQuery } from '@/components/costs/cost-queries';
import { PageBody, PageHeader } from '@/components/page-header';
import { CancelRunButton } from '@/components/runs/cancel-run-button';
import { RunHeadline } from '@/components/runs/run-display';
import { RunSections, runSections } from '@/components/runs/run-sections';
import { useRunView } from '@/components/runs/use-run-view';
import { SectionNav } from '@/components/section-nav';
import { Button } from '@/components/ui/button';
import {
  Empty,
  EmptyContent,
  EmptyDescription,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from '@/components/ui/empty';
import { m } from '@/paraglide/messages';
import { runDetailQuery, runEventsInitialQuery } from '@/queries';

export const Route = createFileRoute('/runs/$runId')({
  loader: async ({ context, params }) => {
    const parsed = runIdSchema.safeParse(params.runId);
    if (!parsed.success) {
      throw notFound();
    }
    const runId = parsed.data;
    await Promise.all([
      context.queryClient.query({
        ...runDetailQuery(runId),
        staleTime: 'static',
      }),
      context.queryClient
        .query({
          ...runEventsInitialQuery(runId),
          staleTime: 'static',
        })
        .catch(() => undefined),
      context.queryClient
        .query({
          ...runCostQuery(runId),
          staleTime: 'static',
        })
        .catch(() => undefined),
    ]);
  },
  notFoundComponent: RunNotFound,
  component: RunDetailRoute,
});

function RunNotFound() {
  const { runId } = Route.useParams();
  return (
    <Empty>
      <EmptyHeader>
        <EmptyMedia variant="icon">
          <CircleAlertIcon />
        </EmptyMedia>
        <EmptyTitle>{m.runs_not_found()}</EmptyTitle>
        <EmptyDescription>
          <span className="font-mono">{runId}</span>{' '}
          {m.runs_missing_description()}
        </EmptyDescription>
      </EmptyHeader>
      <EmptyContent>
        <Button variant="outline" asChild>
          <Link to="/runs">
            <ArrowLeftIcon data-icon="inline-start" />
            {m.runs_back()}
          </Link>
        </Button>
      </EmptyContent>
    </Empty>
  );
}

function RunDetailRoute() {
  const { runId } = Route.useParams();
  return <RunDetailView key={runId} runId={runId} />;
}

function RunDetailView({ runId }: { runId: RunId }) {
  const { data: run, isFetching } = useSuspenseQuery({
    ...runDetailQuery(runId),
    retry: false,
  });
  const view = useRunView(run);
  return (
    <>
      <PageHeader
        title={
          <span className="flex items-center gap-2">
            <Link
              to="/runs"
              aria-label={m.runs_back()}
              className="-ml-1 rounded-md p-0.5 text-muted-foreground hover:bg-accent hover:text-foreground"
            >
              <ChevronLeftIcon className="size-5" />
            </Link>
            {m.runs_detail()}
          </span>
        }
        description={
          <RunHeadline run={run} models={view.models} nowMs={view.nowMs} />
        }
        actions={
          <>
            {view.terminal ? null : <CancelRunButton run={run} />}
            <Button
              variant="outline"
              size="sm"
              disabled={isFetching}
              onClick={view.refreshRun}
            >
              <RefreshCwIcon
                data-icon="inline-start"
                className={isFetching ? 'animate-spin' : undefined}
              />
              {m.common_refresh()}
            </Button>
          </>
        }
      />
      <PageBody>
        <div className="mx-auto grid w-full max-w-6xl gap-10 xl:grid-cols-[11rem_minmax(0,1fr)]">
          <SectionNav label={m.runs_detail()} sections={runSections} />
          <RunSections view={view} />
        </div>
      </PageBody>
    </>
  );
}
