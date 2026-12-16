import {
  isTerminalRunStatus,
  type AdminRun,
  type AdminRunDetail,
  type RunId,
} from '@sezzlee/patina-contracts/admin';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Link } from '@tanstack/react-router';
import { ArrowUpRightIcon } from 'lucide-react';
import { useEffect, useRef } from 'react';
import { CancelRunButton } from '@/components/runs/cancel-run-button';
import { RunHeadline, RunStatusLabel } from '@/components/runs/run-display';
import { RunSections } from '@/components/runs/run-sections';
import { useRunView } from '@/components/runs/use-run-view';
import { Alert, AlertDescription } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Skeleton } from '@/components/ui/skeleton';
import { useDocumentVisible } from '@/hooks/use-live-clock';
import { m } from '@/paraglide/messages';
import { runDetailQuery } from '@/queries';
import { RunCostQuerySection } from './run-cost-section';

type Preview = {
  runId: RunId | null;
  run?: AdminRun | undefined;
  applicationName?: string | undefined;
  open: boolean;
  onOpenChange: (open: boolean) => void;
};

export function RunDetailSheet(props: Preview) {
  const { open, onOpenChange, runId } = props;
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent
        side="right"
        className="gap-0 p-0 data-[side=right]:w-full data-[side=right]:sm:max-w-4xl"
      >
        {open && runId ? (
          <PreviewBody key={runId} {...props} runId={runId} />
        ) : (
          <SheetHeader className="sr-only">
            <SheetTitle>{m.runs_detail()}</SheetTitle>
            <SheetDescription>{m.runs_preview_hint()}</SheetDescription>
          </SheetHeader>
        )}
      </SheetContent>
    </Sheet>
  );
}

function PreviewBody({
  runId,
  run,
  applicationName,
  onOpenChange,
}: Preview & { runId: RunId }) {
  const visible = useDocumentVisible();
  const client = useQueryClient();
  const query = useQuery({
    ...runDetailQuery(runId),
    refetchInterval: ({ state }) => {
      const current = state.data ?? run;
      return visible && current && !isTerminalRunStatus(current.status)
        ? 3000
        : false;
    },
    refetchIntervalInBackground: false,
  });
  const terminal = isTerminalRunStatus(query.data?.status ?? run?.status ?? '');
  const previouslyTerminal = useRef(terminal);
  useEffect(() => {
    if (!previouslyTerminal.current && terminal)
      void client.invalidateQueries({ queryKey: ['run-cost', runId] });
    previouslyTerminal.current = terminal;
  }, [client, runId, terminal]);
  const openPage = (
    <Button size="sm" asChild>
      <Link
        to="/runs/$runId"
        params={{ runId }}
        onClick={() => onOpenChange(false)}
      >
        {m.runs_full()}
        <ArrowUpRightIcon data-icon="inline-end" />
      </Link>
    </Button>
  );
  if (query.data)
    return (
      <LoadedPreview run={query.data} onClose={() => onOpenChange(false)}>
        {openPage}
      </LoadedPreview>
    );
  return (
    <>
      <SheetHeader className="border-b pr-12">
        <SheetTitle>{applicationName ?? m.runs_detail()}</SheetTitle>
        <SheetDescription>
          {run ? <RunStatusLabel status={run.status} /> : m.runs_preview_hint()}
        </SheetDescription>
      </SheetHeader>
      <div className="flex flex-1 flex-col gap-4 overflow-y-auto p-5">
        {query.isError ? (
          <>
            <Alert>
              <AlertDescription>
                {m.runs_detail_error()}{' '}
                <Button
                  size="xs"
                  variant="outline"
                  onClick={() => void query.refetch()}
                >
                  {m.common_retry()}
                </Button>
              </AlertDescription>
            </Alert>
            <RunCostQuerySection
              runId={runId}
              live={false}
              nowMs={query.errorUpdatedAt}
            />
          </>
        ) : (
          <Skeleton className="h-52" />
        )}
      </div>
      <SheetFooter className="flex-row justify-end border-t">
        {run && !terminal ? <CancelRunButton run={run} /> : null}
        {openPage}
      </SheetFooter>
    </>
  );
}

function LoadedPreview({
  run,
  onClose,
  children,
}: {
  run: AdminRunDetail;
  onClose: () => void;
  children: React.ReactNode;
}) {
  const view = useRunView(run);
  return (
    <>
      <SheetHeader className="border-b px-5 pr-12">
        <SheetTitle>{m.runs_detail()}</SheetTitle>
        <SheetDescription>
          <RunHeadline run={run} models={view.models} nowMs={view.nowMs} />
        </SheetDescription>
      </SheetHeader>
      <div className="flex-1 overflow-y-auto px-5">
        <RunSections view={view} onSession={onClose} />
      </div>
      <SheetFooter className="flex-row justify-end border-t">
        {view.terminal ? null : <CancelRunButton run={run} />}
        {children}
      </SheetFooter>
    </>
  );
}
