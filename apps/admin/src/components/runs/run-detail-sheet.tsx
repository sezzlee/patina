import { m } from '@/paraglide/messages';
import {
  isTerminalRunStatus,
  type AdminRun,
  type RunId,
} from '@sezzlee/patina-contracts/admin';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Link } from '@tanstack/react-router';
import {
  AlertTriangleIcon,
  ArrowUpRightIcon,
  CircleAlertIcon,
  ClockIcon,
  ShieldAlertIcon,
} from 'lucide-react';
import { useEffect, useRef } from 'react';
import { CopyButton } from '@/components/copy-button';
import { RunStatusBadge } from '@/components/run-status-badge';
import { CancelRunButton } from '@/components/runs/cancel-run-button';
import {
  RunCostQuerySection,
  RunUsageSection,
  computeElapsedMs,
} from '@/components/runs/run-cost-section';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import { Separator } from '@/components/ui/separator';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { useDocumentVisible, useLiveNow } from '@/hooks/use-live-clock';
import {
  formatElapsedMs,
  formatRelativeTime,
  formatTimestampWithSeconds,
  shortId,
} from '@/lib/format';
import { runDetailQuery } from '@/queries';

const SHEET_POLL_MS = 3_000;

export function RunDetailSheet({
  runId,
  run,
  applicationName,
  open,
  onOpenChange,
}: {
  runId: RunId | null;
  /** List snapshot used only as initial fallback while the live run detail query resolves. */
  run?: AdminRun | undefined;
  applicationName?: string | undefined;
  open: boolean;
  onOpenChange: (open: boolean) => void;
}) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-xl">
        {open && runId !== null ? (
          <ObservedRunSheetBody
            key={runId}
            runId={runId}
            initialRun={run}
            applicationName={applicationName}
            onClose={() => onOpenChange(false)}
          />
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

function ObservedRunSheetBody({
  runId,
  initialRun,
  applicationName,
  onClose,
}: {
  runId: RunId;
  initialRun: AdminRun | undefined;
  applicationName: string | undefined;
  onClose: () => void;
}) {
  const isVisible = useDocumentVisible();
  const queryClient = useQueryClient();

  const detailQuery = useQuery({
    ...runDetailQuery(runId),
    refetchInterval: (query) => {
      if (!isVisible) return false;
      const current = query.state.data ?? initialRun;
      if (current === undefined) return false;
      return isTerminalRunStatus(current.status) ? false : SHEET_POLL_MS;
    },
    refetchIntervalInBackground: false,
  });

  const observedRun = detailQuery.data ?? initialRun;
  const resolvedApplicationName =
    detailQuery.data?.applicationName ?? applicationName;
  const terminal =
    observedRun !== undefined && isTerminalRunStatus(observedRun.status);
  const canCancel = observedRun !== undefined && !terminal;
  const liveClock =
    isVisible &&
    observedRun !== undefined &&
    !terminal &&
    observedRun.status !== 'needs_attention';
  const costPollingLive = isVisible && observedRun !== undefined && !terminal;
  const nowMs = useLiveNow(liveClock);

  const wasTerminalRef = useRef(terminal);
  useEffect(() => {
    if (!wasTerminalRef.current && terminal) {
      void queryClient.invalidateQueries({ queryKey: ['run-cost', runId] });
    }
    wasTerminalRef.current = terminal;
  }, [terminal, queryClient, runId]);

  return (
    <>
      <SheetHeader className="border-b px-5 py-4 pr-12">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex flex-wrap items-center gap-2">
            <SheetTitle className="flex items-center gap-1.5 font-mono-literal text-sm font-semibold">
              <span>{shortId(runId)}</span>
              <CopyButton
                value={runId}
                label={m.runs_copy_full()}
                size="icon-xs"
              />
            </SheetTitle>
            {observedRun === undefined ? null : (
              <RunStatusBadge status={observedRun.status} />
            )}
          </div>
          <Button variant="outline" size="xs" asChild>
            <Link to="/runs/$runId" params={{ runId }} onClick={onClose}>
              {m.common_open()}
              <ArrowUpRightIcon data-icon="inline-end" />
            </Link>
          </Button>
        </div>
        <SheetDescription>
          {observedRun === undefined ? (
            m.runs_cost_hint()
          ) : (
            <span className="flex flex-wrap items-center gap-x-2 gap-y-0.5">
              <Link
                to="/applications/$applicationId"
                params={{ applicationId: observedRun.applicationId }}
                className="text-foreground underline-offset-4 hover:underline"
              >
                {resolvedApplicationName ?? observedRun.applicationId}
              </Link>
              <span aria-hidden="true">/</span>
              <time dateTime={observedRun.createdAt} suppressHydrationWarning>
                {formatRelativeTime(observedRun.createdAt, nowMs)}
              </time>
            </span>
          )}
        </SheetDescription>
      </SheetHeader>

      <div className="flex flex-1 flex-col gap-5 overflow-y-auto px-5 py-4">
        {observedRun === undefined ? null : (
          <>
            <RunAlerts run={observedRun} />
            <RunMetadataSection
              run={observedRun}
              applicationName={resolvedApplicationName}
              nowMs={nowMs}
            />
            <Separator />
            <RunUsageSection run={observedRun} />
            <Separator />
          </>
        )}

        <RunCostQuerySection
          runId={runId}
          live={costPollingLive}
          nowMs={nowMs}
        />
      </div>

      <SheetFooter className="flex-row items-center justify-between gap-2 border-t bg-muted/30 px-5 py-3">
        {canCancel ? (
          <span className="text-xs text-muted-foreground">
            {observedRun.cancelRequestedAt === null
              ? m.runs_active_hint()
              : m.runs_cancel_hint()}
          </span>
        ) : (
          <span className="text-xs text-muted-foreground">
            {m.runs_full_hint()}
          </span>
        )}
        <div className="flex items-center gap-2">
          {canCancel ? <CancelRunButton run={observedRun} /> : null}
          <Button variant="default" size="sm" asChild>
            <Link to="/runs/$runId" params={{ runId }} onClick={onClose}>
              {m.runs_full()}
              <ArrowUpRightIcon data-icon="inline-end" />
            </Link>
          </Button>
        </div>
      </SheetFooter>
    </>
  );
}

function RunAlerts({ run }: { run: AdminRun }) {
  const hasAny =
    run.failureCode !== null ||
    run.attention !== null ||
    run.pendingInputs.length > 0 ||
    run.cancelRequestedAt !== null;
  if (!hasAny) return null;

  return (
    <div className="flex flex-col gap-2">
      {run.failureCode === null ? null : (
        <Alert variant="destructive">
          <CircleAlertIcon />
          <AlertTitle>{m.runs_error_code()}</AlertTitle>
          <AlertDescription className="flex flex-col gap-1 font-mono-literal text-xs">
            <span>{run.failureCode}</span>
            {run.failureMessage === null ? null : (
              <span className="font-sans text-xs">{run.failureMessage}</span>
            )}
          </AlertDescription>
        </Alert>
      )}
      {run.attention === null ? null : (
        <Alert variant="destructive">
          <AlertTriangleIcon />
          <AlertTitle>{m.runs_attention()}</AlertTitle>
          <AlertDescription className="font-mono-literal text-xs">
            {run.attention}
          </AlertDescription>
        </Alert>
      )}
      {run.pendingInputs.map((input) => (
        <Alert key={input.inputId}>
          <ShieldAlertIcon />
          <AlertTitle>
            {m.runs_input()} · {input.source} · {input.kind}
          </AlertTitle>
          <AlertDescription className="font-mono text-xs">
            {input.inputId} · {m.timeline_expires()}{' '}
            {formatTimestampWithSeconds(input.expiresAt)}
          </AlertDescription>
        </Alert>
      ))}
      {run.cancelRequestedAt === null ? null : (
        <Alert>
          <ClockIcon />
          <AlertTitle>{m.runs_cancel_pending()}</AlertTitle>
          <AlertDescription>
            {formatTimestampWithSeconds(run.cancelRequestedAt)}
          </AlertDescription>
        </Alert>
      )}
    </div>
  );
}

function RunMetadataSection({
  run,
  applicationName,
  nowMs,
}: {
  run: AdminRun;
  applicationName?: string | undefined;
  nowMs: number;
}) {
  const active =
    run.finishedAt === null &&
    !isTerminalRunStatus(run.status) &&
    run.status !== 'needs_attention';
  const durationMs =
    run.durationMs !== null && !active
      ? run.durationMs
      : computeElapsedMs(run.createdAt, run.finishedAt, nowMs);

  return (
    <section
      aria-labelledby="run-meta-heading"
      className="flex flex-col gap-2.5"
    >
      <h3
        id="run-meta-heading"
        className="text-xs font-medium text-muted-foreground"
      >
        {m.runs_identity()}
      </h3>
      <dl className="grid grid-cols-1 gap-x-4 gap-y-2.5 rounded-lg border bg-muted/20 p-3 text-xs sm:grid-cols-2">
        <div className="flex flex-col gap-0.5 sm:col-span-2">
          <dt className="text-muted-foreground">{m.runs_id()}</dt>
          <dd className="flex items-center gap-1 font-mono-literal">
            <span className="truncate">{run.id}</span>
            <CopyButton
              value={run.id}
              label={m.runs_copy_id()}
              size="icon-xs"
            />
          </dd>
        </div>
        <div className="flex flex-col gap-0.5 sm:col-span-2">
          <dt className="text-muted-foreground">{m.runs_session_id()}</dt>
          <dd className="flex items-center gap-1 font-mono-literal">
            <span className="truncate">{run.sessionId}</span>
            <CopyButton
              value={run.sessionId}
              label={m.runs_copy_session()}
              size="icon-xs"
            />
          </dd>
        </div>
        <div className="flex flex-col gap-0.5">
          <dt className="text-muted-foreground">{m.common_application()}</dt>
          <dd className="truncate font-medium">
            <Link
              to="/applications/$applicationId"
              params={{ applicationId: run.applicationId }}
              className="underline-offset-4 hover:underline"
            >
              {applicationName ?? run.applicationId}
            </Link>
          </dd>
        </div>
        <div className="flex flex-col gap-0.5">
          <dt className="text-muted-foreground">{m.runs_profile_model()}</dt>
          <dd className="truncate font-mono-literal">
            {run.profileId}
            {run.model === null ? '' : ` · ${run.model}`}
          </dd>
        </div>
        <div className="flex flex-col gap-0.5">
          <dt className="text-muted-foreground">{m.policy_variant()}</dt>
          <dd className="truncate font-mono-literal">
            {run.executionPolicyVersion}
            {run.experimentVariantId ? ` · ${run.experimentVariantId}` : ''}
          </dd>
        </div>
        <div className="flex flex-col gap-0.5">
          <dt className="text-muted-foreground">{m.common_tenant()}</dt>
          <dd className="truncate font-mono-literal">{run.tenantId}</dd>
        </div>
        <div className="flex flex-col gap-0.5">
          <dt className="text-muted-foreground">{m.runs_actor()}</dt>
          <dd className="truncate font-mono-literal">{run.actorId}</dd>
        </div>
        <div className="flex flex-col gap-0.5">
          <dt className="text-muted-foreground">{m.common_created()}</dt>
          <dd className="tabular-nums">
            {formatTimestampWithSeconds(run.createdAt)}
          </dd>
        </div>
        <div className="flex flex-col gap-0.5">
          <dt className="text-muted-foreground">{m.runs_updated()}</dt>
          <dd className="tabular-nums">
            {formatTimestampWithSeconds(run.updatedAt)}
          </dd>
        </div>
        <div className="flex flex-col gap-0.5">
          <dt className="text-muted-foreground">{m.runs_end()}</dt>
          <dd className="tabular-nums">
            {run.finishedAt === null
              ? active
                ? m.runs_ongoing()
                : 'bilinmiyor'
              : formatTimestampWithSeconds(run.finishedAt)}
          </dd>
        </div>
        <div className="flex flex-col gap-0.5">
          <dt className="text-muted-foreground">{m.common_duration()}</dt>
          <dd className="font-medium tabular-nums" suppressHydrationWarning>
            {formatElapsedMs(durationMs)}
            {active ? (
              <span className="ml-1 font-normal text-muted-foreground">
                {m.runs_live_note()}
              </span>
            ) : null}
          </dd>
        </div>
      </dl>
    </section>
  );
}
