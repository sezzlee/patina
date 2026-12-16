import type {
  AdminRun,
  AdminRunCredential,
  AdminRunDetail,
  CostProvider,
  RunStatus,
} from '@sezzlee/patina-contracts/admin';
import {
  ProviderLogo,
  providerFamilyForModel,
  subscriptionFamilyOf,
  subscriptionKindLabel,
} from '@/components/providers/provider-logo';
import { isStreamableRunStatus } from '@/components/runs/run-event-sync';
import { formatElapsedMs, formatTokens, formatUsdTotal } from '@/lib/format';
import { cn } from '@/lib/utils';
import { m } from '@/paraglide/messages';

const states = {
  queued: [m.status_queued, 'bg-muted-foreground/50'],
  running: [m.runs_running, 'bg-status-info'],
  waiting: [m.status_external, 'bg-status-warn'],
  needs_attention: [m.status_decision, 'bg-status-warn'],
  failed: [m.status_failed, 'bg-destructive'],
  succeeded: [m.runs_completed, 'bg-status-live'],
  cancelled: [m.timeline_canceled, 'bg-muted-foreground/50'],
} as const satisfies Record<RunStatus, readonly [() => string, string]>;

export function RunStatusLabel({ status }: { status: RunStatus }) {
  const [label, tone] = states[status];
  return (
    <span className="inline-flex items-center gap-1.5 whitespace-nowrap">
      <span
        aria-hidden
        className={cn('size-1.5 shrink-0 rounded-full', tone)}
      />
      {label()}
    </span>
  );
}

export function RunModel({
  model,
  provider: recordedProvider,
  credential,
}: {
  model: string | null;
  provider?: CostProvider;
  credential: AdminRunCredential | null | undefined;
}) {
  if (!model) return m.common_none();
  const provider =
    recordedProvider ??
    providerFamilyForModel(model) ??
    (credential && credential.kind !== 'apikey'
      ? subscriptionFamilyOf(credential.kind)
      : undefined);
  return (
    <span className="flex min-w-0 items-center gap-2" title={model}>
      {provider ? (
        <ProviderLogo provider={provider} className="size-4 shrink-0" />
      ) : null}
      <span className="font-mono-literal text-xs wrap-anywhere whitespace-normal">
        {model}
      </span>
    </span>
  );
}

export function connectionKind(credential: AdminRunCredential) {
  return credential.kind === 'apikey'
    ? m.runs_api_key()
    : subscriptionKindLabel(credential.kind);
}

export function jobCost(
  run: AdminRun,
  credential: AdminRunCredential | null | undefined,
) {
  if (!credential && !Number(run.totalCostUsd)) return m.common_unknown();
  if (credential && credential.kind !== 'apikey')
    return m.common_subscription();
  return run.totalCostUsd === null
    ? m.common_unknown()
    : formatUsdTotal(run.totalCostUsd);
}

export function jobDuration(
  run: AdminRun,
  startedAt: string | null | undefined,
  nowMs: number,
) {
  if (startedAt && isStreamableRunStatus(run.status) && !run.finishedAt) {
    return formatElapsedMs(Math.max(0, nowMs - Date.parse(startedAt)));
  }
  if (run.durationMs !== null) return formatElapsedMs(run.durationMs);
  if (startedAt && run.finishedAt)
    return formatElapsedMs(Date.parse(run.finishedAt) - Date.parse(startedAt));
  return '—';
}

export function RunHeadline({
  run,
  nowMs,
  models,
}: {
  run: AdminRunDetail;
  models: [string, CostProvider][];
  nowMs: number;
}) {
  const { credential } = run;
  const duration = jobDuration(run, run.startedAt, nowMs);
  const facts = [
    duration === '—' ? undefined : duration,
    run.totalTokens === null
      ? undefined
      : m.runs_token_count({ count: formatTokens(run.totalTokens) }),
    models.length ? models.map(([model]) => model).join(', ') : run.model,
    credential
      ? credential.kind === 'apikey'
        ? m.runs_key_named({ name: credential.name })
        : m.runs_subscription_named({ name: credential.name })
      : undefined,
  ].filter(Boolean);
  return (
    <span className="wrap-anywhere tabular-nums">
      <RunStatusLabel status={run.status} />
      <span suppressHydrationWarning>
        {facts.length > 0 ? ' · ' + facts.join(' · ') : null}
      </span>
    </span>
  );
}
