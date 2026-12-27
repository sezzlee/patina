import {
  isTerminalRunStatus,
  type AdminRunDetail,
} from '@sezzlee/patina-contracts/admin';
import { Link } from '@tanstack/react-router';
import {
  AlertTriangleIcon,
  BanIcon,
  ChevronDownIcon,
  CircleAlertIcon,
  ClockIcon,
  ShieldAlertIcon,
} from 'lucide-react';
import { useState, type ReactNode } from 'react';
import { CopyButton } from '@/components/copy-button';
import { PageSection } from '@/components/page-section';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import {
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
} from '@/components/ui/collapsible';
import {
  formatElapsedMs,
  formatTimestampWithSeconds,
  formatTokens,
} from '@/lib/format';
import { m } from '@/paraglide/messages';
import {
  RunCostSection,
  UsageDetails,
  summarizeRunTotal,
  RunUsageSection,
  computeElapsedMs,
} from './run-cost-section';
import {
  RunModel,
  RunStatusLabel,
  connectionKind,
  jobCost,
  jobDuration,
} from './run-display';
import { failureGuidance, failureEventSchema } from './run-failure';
import { LimitWaitForm } from './limit-wait-form';
import { ExecutionPlans } from './execution-plans';
import { WorkflowNavigation } from './workflow-navigation';
import { RunQuestion } from './run-question';
import { RunPayloadPanels } from './run-payload-panels';
import { RunTimelineView } from './run-timeline-view';
import type { useRunView } from './use-run-view';

export const runSections = [
  { id: 'summary', label: m.runs_summary },
  { id: 'plans', label: m.plans_title },
  { id: 'timeline', label: m.runs_activity },
  { id: 'payload', label: m.runs_payload },
  { id: 'cost', label: m.runs_cost },
  { id: 'details', label: m.runs_details },
];

export function RunSections({
  view,
  onSession,
}: {
  view: ReturnType<typeof useRunView>;
  onSession?: (() => void) | undefined;
}) {
  const { run, nowMs, costQuery, timeline } = view;
  return (
    <div className="min-w-0 divide-y [&>section]:max-lg:grid-cols-1">
      <PageSection
        id="summary"
        title={m.runs_summary()}
        description={m.runs_summary_hint()}
      >
        <RunAlerts view={view} />
        <Overview view={view} />
      </PageSection>
      <PageSection
        id="plans"
        title={m.plans_title()}
        description={m.plans_hint()}
      >
        <ExecutionPlans key={run.id} run={run} />
      </PageSection>
      <PageSection
        id="timeline"
        title={m.runs_activity()}
        description={
          run.startedAt ? m.runs_activity_hint() : m.runs_activity_queued()
        }
      >
        <RunTimelineView run={run} nowMs={nowMs} {...timeline} />
      </PageSection>
      <PageSection
        id="payload"
        title={m.runs_payload()}
        description={m.runs_payload_hint()}
      >
        <RunPayloadPanels run={run} />
      </PageSection>
      <PageSection
        id="cost"
        title={m.runs_cost()}
        description={m.runs_cost_hint()}
      >
        <RunCostSection costQuery={costQuery} nowMs={nowMs} />
        <RunUsageSection run={run} />
      </PageSection>
      <PageSection
        id="details"
        title={m.runs_details()}
        description={m.runs_details_hint()}
      >
        <TechnicalDetails run={run} nowMs={nowMs} onSession={onSession} />
      </PageSection>
    </div>
  );
}

function RunAlerts({ view }: { view: ReturnType<typeof useRunView> }) {
  const { run, timeline } = view;
  const failure =
    run.status === 'failed'
      ? failureEventSchema.safeParse(
          timeline.events.findLast((event) => event.type === 'run.failed')
            ?.payload,
        ).data?.failure
      : undefined;
  const code = run.failureCode ?? failure?.code ?? null;
  const cancelled = run.status === 'cancelled';
  const failed = run.status === 'failed';
  const Icon = cancelled ? BanIcon : CircleAlertIcon;
  return (
    <>
      {failed || cancelled ? (
        <Alert variant={failed ? 'destructive' : 'default'}>
          <Icon />
          <AlertTitle>
            {cancelled ? m.runs_cancelled() : m.runs_failed()}
          </AlertTitle>
          <AlertDescription>
            {cancelled
              ? m.runs_failure_cancelled()
              : failureGuidance(code, failure?.reason)}
            {code ? (
              <code className="mt-1 block font-mono-literal text-xs wrap-anywhere">
                {code}
              </code>
            ) : null}
          </AlertDescription>
        </Alert>
      ) : null}
      {run.status === 'waiting' && run.waitReason === 'children' && (
        <Alert>
          <ClockIcon />
          <AlertTitle>{m.runs_waiting_children()}</AlertTitle>
          <AlertDescription>{m.runs_waiting_children_hint()}</AlertDescription>
        </Alert>
      )}
      {(run.waitingWorkflowId || run.workflowStep) && (
        <WorkflowNavigation key={run.waitingWorkflowId ?? run.id} run={run} />
      )}
      {run.ledger?.rootLimit && (
        <LimitWaitForm
          key={run.ledger.executionRootId}
          run={run}
          rootId={run.ledger.executionRootId}
          limit={{ reason: run.ledger.rootLimit }}
        />
      )}
      {run.status === 'waiting' &&
      run.waitReason === 'limit' &&
      run.limit &&
      run.limit.reason !== run.ledger?.rootLimit ? (
        <LimitWaitForm key={run.lastEventSeq} run={run} limit={run.limit} />
      ) : null}
      {run.status === 'needs_attention' ? (
        <Alert>
          <AlertTriangleIcon />
          <AlertTitle>
            {run.attentionAt
              ? m.runs_attention_since({
                  time: formatTimestampWithSeconds(run.attentionAt),
                })
              : m.runs_attention()}
          </AlertTitle>
          <AlertDescription>{m.runs_attention_help()}</AlertDescription>
        </Alert>
      ) : null}
      {run.pendingInputs.map((input) => (
        <Alert key={input.inputId} id={input.inputId}>
          <ShieldAlertIcon />
          <AlertTitle>
            {input.origin
              ? m.runs_child_question({
                  agent: input.origin.agent,
                  index: input.origin.taskIndex,
                })
              : input.kind === 'approval'
                ? m.runs_approval()
                : m.runs_answer()}
          </AlertTitle>
          <AlertDescription>
            {run.workflowStep && (
              <span className="wrap-anywhere">
                {m.runs_input_owner({
                  path: run.workflowStep.path,
                  id: run.id,
                })}
              </span>
            )}
            {input.source === 'agent' ? (
              <RunQuestion runId={run.id} input={input} />
            ) : (
              m.runs_input_expires({
                time: formatTimestampWithSeconds(input.expiresAt),
              })
            )}
          </AlertDescription>
        </Alert>
      ))}
      {run.cancelRequestedAt && !isTerminalRunStatus(run.status) ? (
        <Alert>
          <ClockIcon />
          <AlertTitle>{m.runs_cancel_pending()}</AlertTitle>
          <AlertDescription>
            {formatTimestampWithSeconds(run.cancelRequestedAt)}
          </AlertDescription>
        </Alert>
      ) : null}
    </>
  );
}

function Fact({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="flex min-w-0 flex-col gap-1">
      <dt className="text-xs text-muted-foreground">{label}</dt>
      <dd className="min-w-0 wrap-anywhere tabular-nums">{children}</dd>
    </div>
  );
}

function Overview({ view }: { view: ReturnType<typeof useRunView> }) {
  const { run, nowMs, models, report } = view;
  const queuedUntil = run.startedAt ?? run.finishedAt;
  return (
    <dl className="grid grid-cols-1 gap-x-4 gap-y-4 sm:grid-cols-2 rounded-xl border bg-card p-4 text-sm">
      <Fact label={m.common_status()}>
        <RunStatusLabel status={run.status} />
      </Fact>
      <Fact label={m.common_application()}>
        <Link
          to="/applications/$applicationId"
          params={{ applicationId: run.applicationId }}
          className="font-medium underline decoration-border underline-offset-4 hover:decoration-current"
        >
          {run.applicationName}
        </Link>
      </Fact>
      <Fact label={m.applications_profiles_profile()}>
        {run.profileId ? (
          <Link
            to="/profiles/$profileId"
            params={{ profileId: run.profileId }}
            hash={
              run.profileRevision == null
                ? ''
                : `revision-${run.profileRevision}`
            }
            className="font-medium underline decoration-border underline-offset-4 hover:decoration-current"
          >
            {run.profileId}
            {run.profileRevision == null ? null : (
              <span className="font-mono-literal text-xs">
                {' '}
                r{run.profileRevision}
              </span>
            )}
          </Link>
        ) : (
          m.common_none()
        )}
      </Fact>
      <Fact label={models.length ? m.common_model() : m.runs_selected_model()}>
        {models.length ? (
          models.map(([model, provider]) => (
            <RunModel
              key={model}
              model={model}
              provider={provider}
              credential={run.credential}
            />
          ))
        ) : (
          <RunModel model={run.model} credential={run.credential} />
        )}
      </Fact>
      <Fact label={m.common_connection()}>
        {run.credential ? (
          <>
            {run.credential.name}
            <span className="block text-xs text-muted-foreground">
              {connectionKind(run.credential)}
            </span>
          </>
        ) : (
          m.common_unknown()
        )}
      </Fact>
      <Fact label={m.runs_cost()}>
        {report && report.totals.modelCalls > 0
          ? summarizeRunTotal(report.totals).primary
          : jobCost(run, run.credential)}
      </Fact>
      <Fact label={m.runs_queue_wait()}>
        <span suppressHydrationWarning>
          {queuedUntil || run.status === 'queued'
            ? formatElapsedMs(
                computeElapsedMs(run.createdAt, queuedUntil, nowMs),
              )
            : '—'}
        </span>
      </Fact>
      <Fact label={m.common_duration()}>
        <span suppressHydrationWarning>
          {jobDuration(run, run.startedAt, nowMs)}
        </span>
      </Fact>
    </dl>
  );
}

function TechnicalDetails({
  run,
  onSession,
  nowMs,
}: {
  run: AdminRunDetail;
  onSession?: (() => void) | undefined;
  nowMs: number;
}) {
  const [open, setOpen] = useState(false);
  const work = run.ledger?.resources.work;
  const limits = run.ledger?.effectiveResourceLimits;
  return (
    <Collapsible open={open} onOpenChange={setOpen}>
      <CollapsibleTrigger asChild>
        <Button variant="outline" className="group">
          {open ? m.runs_details_hide() : m.runs_details_toggle()}
          <ChevronDownIcon
            data-icon="inline-end"
            className="transition-transform group-data-[state=open]:rotate-180"
          />
        </Button>
      </CollapsibleTrigger>
      <CollapsibleContent className="flex flex-col gap-5 pt-4">
        {run.ledger && (
          <div className="space-y-3 text-sm">
            <h3 className="font-medium">{m.ledger_title()}</h3>
            <dl className="grid gap-3 sm:grid-cols-2">
              <Fact label={m.ledger_root()}>{run.ledger.executionRootId}</Fact>
              <Fact label={m.ledger_node()}>{run.ledger.executionNodeId}</Fact>
              {run.authority && (
                <>
                  <Fact label={m.ledger_model_choice()}>
                    {run.authority.model} · {run.authority.modelSource}
                  </Fact>
                  <Fact label={m.ledger_ancestors()}>
                    {run.authority.ancestors.join(' → ') || '—'}
                  </Fact>
                </>
              )}
              {(['root', 'node'] as const).map((scope) => {
                const spend = run.ledger?.resources.spend[scope];
                if (!spend) return null;
                return (
                  <Fact
                    key={scope}
                    label={
                      scope === 'root'
                        ? m.ledger_root_spend()
                        : m.ledger_node_spend()
                    }
                  >
                    {spend.usd} USD
                    {!!spend.estimatedUsd && (
                      <div>
                        {m.ledger_estimated_usd({ amount: spend.estimatedUsd })}
                      </div>
                    )}
                    {Object.entries(spend.tokens).map(
                      ([kind, t]) =>
                        t && (
                          <div key={kind}>
                            {kind === 'apiKey'
                              ? m.ledger_key()
                              : m.ledger_subscription()}{' '}
                            ·{' '}
                            {m.ledger_tokens({
                              input: t.inputTokens,
                              output: t.outputTokens,
                              read: t.cacheReadTokens,
                              write: t.cacheWriteTokens,
                            })}
                          </div>
                        ),
                    )}
                  </Fact>
                );
              })}
              {run.ledger.resources.spend.applicationBudget && (
                <Fact label={m.budget_monthly()}>
                  {run.ledger.resources.spend.applicationBudget.spentUsd} /{' '}
                  {
                    run.ledger.resources.spend.applicationBudget
                      .monthlyBudgetUsd
                  }{' '}
                  USD
                </Fact>
              )}
              <Fact label={m.ledger_max_usd()}>
                {run.ledger.resources.spend.maxUsd ?? '—'}
              </Fact>
              <Fact label={m.ledger_overshoot()}>
                {run.ledger.resources.spend.overshootUsd} USD
              </Fact>
              <Fact label={m.ledger_clock()}>
                {run.ledger.resources.time.executionRemainingMs} /{' '}
                {run.ledger.resources.time.wallRemainingMs} ms{' '}
                {run.ledger.resources.time.pausedForHuman && m.ledger_paused()}
              </Fact>
              {isTerminalRunStatus(run.status) &&
              (work?.usedModelAttempts !== undefined ||
                work?.usedModelTurns !== undefined) ? (
                <>
                  <Fact label={m.ledger_attempts_used()}>
                    {work.usedModelAttempts ?? '—'} /{' '}
                    {limits?.maxModelAttempts ?? '—'}
                  </Fact>
                  <Fact label={m.ledger_turns_used()}>
                    {work.usedModelTurns ?? '—'} /{' '}
                    {limits?.maxModelTurns ?? '—'}
                  </Fact>
                </>
              ) : (
                <Fact label={m.ledger_counts()}>
                  {work?.remainingModelAttempts} / {work?.remainingModelTurns}
                </Fact>
              )}
              <Fact label={m.ledger_slots()}>
                {run.ledger.resources.work.activeSlots} /{' '}
                {run.ledger.resources.work.availableParallelSlots}
              </Fact>
            </dl>
            {run.charges?.length ? (
              <div className="overflow-auto">
                <table className="w-full text-left text-xs">
                  <caption className="text-left">{m.ledger_history()}</caption>
                  <thead>
                    <tr>
                      {[
                        m.common_created(),
                        m.ledger_state(),
                        m.ledger_cost(),
                      ].map((label) => (
                        <th key={label}>{label}</th>
                      ))}
                    </tr>
                  </thead>
                  <tbody>
                    {run.charges.map((c) => (
                      <tr key={c.id}>
                        <td>{formatTimestampWithSeconds(c.createdAt)}</td>
                        <td>
                          {c.purpose} · {c.state}
                        </td>
                        <td>{c.costUsd ?? '—'}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            ) : null}
          </div>
        )}
        <dl className="grid gap-4 text-sm sm:grid-cols-2 [&>div:nth-child(-n+2)]:col-span-full">
          <Fact label={m.runs_id()}>
            <span className="flex items-center gap-1 font-mono-literal text-xs">
              {run.id}
              <CopyButton
                value={run.id}
                label={m.runs_copy_full()}
                size="icon-xs"
              />
            </span>
          </Fact>
          <Fact label={m.runs_session_id()}>
            <span className="flex items-center gap-1 font-mono-literal text-xs">
              <Link
                to="/runs"
                onClick={onSession}
                search={{ sessionId: run.sessionId }}
                title={m.runs_filter_session()}
                className="underline underline-offset-4"
              >
                {run.sessionId}
              </Link>
              <CopyButton
                value={run.sessionId}
                label={m.runs_copy_session()}
                size="icon-xs"
              />
            </span>
          </Fact>
          <Fact label={m.common_tenant()}>{run.tenantId}</Fact>
          <Fact label={m.runs_actor()}>{run.actorId}</Fact>
          {run.unavailableTools && (
            <Fact label={m.runs_unavailable_tools()}>
              {m.runs_unavailable_tool_counts(run.unavailableTools)}
            </Fact>
          )}
          <Fact label={m.policy_variant()}>
            {[run.executionPolicyVersion, run.experimentVariantId]
              .filter(Boolean)
              .join(' · ')}
          </Fact>
          <Fact label={m.common_created()}>
            {formatTimestampWithSeconds(run.createdAt)}
          </Fact>
          <Fact label={m.runs_started()}>
            {run.startedAt
              ? formatTimestampWithSeconds(run.startedAt)
              : m.runs_not_started()}
          </Fact>
          <Fact label={m.runs_updated()}>
            {formatTimestampWithSeconds(run.updatedAt)}
          </Fact>
          <Fact label={m.runs_end()}>
            {run.finishedAt
              ? formatTimestampWithSeconds(run.finishedAt)
              : m.runs_ongoing()}
          </Fact>
          {run.cancelRequestedAt ? (
            <Fact label={m.runs_cancel_pending()}>
              {formatTimestampWithSeconds(run.cancelRequestedAt)}
            </Fact>
          ) : null}
          <Fact label={m.runs_total_tokens()}>
            {formatTokens(run.totalTokens)} ·{' '}
            {m.runs_token_summary({
              input: formatTokens(run.tokenTotals.inputTokens),
              output: formatTokens(run.tokenTotals.outputTokens),
            })}
          </Fact>
          <Fact label={m.runs_cache_reasoning()}>
            {m.runs_cache_tokens({
              read: formatTokens(run.tokenTotals.cacheReadTokens),
              write: formatTokens(run.tokenTotals.cacheWriteTokens),
            })}{' '}
            · {m.runs_reasoning()}{' '}
            {formatTokens(run.tokenTotals.reasoningTokens)}
          </Fact>
          {run.attention ? (
            <Fact label={m.runs_attention()}>{run.attention}</Fact>
          ) : null}
          {run.pendingInputs.map((input) => (
            <Fact key={input.inputId} label={m.timeline_input_id()}>
              {input.inputId} · {input.source} · {input.kind}
            </Fact>
          ))}
          {run.team ? (
            <Fact label={m.team_member()}>
              {run.team.member} · {run.team.id}
              <div>
                {m.team_root()} · {run.team.rootId}
              </div>
              <div>
                {m.team_limits({
                  turns: run.team.turnsLeft,
                  max: run.team.limits.maxTurns,
                  parallel: run.team.limits.maxParallel,
                })}
              </div>
            </Fact>
          ) : null}
          {run.snapshotId ? (
            <Fact label={m.catalog_snapshot()}>
              {run.snapshotId}
              {run.agent?.type === 'catalog' ? (
                <div>
                  {run.agent.id} v{run.agent.version}
                </div>
              ) : null}
              <div>{run.agent?.digest}</div>
            </Fact>
          ) : null}
          {run.failureCode || run.failureMessage ? (
            <Fact label={m.runs_error_code()}>
              {run.failureMessage ? (
                <CopyButton
                  value={run.failureMessage}
                  label={m.runs_copy_error()}
                  size="icon-xs"
                />
              ) : null}
              <code className="text-xs whitespace-pre-wrap">
                {[run.failureCode, run.failureMessage]
                  .filter(Boolean)
                  .join(' · ')}
              </code>
            </Fact>
          ) : null}
        </dl>
        {run.usage.observation ? (
          <UsageDetails obs={run.usage.observation} />
        ) : null}
        <div className="flex flex-col gap-2">
          <h3 className="text-sm font-medium">{m.runs_attempts()}</h3>
          <p className="text-xs text-muted-foreground">
            {m.runs_attempt_count({
              count: run.attemptsCount,
              seq: run.lastEventSeq,
            })}
          </p>
          {run.attempts.length === 0 ? (
            <p className="text-xs text-muted-foreground">
              {m.runs_attempts_empty()}
            </p>
          ) : (
            <ol className="divide-y rounded-lg border bg-card">
              {run.attempts.map((attempt, index) => (
                <li
                  key={attempt.id}
                  className="flex flex-col gap-1 p-3 text-xs"
                >
                  <div className="flex flex-wrap items-center gap-2">
                    <span>#{index + 1}</span>
                    {attempt.outcome === 'superseded' ? (
                      m.runs_superseded()
                    ) : (
                      <RunStatusLabel status={attempt.outcome ?? 'running'} />
                    )}
                    <time dateTime={attempt.startedAt}>
                      {formatTimestampWithSeconds(attempt.startedAt)}
                    </time>
                    <span
                      className="ml-auto tabular-nums"
                      suppressHydrationWarning
                    >
                      {formatElapsedMs(
                        computeElapsedMs(
                          attempt.startedAt,
                          attempt.endedAt,
                          nowMs,
                        ),
                      )}
                    </span>
                  </div>
                  <span className="wrap-anywhere text-muted-foreground">
                    {m.runs_worker()} · {attempt.workerId}
                  </span>
                  <code className="wrap-anywhere text-muted-foreground">
                    {attempt.id}
                  </code>
                </li>
              ))}
            </ol>
          )}
        </div>
      </CollapsibleContent>
    </Collapsible>
  );
}
