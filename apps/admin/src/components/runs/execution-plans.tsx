import type {
  AdminExecutionPlan,
  AdminRunDetail,
  PlanSummary,
} from '@sezzlee/patina-contracts/admin';
import { useInfiniteQuery, useQuery } from '@tanstack/react-query';
import { Link } from '@tanstack/react-router';
import { useServerFn } from '@tanstack/react-start';
import { useState } from 'react';
import { Button } from '@/components/ui/button';
import {
  getExecutionPlan,
  listExecutionPlans,
} from '@/functions/runs.functions';
import { m } from '@/paraglide/messages';
import { PublicationReceipt } from '@/components/publication-receipt';
import { PlanPublication } from './plan-publication';
import { RunStatusLabel } from './run-display';

const linkClass = 'underline underline-offset-4 wrap-anywhere';
const changes = {
  added: m.plans_added,
  changed: m.plans_changed,
  unchanged: m.plans_unchanged,
  frozen: m.plans_frozen,
};

export function ExecutionPlans({ run }: { run: AdminRunDetail }) {
  const root = run.workflowStep?.rootId ?? run.ledger?.executionRootId;
  const list = useServerFn(listExecutionPlans);
  const plans = useInfiniteQuery({
    queryKey: ['runs', 'plans', run.applicationId, root],
    enabled: !!root,
    initialPageParam: '',
    queryFn: ({ pageParam }) =>
      list({
        data: {
          application_id: run.applicationId,
          root_id: root ?? run.id,
          limit: 25,
          ...(pageParam ? { after: pageParam } : {}),
        },
      }),
    getNextPageParam: (last) => last.nextAfter,
    refetchInterval: run.finishedAt ? false : 10000,
  });
  return (
    <div className="grid min-w-0 gap-3 text-sm">
      <p className="text-muted-foreground">
        {run.authority?.amendOwnPlan ? m.plans_grant() : m.plans_no_grant()}
      </p>
      {plans.isLoading && m.common_loading()}
      {plans.isError && (
        <Button variant="outline" onClick={() => void plans.refetch()}>
          {m.common_retry()}
        </Button>
      )}
      {plans.data?.pages[0]?.plans.length === 0 && m.plans_empty()}
      {plans.data?.pages
        .flatMap((page) => page.plans)
        .map((plan) => (
          <PlanRow
            key={plan.planId}
            applicationId={run.applicationId}
            plan={plan}
            own={plan.ownerNodeId === run.id}
          />
        ))}
      {plans.hasNextPage && (
        <Button
          variant="outline"
          disabled={plans.isFetchingNextPage}
          onClick={() => void plans.fetchNextPage()}
        >
          {m.plans_more()}
        </Button>
      )}
    </div>
  );
}

function PlanRow({
  applicationId,
  plan,
  own,
}: {
  applicationId: string;
  plan: PlanSummary;
  own: boolean;
}) {
  const [expanded, setExpanded] = useState(own);
  const read = useServerFn(getExecutionPlan);
  const detail = useQuery({
    queryKey: [
      'runs',
      'plan',
      applicationId,
      plan.rootId,
      plan.planId,
      plan.activeRevision,
      plan.state,
    ],
    queryFn: () =>
      read({
        data: {
          application_id: applicationId,
          root_id: plan.rootId,
          plan_id: plan.planId,
        },
      }),
    enabled: expanded,
    refetchInterval: (query) =>
      expanded &&
      (plan.state === 'open' ||
        query.state.data?.progress.attempts.some((a) =>
          ['queued', 'running', 'waiting', 'needs_attention'].includes(
            a.status,
          ),
        ))
        ? 10000
        : false,
  });
  return (
    <details
      className="min-w-0 rounded-xl border bg-card p-4"
      open={expanded}
      onToggle={(event) => setExpanded(event.currentTarget.open)}
    >
      <summary className="cursor-pointer wrap-anywhere">
        {m.plans_owner()} · {plan.ownerNodeId} ·{' '}
        {m.plans_revision({ number: plan.activeRevision })} ·{' '}
        {plan.state === 'open' ? m.plans_open() : m.plans_closed()}
      </summary>
      {detail.isLoading && m.common_loading()}
      {detail.isError && (
        <Button variant="outline" onClick={() => void detail.refetch()}>
          {m.common_retry()}
        </Button>
      )}
      {detail.data && <PlanDetails plan={detail.data} />}
      {detail.data && plan.state === 'closed' && (
        <>
          <PublicationReceipt applicationId={applicationId} plan={plan} />
          <PlanPublication
            key={plan.activeRevision}
            applicationId={applicationId}
            plan={plan}
          />
        </>
      )}
    </details>
  );
}

function PlanDetails({ plan }: { plan: AdminExecutionPlan }) {
  const { summary, progress, history } = plan;
  return (
    <div className="mt-4 grid min-w-0 gap-3 wrap-anywhere">
      <div className="text-muted-foreground">
        {summary.planId} · {summary.createdAt}
        {summary.closedAt && <> → {summary.closedAt}</>}
      </div>
      <div>
        {m.plans_lineage()} ·{' '}
        <Link
          className={linkClass}
          to="/runs/$runId"
          params={{ runId: summary.ownerNodeId }}
        >
          {summary.ownerNodeId}
        </Link>
        {progress.lineage.slice(1).map((id) => (
          <span key={id}> → {id}</span>
        ))}
      </div>
      {summary.abandonedStages.length > 0 && (
        <p>
          {m.plans_abandoned()} · {summary.abandonedStages.join(', ')}
        </p>
      )}
      {progress.attempts.length > 0 && (
        <h4 className="font-medium">{m.plans_attempts()}</h4>
      )}
      {progress.attempts.map((a) => (
        <div key={a.stepId} className="grid gap-1 border-l-2 pl-3">
          <div>
            {a.stageId} / {a.stepId} · <RunStatusLabel status={a.status} />{' '}
            {a.failureCode}
          </div>
          <div className="text-xs text-muted-foreground">
            {m.plans_revision({ number: a.startedRevision })} ·{' '}
            {m.plans_group()} {a.groupId} / {a.ordinal}
          </div>
          <Link
            className={linkClass}
            to="/runs/$runId"
            params={{ runId: a.childNodeId }}
          >
            {a.childNodeId}
          </Link>
          {a.pendingInputIds.map((id) => (
            <Link
              key={id}
              className={linkClass}
              to="/runs/$runId"
              params={{ runId: summary.visibleRunId }}
              hash={id}
            >
              {m.timeline_input_id()} · {id}
            </Link>
          ))}
          {a.uncertainOperations.map((source) => (
            <Link
              key={source.operationId}
              className="text-destructive underline"
              to="/runs/$runId"
              params={{ runId: source.sourceRunId }}
            >
              {m.plans_uncertain()} · {source.operationId}
            </Link>
          ))}
        </div>
      ))}
      <h4 className="font-medium">{m.plans_capacity()}</h4>
      <div className="overflow-x-auto">
        <table className="w-full text-right text-xs tabular-nums [&_td]:p-2 [&_th]:p-2">
          <thead>
            <tr>
              <th className="text-left">{m.plans_dimension()}</th>
              <th>{m.plans_limit()}</th>
              <th>{m.plans_consumed()}</th>
              <th>{m.plans_reserved()}</th>
              <th>{m.plans_available()}</th>
            </tr>
          </thead>
          <tbody>
            {progress.capacity.map((c) => (
              <tr className="border-t" key={c.nodeId + c.dimension}>
                <td className="text-left">
                  {c.dimension}
                  <div className="text-muted-foreground">{c.nodeId}</div>
                </td>
                <td>{c.ceiling}</td>
                <td>{c.consumed}</td>
                <td>{c.reserved}</td>
                <td>{c.available}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <p>
        {m.plans_model_reserve()} · {progress.reservedModelCalls}
      </p>
      <h4 className="font-medium">{m.plans_history()}</h4>
      {history
        .slice()
        .reverse()
        .map(({ summary: meta, steps, removed }) => (
          <details
            key={meta.revision}
            open={meta.revision === summary.activeRevision}
          >
            <summary className="cursor-pointer">
              {m.plans_revision({ number: meta.revision })} · {meta.createdAt}
            </summary>
            <ul className="mt-2 grid gap-1 pl-4">
              {steps.map((step) => (
                <li key={step.stepId}>
                  {step.stageId} / {step.stepId} · {step.agent} ·{' '}
                  {changes[step.change]()}
                </li>
              ))}
              {removed.map((id) => (
                <li key={id}>
                  {id} · {m.plans_removed()}
                </li>
              ))}
            </ul>
          </details>
        ))}
    </div>
  );
}
