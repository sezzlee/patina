import type { AdminRunDetail } from '@sezzlee/patina-contracts/admin';
import { useQuery } from '@tanstack/react-query';
import { Link } from '@tanstack/react-router';
import { useServerFn } from '@tanstack/react-start';
import { useState } from 'react';
import { Button } from '@/components/ui/button';
import { getWorkflowTree } from '@/functions/runs.functions';
import { m } from '@/paraglide/messages';
import { RunStatusLabel } from './run-display';

const linkClass = 'text-left underline underline-offset-4 wrap-anywhere';

export function WorkflowNavigation({ run }: { run: AdminRunDetail }) {
  const step = run.workflowStep;
  const root = step?.rootId ?? run.ledger?.executionRootId ?? run.id;
  const [selected, select] = useState<string>();
  const readTree = useServerFn(getWorkflowTree);
  const tree = useQuery({
    queryKey: ['runs', 'workflow-tree', run.applicationId, root],
    queryFn: () =>
      readTree({ data: { application_id: run.applicationId, root_id: root } }),
    enabled: selected !== undefined,
  });
  const flow = tree.data?.find((span) => span.id === selected);
  const steps = tree.data
    ?.filter(
      (span) => span.name === 'workflow_step' && span.parentId === selected,
    )
    .sort((a, b) => (a.ordinal ?? 0) - (b.ordinal ?? 0));
  function workflowLink(id: string, label: string) {
    return (
      <button
        type="button"
        className={linkClass}
        aria-expanded={selected === id}
        onClick={() => select(selected === id ? undefined : id)}
      >
        {label} · {id}
      </button>
    );
  }
  return (
    <div className="grid gap-3 rounded-xl border bg-card p-4 text-sm">
      {run.waitingWorkflowId &&
        workflowLink(run.waitingWorkflowId, m.runs_waiting_workflow())}
      {step &&
        workflowLink(
          step.workflowId,
          m.runs_enclosing_workflow() + ' · ' + step.path,
        )}
      {selected && (
        <div className="grid gap-2 border-t pt-3">
          {flow && (
            <>
              {flow.status && <RunStatusLabel status={flow.status} />}
              {flow.parentId &&
                flow.parentId !== run.id &&
                flow.parentId !== root && (
                  <Link
                    className={linkClass}
                    to="/runs/$runId"
                    params={{ runId: flow.parentId }}
                  >
                    {m.runs_workflow_caller()} · {flow.parentId}
                  </Link>
                )}
              {root !== run.id &&
                (tree.data?.some(
                  (span) => span.id === root && span.name === 'workflow',
                ) ? (
                  root !== step?.workflowId &&
                  workflowLink(root, m.ledger_root())
                ) : (
                  <Link
                    className={linkClass}
                    to="/runs/$runId"
                    params={{ runId: root }}
                  >
                    {m.ledger_root()} · {root}
                  </Link>
                ))}
              {steps?.length
                ? steps.map((child) => (
                    <div
                      key={child.id}
                      className="flex flex-wrap items-center gap-2"
                    >
                      <Link
                        className={linkClass}
                        to="/runs/$runId"
                        params={{ runId: child.id }}
                      >
                        {m.runs_workflow_step({
                          ordinal: child.ordinal ?? '—',
                        })}{' '}
                        · {child.id}
                      </Link>
                      {child.status && <RunStatusLabel status={child.status} />}
                      <Link
                        className={linkClass}
                        to="/runs/$runId"
                        params={{ runId: child.id }}
                        hash="plans"
                      >
                        {m.plans_title()}
                      </Link>
                    </div>
                  ))
                : m.runs_workflow_empty()}
            </>
          )}
          <Button
            className="justify-self-start"
            variant="outline"
            size="sm"
            disabled={tree.isFetching}
            onClick={() => void tree.refetch()}
          >
            {tree.isFetching
              ? m.common_loading()
              : tree.isError || !flow
                ? m.common_retry()
                : m.common_refresh()}
          </Button>
        </div>
      )}
    </div>
  );
}
