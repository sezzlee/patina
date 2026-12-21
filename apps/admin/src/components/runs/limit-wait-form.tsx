import {
  zResumeRunRequest,
  type AdminRun,
  type LimitWait,
} from '@sezzlee/patina-contracts/admin';
import { useServerFn } from '@tanstack/react-start';
import { useRef, useState } from 'react';
import { toast } from 'sonner';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { resumeRun } from '@/functions/runs.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { formatTimestampWithSeconds } from '@/lib/format';
import { m } from '@/paraglide/messages';

export function LimitWaitForm({
  run,
  limit,
  rootId,
}: {
  rootId?: string;
  run: AdminRun;
  limit: LimitWait;
}) {
  const key = useRef<string | null>(null);
  const [invalid, setInvalid] = useState(false);
  const resume = useAdminChange({
    change: useServerFn(resumeRun),
    invalidates: [['runs'], ['run-cost', run.id]],
    onDone: () => {
      key.current = null;
    },
  });
  const labels = {
    usd: m.runs_limit_usd,
    application_budget: m.runs_limit_budget,
    model_calls: m.runs_limit_calls,
    provider_credit: m.runs_limit_provider,
    subscription_window: m.runs_limit_subscription,
    rate_limit: m.runs_limit_rate,
  };
  const managed = limit.reason === 'application_budget';
  const automatic =
    limit.reason === 'subscription_window' || limit.reason === 'rate_limit';
  return (
    <Alert>
      <AlertTitle>
        {rootId && (
          <span className="block">
            {m.ledger_root()} · {rootId}
          </span>
        )}
        {m.runs_limit_wait()} · {labels[limit.reason]()}
      </AlertTitle>
      <AlertDescription>
        {managed
          ? m.runs_limit_recheck()
          : automatic && limit.resetsAt
            ? m.runs_limit_reset({
                time: formatTimestampWithSeconds(limit.resetsAt),
              })
            : limit.reason === 'provider_credit'
              ? m.runs_limit_fund()
              : m.runs_limit_more()}
        {!automatic && limit.resetsAt ? (
          <time dateTime={limit.resetsAt}>
            {formatTimestampWithSeconds(limit.resetsAt)}
          </time>
        ) : null}
        {!managed && (
          <form
            className="mt-2 flex flex-wrap items-end gap-3"
            onChange={() => {
              key.current = null;
              setInvalid(false);
            }}
            onSubmit={(event) => {
              event.preventDefault();
              const fields = new FormData(event.currentTarget);
              const result = zResumeRunRequest.safeParse({
                ...(fields.get('extraUsd')
                  ? { extraUsd: Number(fields.get('extraUsd')) }
                  : {}),
                ...(fields.get('extraModelCalls')
                  ? { extraModelCalls: Number(fields.get('extraModelCalls')) }
                  : {}),
              });
              if (!result.success) {
                setInvalid(true);
                return;
              }
              key.current ??= crypto.randomUUID();
              resume.mutate(
                {
                  data: {
                    runId: run.id,
                    ...(rootId
                      ? {
                          execution: {
                            applicationId: run.applicationId,
                            rootId,
                          },
                        }
                      : {}),
                    body: result.data,
                    idempotencyKey: key.current,
                  },
                },
                {
                  onSuccess: (outcome) => {
                    if (outcome.kind !== 'done') return;
                    if (outcome.value.waitingOnUsd) {
                      toast.info(m.runs_usd_still_waiting());
                    } else {
                      toast.success(m.runs_resumed());
                    }
                  },
                },
              );
            }}
          >
            {limit.reason === 'usd' || limit.reason === 'model_calls' ? (
              <>
                <label>
                  {m.runs_extra_usd()}
                  <Input
                    type="number"
                    min={0}
                    step="any"
                    name="extraUsd"
                    required={
                      limit.reason === 'usd' &&
                      run.executionPolicyVersion.startsWith('root-ledger-')
                    }
                  />
                </label>
                <label>
                  {m.runs_extra_calls()}
                  <Input
                    type="number"
                    min={1}
                    name="extraModelCalls"
                    required={limit.reason === 'model_calls'}
                  />
                </label>
              </>
            ) : null}
            <Button
              type="submit"
              disabled={
                resume.isPending || (!rootId && run.cancelRequestedAt !== null)
              }
            >
              {m.runs_resume()}
            </Button>
            {invalid ? (
              <span role="alert">{m.runs_limit_invalid()}</span>
            ) : null}
          </form>
        )}
      </AlertDescription>
    </Alert>
  );
}
