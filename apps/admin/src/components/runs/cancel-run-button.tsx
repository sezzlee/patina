import { m } from '@/paraglide/messages';
import type { AdminRun } from '@sezzlee/patina-contracts/admin';
import { useServerFn } from '@tanstack/react-start';
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
  AlertDialogTrigger,
} from '@/components/ui/alert-dialog';
import { Button } from '@/components/ui/button';
import { cancelRun } from '@/functions/runs.functions';
import { useAdminChange } from '@/hooks/use-admin-change';

export function CancelRunButton({
  run,
  stopPropagation = false,
}: {
  run: AdminRun;
  stopPropagation?: boolean;
}) {
  const cancel = useAdminChange({
    change: useServerFn(cancelRun),
    invalidates: [['runs'], ['run-cost', run.id]],
    success: m.runs_cancel_sent(),
  });
  const beforeStart = run.status === 'queued' && run.attemptsCount === 0;

  return (
    <AlertDialog>
      <AlertDialogTrigger asChild>
        <Button
          type="button"
          variant="outline"
          size="sm"
          disabled={cancel.isPending || run.cancelRequestedAt !== null}
          onClick={
            stopPropagation ? (event) => event.stopPropagation() : undefined
          }
        >
          {run.cancelRequestedAt === null
            ? m.runs_cancel()
            : m.runs_cancel_pending()}
        </Button>
      </AlertDialogTrigger>
      <AlertDialogContent
        onClick={
          stopPropagation ? (event) => event.stopPropagation() : undefined
        }
      >
        <AlertDialogHeader>
          <AlertDialogTitle>{m.runs_confirm_cancel()}</AlertDialogTitle>
          <AlertDialogDescription>
            {beforeStart
              ? m.runs_cancel_now()
              : run.status === 'needs_attention'
                ? m.runs_cancel_attention()
                : m.runs_cancel_wait()}
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogCancel>{m.common_cancel()}</AlertDialogCancel>
          <AlertDialogAction
            variant="destructive"
            onClick={() => cancel.mutate({ data: { runId: run.id } })}
          >
            {m.runs_cancel()}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}
