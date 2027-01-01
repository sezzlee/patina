import {
  useMutation,
  useQueryClient,
  type QueryKey,
} from '@tanstack/react-query';
import type { ApiErrorCode } from '@sezzlee/patina-contracts/admin';
import { toast } from 'sonner';
import type { AdminOutcome } from '@/lib/outcome';
import { rejectionTitle } from '@/lib/rejection';
import { m } from '@/paraglide/messages';

// A caller that needs the changed value reads it from mutateAsync, where the
// outcome keeps its full type.
export function useAdminChange<
  TVariables,
  TOutcome extends AdminOutcome<unknown>,
>({
  change,
  invalidates,
  success,
  onDone,
  quietOn,
}: {
  change: (variables: TVariables) => Promise<TOutcome>;
  invalidates: QueryKey[];
  success?: string;
  onDone?: () => void;
  quietOn?: ApiErrorCode | readonly ApiErrorCode[];
}) {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: change,
    onSuccess: async (outcome) => {
      if (outcome.kind === 'rejected') {
        const quiet = Array.isArray(quietOn)
          ? quietOn.includes(outcome.code)
          : outcome.code === quietOn;
        if (!quiet) {
          toast.error(rejectionTitle(outcome.code), {
            description: outcome.message,
          });
        }
        return;
      }
      await Promise.all(
        invalidates.map((queryKey) =>
          queryClient.invalidateQueries({ queryKey }),
        ),
      );
      if (success !== undefined) {
        toast.success(success);
      }
      onDone?.();
    },
    onError: (error) => {
      toast.error(m.common_action_failed(), { description: error.message });
    },
  });
}
