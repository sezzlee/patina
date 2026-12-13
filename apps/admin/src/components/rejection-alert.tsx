import { CircleAlertIcon } from 'lucide-react';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import type { AdminRejection } from '@/lib/outcome';
import { rejectionTitle } from '@/lib/rejection';

export function RejectionAlert({
  rejection,
}: {
  rejection: AdminRejection | undefined;
}) {
  if (rejection === undefined) {
    return null;
  }
  return (
    <Alert variant="destructive">
      <CircleAlertIcon />
      <AlertTitle>{rejectionTitle(rejection.code)}</AlertTitle>
      <AlertDescription>{rejection.message}</AlertDescription>
    </Alert>
  );
}
