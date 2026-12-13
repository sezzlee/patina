import { useQueryErrorResetBoundary } from '@tanstack/react-query';
import {
  Link,
  useRouter,
  type ErrorComponentProps,
} from '@tanstack/react-router';
import { CircleAlertIcon, SearchXIcon } from 'lucide-react';
import { useEffect } from 'react';
import { Button } from '@/components/ui/button';
import {
  Empty,
  EmptyContent,
  EmptyDescription,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from '@/components/ui/empty';
import { m } from '@/paraglide/messages';

export function RouteError({ error }: ErrorComponentProps) {
  const router = useRouter();
  const queryErrorResetBoundary = useQueryErrorResetBoundary();

  useEffect(() => {
    queryErrorResetBoundary.reset();
  }, [queryErrorResetBoundary]);

  return (
    <Empty>
      <EmptyHeader>
        <EmptyMedia variant="icon">
          <CircleAlertIcon />
        </EmptyMedia>
        <EmptyTitle>{m.shell_load_error()}</EmptyTitle>
        <EmptyDescription>
          {error instanceof Error ? error.message : m.shell_unexpected()}
        </EmptyDescription>
      </EmptyHeader>
      <EmptyContent>
        <Button onClick={() => void router.invalidate()}>
          {m.shell_retry()}
        </Button>
      </EmptyContent>
    </Empty>
  );
}

export function RouteNotFound() {
  return (
    <Empty>
      <EmptyHeader>
        <EmptyMedia variant="icon">
          <SearchXIcon />
        </EmptyMedia>
        <EmptyTitle>{m.shell_missing()}</EmptyTitle>
        <EmptyDescription>{m.shell_missing_help()}</EmptyDescription>
      </EmptyHeader>
      <EmptyContent>
        <Button variant="outline" asChild>
          <Link to="/applications">{m.shell_back()}</Link>
        </Button>
      </EmptyContent>
    </Empty>
  );
}
