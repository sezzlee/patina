import { useBlocker } from '@tanstack/react-router';
import { m } from '@/paraglide/messages';
import type { ReactNode } from 'react';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';

export function PageSection({
  id,
  title,
  description,
  actions,
  className,
  children,
}: {
  id?: string;
  title: ReactNode;
  description?: ReactNode;
  actions?: ReactNode;
  className?: string;
  children: ReactNode;
}) {
  return (
    <section
      id={id}
      className="grid scroll-mt-6 gap-x-10 gap-y-4 py-8 md:grid-cols-[minmax(0,16rem)_minmax(0,1fr)]"
    >
      <div className="flex flex-col gap-1">
        <h2 className="text-sm font-semibold tracking-tight">{title}</h2>
        {description === undefined ? null : (
          <p className="text-sm text-muted-foreground">{description}</p>
        )}
        {actions === undefined ? null : (
          <div className="mt-3 flex flex-wrap gap-2">{actions}</div>
        )}
      </div>
      <div className={cn('flex min-w-0 flex-col gap-4', className)}>
        {children}
      </div>
    </section>
  );
}

export function UnsavedChangesBar({
  message,
  onDiscard,
  discardLabel,
  submit,
}: {
  message: ReactNode;
  onDiscard: () => void;
  discardLabel: string;
  submit: ReactNode;
}) {
  useBlocker({
    shouldBlockFn: ({ current, next }) =>
      current.pathname !== next.pathname &&
      !window.confirm(m.common_leave_unsaved()),
    enableBeforeUnload: true,
  });
  return (
    <div className="sticky bottom-4 z-10 flex items-center gap-3 rounded-xl border bg-popover py-2.5 pr-2.5 pl-4 shadow-lg animate-in fade-in-0 slide-in-from-bottom-2 motion-reduce:animate-none">
      <span className="mr-auto text-sm text-muted-foreground">{message}</span>
      <Button type="button" variant="ghost" onClick={onDiscard}>
        {discardLabel}
      </Button>
      {submit}
    </div>
  );
}
