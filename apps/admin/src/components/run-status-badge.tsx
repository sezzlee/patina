import { m } from '@/paraglide/messages';
import type { RunStatus } from '@sezzlee/patina-contracts/admin';
import {
  AlertTriangleIcon,
  BanIcon,
  CheckCircle2Icon,
  ClockIcon,
  HourglassIcon,
  LoaderCircleIcon,
  XCircleIcon,
  type LucideIcon,
} from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import { cn } from '@/lib/utils';

type BadgeVariant = 'default' | 'secondary' | 'destructive' | 'outline';

export const RUN_STATUS_LABEL = {
  get queued() {
    return m.status_queued();
  },
  get running() {
    return m.status_running();
  },
  get waiting_mcp_task() {
    return m.status_external();
  },
  get needs_attention() {
    return m.status_decision();
  },
  get succeeded() {
    return m.status_succeeded();
  },
  get failed() {
    return m.status_failed();
  },
  get cancelled() {
    return m.status_cancelled();
  },
} as const satisfies Record<RunStatus, string>;

const statusStyle: Record<
  RunStatus,
  { variant: BadgeVariant; toneClass: string }
> = {
  queued: {
    variant: 'outline',
    toneClass: 'text-muted-foreground',
  },
  running: {
    variant: 'outline',
    toneClass: 'border-status-info/35 bg-status-info/10 text-status-info',
  },
  waiting_mcp_task: {
    variant: 'outline',
    toneClass: 'border-status-info/35 bg-status-info/10 text-status-info',
  },
  needs_attention: {
    variant: 'destructive',
    toneClass: '',
  },
  succeeded: {
    variant: 'outline',
    toneClass: 'border-status-live/35 bg-status-live/10 text-status-live',
  },
  failed: {
    variant: 'destructive',
    toneClass: '',
  },
  cancelled: {
    variant: 'outline',
    toneClass: 'text-muted-foreground',
  },
};

const statusIcon = {
  queued: ClockIcon,
  running: LoaderCircleIcon,
  waiting_mcp_task: HourglassIcon,
  needs_attention: AlertTriangleIcon,
  succeeded: CheckCircle2Icon,
  failed: XCircleIcon,
  cancelled: BanIcon,
} as const satisfies Record<RunStatus, LucideIcon>;

export function RunStatusBadge({ status }: { status: RunStatus }) {
  const Icon = statusIcon[status];
  const { variant, toneClass } = statusStyle[status];
  const spinning = status === 'running';
  return (
    <Badge variant={variant} className={cn('font-medium', toneClass)}>
      <Icon
        aria-hidden="true"
        data-icon="inline-start"
        className={spinning ? 'animate-spin' : undefined}
      />
      {RUN_STATUS_LABEL[status]}
    </Badge>
  );
}
