import { useServerFn } from '@tanstack/react-start';
import { useAdminChange } from '@/hooks/use-admin-change';
import { clearProviderCreditBlock } from '@/functions/providers.functions';
import { providerCapacityQuery } from '@/queries';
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
import { m } from '@/paraglide/messages';
import type {
  AdminProfile,
  CapacityCooldown,
  CapacityCooldownReason,
  CredentialCapacity,
  ProviderModel,
} from '@sezzlee/patina-contracts/admin';
import {
  ChevronDownIcon,
  CircleAlertIcon,
  ClockIcon,
  EllipsisIcon,
} from 'lucide-react';
import { useState, type ReactNode } from 'react';
import { CopyButton } from '@/components/copy-button';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
} from '@/components/ui/collapsible';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from '@/components/ui/tooltip';
import {
  formatCooldownRemaining,
  formatPercent,
  formatRelativeTime,
  formatTimestamp,
} from '@/lib/format';
import { cn } from '@/lib/utils';
import { PROVIDER_IDENTITY, type ProviderFamily } from './provider-logo';

export type ConnectionTone = 'ok' | 'waiting' | 'failed' | 'off';

export interface ConnectionFact {
  label: string;
  value: ReactNode;
}

const TONE_DOT: Record<ConnectionTone, string> = {
  ok: 'bg-status-live',
  waiting: 'bg-status-warn',
  failed: 'bg-destructive',
  off: 'bg-muted-foreground/50',
};

const COOLDOWN_REASON_LABEL: Record<CapacityCooldownReason, string> = {
  get provider_rate_limited() {
    return m.providers_rate_limit();
  },
  get subscription_window() {
    return m.providers_window();
  },
};

export function ConnectionRow({
  providerFamily,
  icon,
  name,
  kindLabel,
  status,
  issue,
  cooldown = null,
  capacity = null,
  nowMs,
  lastUsedAt,
  credentialRef,
  profiles,
  models,
  facts = [],
  primaryAction,
  menu,
  children,
}: {
  providerFamily: ProviderFamily;
  icon: ReactNode;
  name: string;
  kindLabel?: string | undefined;
  status: { label: string; tone: ConnectionTone };
  issue?: ReactNode;
  cooldown?: CapacityCooldown | null | undefined;
  capacity?: CredentialCapacity | null | undefined;
  nowMs: number;
  lastUsedAt: string | null;
  credentialRef: string;
  profiles: AdminProfile[];
  models: readonly ProviderModel[];
  facts?: ConnectionFact[];
  primaryAction?: ReactNode;
  menu?: ReactNode;
  children?: ReactNode;
}) {
  const inactive = status.tone === 'off';
  const identity = PROVIDER_IDENTITY[providerFamily];

  return (
    <li
      className={cn(
        'flex flex-col gap-3 px-4 py-4 sm:px-5',
        inactive ? 'border-l-2 border-l-border' : identity.edgeClass,
      )}
    >
      <div className="flex flex-wrap items-start gap-x-3.5 gap-y-3">
        <span aria-hidden="true" className={cn(inactive && 'opacity-60')}>
          {icon}
        </span>
        <div className="flex min-w-0 flex-1 flex-col gap-1">
          <div className="flex flex-wrap items-center gap-x-2 gap-y-1">
            <span
              className={cn(
                'text-sm font-medium break-all',
                inactive && 'text-muted-foreground',
              )}
            >
              {name}
            </span>
            <Badge variant="outline" className="gap-1.5 font-normal">
              <span
                aria-hidden="true"
                className={cn('size-1.5 rounded-full', TONE_DOT[status.tone])}
              />
              {status.label}
            </Badge>
            {!inactive && cooldown !== null ? (
              <CooldownBadge cooldown={cooldown} nowMs={nowMs} />
            ) : null}
            {kindLabel === undefined ? null : (
              <span className="text-xs text-muted-foreground">{kindLabel}</span>
            )}
          </div>
          <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs text-muted-foreground">
            <span suppressHydrationWarning>
              {lastUsedAt === null
                ? m.providers_never_used()
                : m.providers_last_used({
                    time: formatRelativeTime(
                      lastUsedAt,
                      Math.max(nowMs, Date.parse(lastUsedAt)),
                    ),
                  })}
            </span>
            <ProfileUsage profiles={profiles} />
            <span>
              {models.length === 0
                ? m.providers_no_models()
                : m.profiles_model_count({ count: models.length })}
            </span>
          </div>
        </div>
        {primaryAction === undefined && menu === undefined ? null : (
          <div className="flex items-center gap-1">
            {primaryAction}
            {menu === undefined ? null : (
              <DropdownMenu>
                <DropdownMenuTrigger asChild>
                  <Button
                    variant="ghost"
                    size="icon-sm"
                    aria-label={m.providers_more({ name })}
                  >
                    <EllipsisIcon />
                  </Button>
                </DropdownMenuTrigger>
                <DropdownMenuContent align="end">{menu}</DropdownMenuContent>
              </DropdownMenu>
            )}
          </div>
        )}
      </div>
      <div className="flex flex-col gap-3 sm:pl-12">
        {issue === undefined || issue === null ? null : (
          <p className="flex items-start gap-2 text-sm text-destructive">
            <CircleAlertIcon
              aria-hidden="true"
              className="mt-0.5 size-4 shrink-0"
            />
            <span>{issue}</span>
          </p>
        )}
        {capacity?.creditExhausted ? <CreditBlock capacity={capacity} /> : null}
        {children}
        <ConnectionDetails
          credentialRef={credentialRef}
          models={models}
          capacity={capacity}
          facts={facts}
        />
      </div>
    </li>
  );
}

function CreditBlock({ capacity }: { capacity: CredentialCapacity }) {
  const clear = useAdminChange({
    change: useServerFn(clearProviderCreditBlock),
    invalidates: [providerCapacityQuery.queryKey],
    success: m.providers_credit_cleared(),
  });
  const { kind, name, maxConcurrent, sharedScopeId } = capacity;
  return (
    <div className="flex flex-wrap items-center gap-2 text-sm">
      <CircleAlertIcon className="size-4 text-status-warn" aria-hidden="true" />
      {m.providers_credit_blocked()}
      <AlertDialog>
        <AlertDialogTrigger asChild>
          <Button variant="outline" size="sm" disabled={clear.isPending}>
            {m.providers_clear_credit()}
          </Button>
        </AlertDialogTrigger>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>
              {m.providers_clear_credit_title({ name })}
            </AlertDialogTitle>
            <AlertDialogDescription>
              {m.providers_clear_credit_help()}
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>{m.common_cancel()}</AlertDialogCancel>
            <AlertDialogAction
              onClick={() =>
                clear.mutate({
                  data: {
                    credential: { kind, name },
                    settings: { maxConcurrent, sharedScopeId },
                  },
                })
              }
            >
              {m.providers_clear_credit()}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </div>
  );
}

function ConnectionDetails({
  credentialRef,
  models,
  capacity,
  facts,
}: {
  credentialRef: string;
  models: readonly ProviderModel[];
  capacity: CredentialCapacity | null;
  facts: ConnectionFact[];
}) {
  const [open, setOpen] = useState(false);
  const rows: ConnectionFact[] = [
    {
      label: m.providers_reference(),
      value: (
        <span className="inline-flex items-center gap-0.5">
          <code className="font-mono-literal break-all">{credentialRef}</code>
          <CopyButton
            value={credentialRef}
            label={m.providers_copy()}
            size="icon-xs"
          />
        </span>
      ),
    },
    ...facts,
    ...(capacity === null
      ? []
      : [
          {
            label: m.providers_concurrency(),
            value:
              capacity.maxConcurrent === null
                ? m.providers_concurrency_open({
                    live: String(capacity.livePermits),
                  })
                : m.providers_concurrency_value({
                    live: String(capacity.livePermits),
                    max: String(capacity.maxConcurrent),
                  }),
          },
        ]),
  ];

  return (
    <Collapsible open={open} onOpenChange={setOpen}>
      <CollapsibleTrigger asChild>
        <Button
          variant="link"
          size="sm"
          className="h-auto px-0 text-xs text-muted-foreground"
        >
          {m.providers_details()}
          <ChevronDownIcon
            data-icon="inline-end"
            className={cn('transition-transform', open && 'rotate-180')}
          />
        </Button>
      </CollapsibleTrigger>
      <CollapsibleContent className="pt-3">
        <dl className="grid max-w-3xl grid-cols-[minmax(7rem,auto)_1fr] gap-x-6 gap-y-2 text-xs">
          {rows.map(({ label, value }) => (
            <div key={label} className="contents">
              <dt className="text-muted-foreground">{label}</dt>
              <dd className="min-w-0">{value}</dd>
            </div>
          ))}
          <dt className="text-muted-foreground">{m.providers_models()}</dt>
          <dd className="min-w-0">
            {models.length === 0 ? (
              m.providers_no_models()
            ) : (
              <ul className="flex max-h-40 flex-wrap gap-1 overflow-y-auto">
                {models.map(({ id, displayName, quota }) => (
                  <li key={id}>
                    <Badge
                      variant="secondary"
                      className="font-mono-literal font-normal"
                      title={displayName ?? undefined}
                    >
                      {id}
                      {quota === null ? null : (
                        <span className="text-muted-foreground tabular-nums">
                          {formatPercent(quota.remainingPercent)}
                        </span>
                      )}
                    </Badge>
                  </li>
                ))}
              </ul>
            )}
          </dd>
        </dl>
      </CollapsibleContent>
    </Collapsible>
  );
}

export function TimestampFact({ value }: { value: string | null }) {
  return value === null ? m.providers_not_yet() : formatTimestamp(value);
}

function CooldownBadge({
  cooldown,
  nowMs,
}: {
  cooldown: CapacityCooldown;
  nowMs: number;
}) {
  const remaining = formatCooldownRemaining(cooldown.until, nowMs);
  if (remaining === undefined) return null;
  const reasonLabel =
    cooldown.reason === null
      ? m.providers_cooldown()
      : COOLDOWN_REASON_LABEL[cooldown.reason];

  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <Badge
          variant="outline"
          asChild
          className="cursor-help border-status-warn/40 bg-status-warn/10 font-medium text-status-warn tabular-nums"
        >
          <button type="button">
            <ClockIcon aria-hidden="true" data-icon="inline-start" />
            <span suppressHydrationWarning>
              {m.providers_wait()} {remaining}
            </span>
          </button>
        </Badge>
      </TooltipTrigger>
      <TooltipContent className="max-w-xs">
        {m.providers_resume({
          reason: reasonLabel,
          time: formatTimestamp(cooldown.until),
        })}
      </TooltipContent>
    </Tooltip>
  );
}

function ProfileUsage({ profiles }: { profiles: AdminProfile[] }) {
  if (profiles.length === 0) return <span>{m.providers_unused()}</span>;
  const names = profiles.map(({ displayName }) => displayName).join(', ');
  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <button
          type="button"
          className="rounded-sm underline decoration-dotted underline-offset-4 outline-none"
        >
          {m.providers_profile_count({ count: profiles.length })}
        </button>
      </TooltipTrigger>
      <TooltipContent className="max-w-xs">{names}</TooltipContent>
    </Tooltip>
  );
}
