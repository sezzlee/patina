import { m } from '@/paraglide/messages';
import type {
  AdminProfile,
  CapacityCooldown,
  CapacityCooldownReason,
  ProviderModel,
} from '@sezzlee/patina-contracts/admin';
import { ClockIcon } from 'lucide-react';
import type { ReactNode } from 'react';
import { CopyButton } from '@/components/copy-button';
import { Badge } from '@/components/ui/badge';
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from '@/components/ui/tooltip';
import { formatCooldownRemaining, formatTimestamp } from '@/lib/format';
import { cn } from '@/lib/utils';
import { PROVIDER_IDENTITY, type ProviderFamily } from './provider-logo';

export type ConnectionTone = 'ok' | 'waiting' | 'failed' | 'off';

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
  details,
  status,
  cooldown = null,
  nowMs,
  credentialRef,
  profiles,
  models,
  actions,
  children,
}: {
  providerFamily: ProviderFamily;
  icon: ReactNode;
  name: string;
  kindLabel: string;
  details?: ReactNode;
  status: { label: string; tone: ConnectionTone };
  cooldown?: CapacityCooldown | null | undefined;
  nowMs?: number | undefined;
  credentialRef: string;
  profiles: AdminProfile[];
  models: readonly ProviderModel[];
  actions?: ReactNode;
  children?: ReactNode;
}) {
  const inactive = status.tone === 'off';
  const identity = PROVIDER_IDENTITY[providerFamily];

  return (
    <li
      className={cn(
        'flex flex-col gap-3.5 px-4 py-3.5 sm:px-5',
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
            <Badge
              variant="outline"
              className={cn('font-normal', !inactive && identity.badgeClass)}
            >
              {kindLabel}
            </Badge>
            {!inactive && cooldown !== null && nowMs !== undefined ? (
              <CooldownBadge cooldown={cooldown} nowMs={nowMs} />
            ) : null}
          </div>
          {details === undefined ? null : (
            <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-muted-foreground">
              {details}
            </div>
          )}
          <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-muted-foreground">
            <span className="inline-flex items-center gap-0.5">
              <code className="font-mono-literal break-all">
                {credentialRef}
              </code>
              <CopyButton
                value={credentialRef}
                label={m.providers_copy()}
                size="icon-xs"
              />
            </span>
            <ProfileUsage profiles={profiles} />
            <ModelCount models={models} />
          </div>
        </div>
        {actions === undefined ? null : (
          <div className="flex items-center gap-1">{actions}</div>
        )}
      </div>
      {children === undefined ? null : (
        <div className="sm:pl-12">{children}</div>
      )}
    </li>
  );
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

function ModelCount({ models }: { models: readonly ProviderModel[] }) {
  if (models.length === 0) return <span>{m.providers_no_models()}</span>;
  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <button
          type="button"
          className="rounded-sm underline decoration-dotted underline-offset-4 outline-none focus-visible:ring-3 focus-visible:ring-ring/50"
        >
          {m.profiles_model_count({ count: models.length })}
        </button>
      </TooltipTrigger>
      <TooltipContent className="max-w-80 font-mono-literal text-xs wrap-anywhere">
        {models.map(({ id }) => id).join(', ')}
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
          className="rounded-sm underline decoration-dotted underline-offset-4 outline-none focus-visible:ring-3 focus-visible:ring-ring/50"
        >
          {m.providers_profile_count({ count: profiles.length })}
        </button>
      </TooltipTrigger>
      <TooltipContent className="max-w-xs">{names}</TooltipContent>
    </Tooltip>
  );
}
