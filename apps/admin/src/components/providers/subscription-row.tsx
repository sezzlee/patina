import { m } from '@/paraglide/messages';
import type {
  AdminProfile,
  CapacityCooldown,
  CredentialCapacity,
  ModelQuota,
  ProviderModel,
  SubscriptionAccount,
  SubscriptionAccountStatus,
  SubscriptionRateLimits,
} from '@sezzlee/patina-contracts/admin';
import { useServerFn } from '@tanstack/react-start';
import { CircleAlertIcon, InfoIcon } from 'lucide-react';
import { useState } from 'react';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from '@/components/ui/alert-dialog';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Progress } from '@/components/ui/progress';
import { Spinner } from '@/components/ui/spinner';
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from '@/components/ui/tooltip';
import { DropdownMenuItem } from '@/components/ui/dropdown-menu';
import {
  loginSubscription,
  refreshSubscription,
  revokeSubscription,
} from '@/functions/subscriptions.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { formatPercent, formatTimestamp } from '@/lib/format';
import { subscriptionsQuery } from '@/queries';
import {
  ConnectionRow,
  TimestampFact,
  type ConnectionTone,
} from './connection-row';
import {
  SUBSCRIPTION_PROVIDER_LABEL,
  SubscriptionMark,
  subscriptionFamilyOf,
  subscriptionKindLabel,
} from './provider-logo';
import { SignInSteps } from './subscription-sign-in';

const STATUS: Record<
  SubscriptionAccountStatus,
  { label: string; tone: ConnectionTone }
> = {
  awaiting_login: {
    get label() {
      return m.providers_pending();
    },
    tone: 'waiting',
  },
  active: {
    get label() {
      return m.providers_active();
    },
    tone: 'ok',
  },
  expired: {
    get label() {
      return m.providers_expired();
    },
    tone: 'failed',
  },
  revoked: {
    get label() {
      return m.providers_removed();
    },
    tone: 'off',
  },
};

export function SubscriptionRow({
  account,
  profiles,
  cooldown = null,
  capacity = null,
  nowMs,
}: {
  account: SubscriptionAccount;
  profiles: AdminProfile[];
  cooldown?: CapacityCooldown | null | undefined;
  capacity?: CredentialCapacity | null | undefined;
  nowMs: number;
}) {
  const [revokeOpen, setRevokeOpen] = useState(false);
  const removable = account.status !== 'revoked';
  return (
    <>
      <ConnectionRow
        providerFamily={subscriptionFamilyOf(account.provider)}
        icon={
          <SubscriptionMark
            provider={account.provider}
            size="sm"
            muted={account.status === 'revoked'}
          />
        }
        name={account.name}
        kindLabel={subscriptionKindLabel(account.provider)}
        status={STATUS[account.status]}
        cooldown={cooldown}
        capacity={capacity}
        nowMs={nowMs}
        lastUsedAt={account.lastUsedAt}
        credentialRef={account.credentialRef}
        profiles={profiles}
        models={account.models}
        facts={[
          ...(account.planType === null
            ? []
            : [
                {
                  label: m.providers_plan(),
                  value: <span className="capitalize">{account.planType}</span>,
                },
              ]),
          {
            label: m.providers_last_refresh(),
            value: <TimestampFact value={account.refreshedAt} />,
          },
        ]}
        primaryAction={
          account.status === 'active' ? (
            <RefreshButton
              name={account.name}
              requested={account.refreshRequested}
            />
          ) : undefined
        }
        menu={
          removable ? (
            <DropdownMenuItem
              variant="destructive"
              onSelect={() => setRevokeOpen(true)}
            >
              {account.status === 'awaiting_login'
                ? m.providers_cancel()
                : m.common_remove()}
            </DropdownMenuItem>
          ) : undefined
        }
      >
        <SubscriptionState account={account} />
      </ConnectionRow>
      <RevokeDialog
        open={revokeOpen}
        onOpenChange={setRevokeOpen}
        account={account}
        profiles={profiles}
      />
    </>
  );
}

function RefreshButton({
  name,
  requested,
}: {
  name: string;
  requested: boolean;
}) {
  const refresh = useAdminChange({
    change: useServerFn(refreshSubscription),
    invalidates: [subscriptionsQuery.queryKey],
    success: m.providers_refresh_requested({ name }),
  });
  const waiting = requested || refresh.isPending;
  return (
    <Button
      variant="outline"
      size="sm"
      disabled={waiting}
      onClick={() => refresh.mutate({ data: { name } })}
    >
      {waiting ? <Spinner data-icon="inline-start" /> : null}
      {requested ? m.providers_refreshing() : m.providers_refresh_now()}
    </Button>
  );
}

export function SubscriptionState({
  account,
}: {
  account: SubscriptionAccount;
}) {
  switch (account.status) {
    case 'awaiting_login':
      return (
        <SignInSteps
          name={account.name}
          provider={account.provider}
          login={account.login}
        />
      );
    case 'active': {
      if (account.rateLimits !== null) {
        return <UsageWindows limits={account.rateLimits} />;
      }
      const tightest = tightestModelQuota(account.models);
      if (tightest !== null) {
        return <ModelQuotaSummary {...tightest} />;
      }
      return account.provider === 'antigravity' ? (
        <UnknownSubscriptionQuota />
      ) : (
        <p className="text-sm text-muted-foreground">
          {m.providers_wait_usage()}
        </p>
      );
    }
    case 'expired':
      return (
        <div className="flex flex-col items-start gap-4">
          <Alert variant="destructive">
            <CircleAlertIcon />
            <AlertTitle>
              {m.providers_expired_login({
                provider: SUBSCRIPTION_PROVIDER_LABEL[account.provider],
              })}
            </AlertTitle>
            <AlertDescription>{m.providers_expired_hint()}</AlertDescription>
          </Alert>
          <SignInAgainButton name={account.name} />
        </div>
      );
    case 'revoked':
      return (
        <div className="flex flex-col items-start gap-3">
          <p className="text-sm text-muted-foreground">
            {m.providers_deleted_hint()}
          </p>
          <SignInAgainButton name={account.name} />
        </div>
      );
  }
}

function UnknownSubscriptionQuota() {
  return (
    <div className="flex flex-wrap items-center gap-2">
      <Tooltip>
        <TooltipTrigger asChild>
          <Badge
            variant="outline"
            asChild
            className="cursor-help font-normal text-muted-foreground hover:bg-muted/60 hover:text-foreground"
          >
            <button type="button">
              <InfoIcon aria-hidden="true" data-icon="inline-start" />
              {m.providers_quota_unknown()}
            </button>
          </Badge>
        </TooltipTrigger>
        <TooltipContent className="max-w-xs">
          {m.providers_quota_hint()}
        </TooltipContent>
      </Tooltip>
    </div>
  );
}

function SignInAgainButton({ name }: { name: string }) {
  const login = useAdminChange({
    change: useServerFn(loginSubscription),
    invalidates: [subscriptionsQuery.queryKey],
  });
  return (
    <Button
      variant="outline"
      size="sm"
      disabled={login.isPending}
      onClick={() => login.mutate({ data: { name } })}
    >
      {login.isPending ? <Spinner data-icon="inline-start" /> : null}
      {m.providers_again()}
    </Button>
  );
}

function windowLabel(minutes: number | null, fallback: string): string {
  if (minutes === null) return fallback;
  if (minutes === 10_080) return m.providers_weekly();
  if (minutes % 1_440 === 0)
    return m.providers_days({ count: String(minutes / 1_440) });
  if (minutes % 60 === 0)
    return m.providers_hours({ count: String(minutes / 60) });
  return m.providers_minutes({ count: String(minutes) });
}

function tightestModelQuota(models: readonly ProviderModel[]) {
  let tightest: { model: ProviderModel; quota: ModelQuota } | null = null;
  for (const model of models) {
    if (
      model.quota !== null &&
      (tightest === null ||
        model.quota.remainingPercent < tightest.quota.remainingPercent)
    ) {
      tightest = { model, quota: model.quota };
    }
  }
  return tightest;
}

function ModelQuotaSummary({
  model,
  quota,
}: {
  model: ProviderModel;
  quota: ModelQuota;
}) {
  const label = m.providers_model_quota({
    model: model.displayName ?? model.id,
  });
  return (
    <div className="flex max-w-sm flex-col gap-1.5 text-sm">
      <div className="flex justify-between gap-4">
        <span>{label}</span>
        <span className="text-muted-foreground tabular-nums">
          {m.providers_remaining({
            percent: formatPercent(quota.remainingPercent),
          })}
        </span>
      </div>
      <Progress value={100 - quota.remainingPercent} aria-label={label} />
      <span className="text-xs text-muted-foreground">
        {quota.resetsAt === null
          ? m.providers_model_quota_hint()
          : m.providers_resets({ time: formatTimestamp(quota.resetsAt) })}
      </span>
    </div>
  );
}

function UsageWindows({ limits }: { limits: SubscriptionRateLimits }) {
  const windows = [
    { window: limits.primary, fallback: m.providers_short() },
    { window: limits.secondary, fallback: m.providers_long() },
  ].flatMap(({ window, fallback }) =>
    window === null
      ? []
      : [{ ...window, label: windowLabel(window.windowMinutes, fallback) }],
  );

  return (
    <div className="flex flex-col gap-4">
      {limits.ordinaryUsageAllowed === false ? (
        <Alert variant="destructive">
          <CircleAlertIcon />
          <AlertTitle>{m.providers_full()}</AlertTitle>
          <AlertDescription>{m.providers_full_hint()}</AlertDescription>
        </Alert>
      ) : null}
      <div className="grid max-w-2xl gap-x-8 gap-y-4 text-sm sm:grid-cols-2">
        {windows.map((window) => (
          <div key={window.label} className="flex flex-col gap-1.5">
            <div className="flex justify-between gap-4">
              <span>{m.providers_usage({ window: window.label })}</span>
              <span className="text-muted-foreground tabular-nums">
                {formatPercent(window.usedPercent)}
              </span>
            </div>
            <Progress
              value={Math.min(100, window.usedPercent)}
              aria-label={m.providers_usage({ window: window.label })}
            />
            {window.resetsAt === null ? null : (
              <span className="text-xs text-muted-foreground">
                {m.providers_resets({ time: formatTimestamp(window.resetsAt) })}
              </span>
            )}
          </div>
        ))}
      </div>
      <span className="text-xs text-muted-foreground">
        {m.providers_quota_checked({ time: formatTimestamp(limits.checkedAt) })}
      </span>
    </div>
  );
}

function RevokeDialog({
  open,
  onOpenChange,
  account,
  profiles,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  account: SubscriptionAccount;
  profiles: AdminProfile[];
}) {
  const revoke = useAdminChange({
    change: useServerFn(revokeSubscription),
    invalidates: [subscriptionsQuery.queryKey],
    success: m.providers_removed_name({ name: account.name }),
  });
  return (
    <AlertDialog open={open} onOpenChange={onOpenChange}>
      <AlertDialogContent>
        <AlertDialogHeader>
          <AlertDialogTitle>
            {m.providers_confirm_remove({ name: account.name })}
          </AlertDialogTitle>
          <AlertDialogDescription>
            {m.providers_remove_signin()}
            {profiles.length === 0
              ? ''
              : m.providers_affected({ count: String(profiles.length) })}{' '}
            {m.providers_keep_name()}
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogCancel>{m.common_cancel()}</AlertDialogCancel>
          <AlertDialogAction
            variant="destructive"
            disabled={revoke.isPending}
            onClick={() => revoke.mutate({ data: { name: account.name } })}
          >
            {m.common_remove()}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}
