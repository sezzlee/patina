import { m } from '@/paraglide/messages';
import type {
  CapacityCredentialRef,
  LiveProviderScope,
  LiveRunnerHost,
  LiveWorker,
} from '@sezzlee/patina-contracts/admin';
import {
  AlertTriangleIcon,
  ClockIcon,
  KeyRoundIcon,
  ServerIcon,
} from 'lucide-react';
import {
  ProviderLogo,
  SubscriptionProviderLogo,
  type ProviderFamily,
} from '@/components/providers/provider-logo';
import { Badge } from '@/components/ui/badge';
import {
  Card,
  CardAction,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card';
import { formatAgeSeconds, formatNumber, shortId } from '@/lib/format';
import { cn } from '@/lib/utils';
import { CapacityBar } from './capacity-bar';
import {
  ADMISSION_MODE_LABEL,
  capacityTone,
  formatCooldownOpensIn,
  workerHeartbeatHealth,
} from './live-format';

export function CapacitySection({
  workers,
  providerLimitScopes,
  recordedRunnerHosts,
  apiKeyProviderByName,
  nowMs,
}: {
  workers: readonly LiveWorker[];
  providerLimitScopes: readonly LiveProviderScope[];
  recordedRunnerHosts: readonly LiveRunnerHost[];
  apiKeyProviderByName: ReadonlyMap<string, ProviderFamily>;
  nowMs: number;
}) {
  return (
    <section aria-labelledby="capacity-heading" className="flex flex-col gap-4">
      <div className="flex flex-col gap-0.5">
        <h2
          id="capacity-heading"
          className="font-heading text-base font-semibold tracking-tight"
        >
          {m.live_capacity()}
        </h2>
        <p className="text-xs text-muted-foreground">
          {m.live_capacity_hint()}
        </p>
      </div>

      <div className="grid items-start gap-5 lg:grid-cols-2">
        {/* Workers */}
        <Card>
          <CardHeader>
            <CardTitle className="text-sm">{m.live_workers()}</CardTitle>
            <CardDescription>{m.live_workers_hint()}</CardDescription>
            <CardAction>
              <Badge
                variant="secondary"
                className="font-mono-literal text-[11px] tabular-nums"
              >
                {workers.length}
              </Badge>
            </CardAction>
          </CardHeader>
          <CardContent>
            {workers.length === 0 ? (
              <div className="flex items-center gap-2 rounded-lg border border-status-warn/40 bg-status-warn/10 px-3.5 py-3 text-sm text-status-warn">
                <AlertTriangleIcon
                  aria-hidden="true"
                  className="size-4 shrink-0"
                />
                <span>{m.live_workers_empty()}</span>
              </div>
            ) : (
              <ul className="divide-y">
                {workers.map((worker) => (
                  <WorkerRow
                    key={worker.instanceId}
                    worker={worker}
                    nowMs={nowMs}
                  />
                ))}
              </ul>
            )}
          </CardContent>
        </Card>

        {/* Provider Limit Scopes */}
        <Card>
          <CardHeader>
            <CardTitle className="text-sm">
              {m.live_provider_limits()}
            </CardTitle>
            <CardDescription>{m.live_limits_hint()}</CardDescription>
            <CardAction>
              <Badge
                variant="secondary"
                className="font-mono-literal text-[11px] tabular-nums"
              >
                {providerLimitScopes.length}
              </Badge>
            </CardAction>
          </CardHeader>
          <CardContent>
            {providerLimitScopes.length === 0 ? (
              <p className="py-2 text-sm text-muted-foreground">
                {m.live_limits_empty()}
              </p>
            ) : (
              <ul className="divide-y">
                {providerLimitScopes.map((scope) => (
                  <ProviderScopeRow
                    key={scope.id}
                    scope={scope}
                    apiKeyProviderByName={apiKeyProviderByName}
                    nowMs={nowMs}
                  />
                ))}
              </ul>
            )}
          </CardContent>
        </Card>
      </div>

      {/* Recorded Runner Hosts (only when present) */}
      {recordedRunnerHosts.length === 0 ? null : (
        <Card>
          <CardHeader>
            <CardTitle className="text-sm">{m.live_hosts()}</CardTitle>
            <CardDescription>{m.live_hosts_hint()}</CardDescription>
            <CardAction>
              <Badge
                variant="secondary"
                className="font-mono-literal text-[11px] tabular-nums"
              >
                {recordedRunnerHosts.length}
              </Badge>
            </CardAction>
          </CardHeader>
          <CardContent>
            <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
              {recordedRunnerHosts.map((host) => {
                const tone = capacityTone(host.slotsInUse, host.slots);
                return (
                  <div
                    key={host.id}
                    className="flex flex-col gap-2 rounded-lg border bg-background px-3.5 py-3"
                  >
                    <div className="flex items-center justify-between gap-2">
                      <span className="inline-flex min-w-0 items-center gap-1.5 font-mono-literal text-xs font-medium">
                        <ServerIcon
                          aria-hidden="true"
                          className="size-3.5 shrink-0 text-muted-foreground"
                        />
                        <span className="truncate">{host.id}</span>
                      </span>
                      <span
                        className={cn(
                          'shrink-0 font-mono-literal text-xs tabular-nums',
                          tone === 'full'
                            ? 'font-medium text-destructive'
                            : tone === 'warn'
                              ? 'font-medium text-status-warn'
                              : 'text-muted-foreground',
                        )}
                      >
                        {m.live_slots({
                          used: host.slotsInUse,
                          total: host.slots,
                        })}
                      </span>
                    </div>
                    <CapacityBar
                      used={host.slotsInUse}
                      limit={host.slots}
                      label={m.live_slots_used({
                        name: host.id,
                        used: String(host.slotsInUse),
                        total: String(host.slots),
                      })}
                    />
                  </div>
                );
              })}
            </div>
          </CardContent>
        </Card>
      )}

      <p className="text-xs text-muted-foreground">{m.live_resources_hint()}</p>
    </section>
  );
}

function WorkerRow({ worker, nowMs }: { worker: LiveWorker; nowMs: number }) {
  const displayName = worker.name ?? shortId(worker.instanceId);
  const health = workerHeartbeatHealth(worker, nowMs);
  const effectiveSlots = worker.publishedSlots;
  const tone = capacityTone(worker.runsHeld, effectiveSlots);
  const heartbeatText =
    worker.lastHeartbeatAgeSeconds === null
      ? m.live_no_heartbeat()
      : m.live_heartbeat({
          age: formatAgeSeconds(worker.lastHeartbeatAgeSeconds),
        });

  return (
    <li className="flex flex-col gap-2 py-3 first:pt-0 last:pb-0">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex min-w-0 flex-wrap items-center gap-1.5">
          <span className="truncate font-mono-literal text-sm font-medium">
            {displayName}
          </span>
          <Badge variant="outline" className="h-5 text-[11px] font-normal">
            {ADMISSION_MODE_LABEL[worker.admissionMode]}
          </Badge>
          {worker.draining ? (
            <Badge
              variant="outline"
              className="h-5 border-status-warn/40 bg-status-warn/10 text-[11px] text-status-warn"
            >
              {m.live_draining()}
            </Badge>
          ) : null}
        </div>
        <div className="flex items-center gap-1.5">
          {health === 'expired' ? (
            <Badge variant="destructive" className="h-5 text-[11px]">
              {m.live_expired()}
            </Badge>
          ) : health === 'stale' ? (
            <Badge
              variant="outline"
              className="h-5 border-status-warn/40 bg-status-warn/10 text-[11px] text-status-warn"
            >
              {m.live_delayed()}
            </Badge>
          ) : null}
          <span
            className={cn(
              'font-mono-literal text-xs tabular-nums',
              health === 'expired'
                ? 'text-destructive'
                : health === 'stale'
                  ? 'text-status-warn'
                  : 'text-muted-foreground',
            )}
            suppressHydrationWarning
          >
            {heartbeatText}
          </span>
        </div>
      </div>

      <div className="flex items-center gap-3">
        <CapacityBar
          used={worker.runsHeld}
          limit={effectiveSlots}
          label={m.live_slots_used({
            name: displayName,
            used: String(worker.runsHeld),
            total: String(effectiveSlots),
          })}
          className="flex-1"
        />
        <span
          className={cn(
            'shrink-0 font-mono-literal text-xs tabular-nums',
            tone === 'full'
              ? 'font-medium text-destructive'
              : tone === 'warn'
                ? 'font-medium text-status-warn'
                : 'text-muted-foreground',
          )}
        >
          {m.live_slots({ used: worker.runsHeld, total: effectiveSlots })}
          {worker.publishedSlots < worker.slots
            ? m.live_slot_limit({ count: String(worker.slots) })
            : ''}
        </span>
      </div>
    </li>
  );
}

function ProviderScopeRow({
  scope,
  apiKeyProviderByName,
  nowMs,
}: {
  scope: LiveProviderScope;
  apiKeyProviderByName: ReadonlyMap<string, ProviderFamily>;
  nowMs: number;
}) {
  const opensIn = formatCooldownOpensIn(scope.cooldownUntil, nowMs);
  const tone = capacityTone(scope.permitsInUse, scope.maxConcurrent);
  const isShared = scope.credentials.length > 1;

  return (
    <li className="flex flex-col gap-2 py-3 first:pt-0 last:pb-0">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex min-w-0 flex-wrap items-center gap-1.5">
          {scope.credentials.length === 0 ? (
            <span className="font-mono-literal text-xs text-muted-foreground">
              {shortId(scope.id)}
            </span>
          ) : (
            scope.credentials.map((credential) => (
              <CredentialChip
                key={`${credential.kind}:${credential.name}`}
                credential={credential}
                apiKeyProviderByName={apiKeyProviderByName}
              />
            ))
          )}
          {isShared ? (
            <Badge variant="secondary" className="h-5 text-[10px]">
              {m.live_shared()}
            </Badge>
          ) : null}
        </div>

        {opensIn === undefined ? null : (
          <Badge
            variant="outline"
            className="h-5 gap-1 border-status-warn/40 bg-status-warn/10 font-mono-literal text-[11px] text-status-warn tabular-nums"
            suppressHydrationWarning
          >
            <ClockIcon aria-hidden="true" className="size-3" />
            {opensIn}
          </Badge>
        )}
      </div>

      <div className="flex items-center gap-3">
        {scope.maxConcurrent === null ? (
          <span className="font-mono-literal text-xs text-muted-foreground tabular-nums">
            {m.live_unlimited({ used: formatNumber(scope.permitsInUse) })}
          </span>
        ) : (
          <>
            <CapacityBar
              used={scope.permitsInUse}
              limit={scope.maxConcurrent}
              label={m.live_permits_used({
                used: String(scope.permitsInUse),
                total: String(scope.maxConcurrent),
              })}
              className="flex-1"
            />
            <span
              className={cn(
                'shrink-0 font-mono-literal text-xs tabular-nums',
                tone === 'full'
                  ? 'font-medium text-destructive'
                  : tone === 'warn'
                    ? 'font-medium text-status-warn'
                    : 'text-muted-foreground',
              )}
            >
              {m.live_permits({
                used: scope.permitsInUse,
                total: scope.maxConcurrent,
              })}
            </span>
          </>
        )}
      </div>
    </li>
  );
}

function CredentialChip({
  credential,
  apiKeyProviderByName,
}: {
  credential: CapacityCredentialRef;
  apiKeyProviderByName: ReadonlyMap<string, ProviderFamily>;
}) {
  const logo =
    credential.kind === 'apikey' ? (
      (() => {
        const family = apiKeyProviderByName.get(credential.name);
        return family === undefined ? (
          <KeyRoundIcon
            aria-hidden="true"
            className="size-3.5 shrink-0 text-muted-foreground"
          />
        ) : (
          <ProviderLogo provider={family} className="size-3.5 shrink-0" />
        );
      })()
    ) : (
      <SubscriptionProviderLogo
        provider={credential.kind}
        className="size-3.5 shrink-0"
      />
    );

  return (
    <span className="inline-flex max-w-full items-center gap-1.5 rounded-md border bg-muted/40 px-2 py-0.5 text-xs">
      {logo}
      <span className="truncate font-mono-literal font-medium">
        {credential.name}
      </span>
    </span>
  );
}
