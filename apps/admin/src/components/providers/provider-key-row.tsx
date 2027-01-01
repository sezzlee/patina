import { m } from '@/paraglide/messages';
import {
  providerKeyCredentialRef,
  type AdminProfile,
  type CapacityCooldown,
  type CredentialCapacity,
  type ProviderKey,
  type ProviderKeyStatus,
} from '@sezzlee/patina-contracts/admin';
import { useServerFn } from '@tanstack/react-start';
import { useState } from 'react';
import { toast } from 'sonner';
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
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogClose,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import {
  DropdownMenuGroup,
  DropdownMenuItem,
} from '@/components/ui/dropdown-menu';
import { Spinner } from '@/components/ui/spinner';
import {
  checkProviderKey,
  replaceProviderKeySecret,
  revokeProviderKey,
} from '@/functions/providers.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { credentialModelsQuery, providerKeysQuery } from '@/queries';
import {
  ConnectionRow,
  TimestampFact,
  type ConnectionTone,
} from './connection-row';
import { ContextWindowsForm } from './context-windows-form';
import { ProviderKeyForm } from './provider-key-form';
import {
  PROVIDER_IDENTITY,
  ProviderMark,
  type ProviderFamily,
} from './provider-logo';

const STATUS: Record<
  ProviderKeyStatus,
  { label: string; tone: ConnectionTone }
> = {
  active: {
    get label() {
      return m.providers_working();
    },
    tone: 'ok',
  },
  rejected: {
    get label() {
      return m.providers_key_rejected();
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

export function ProviderKeyRow({
  providerKey,
  profiles,
  cooldown = null,
  capacity = null,
  nowMs,
}: {
  providerKey: ProviderKey;
  profiles: AdminProfile[];
  cooldown?: CapacityCooldown | null | undefined;
  capacity?: CredentialCapacity | null | undefined;
  nowMs: number;
}) {
  const [dialog, setDialog] = useState<
    'replace' | 'revoke' | 'context-windows' | null
  >(null);
  const removed = providerKey.status === 'revoked';
  const providerName = PROVIDER_IDENTITY[providerKey.provider].name;

  return (
    <>
      <ConnectionRow
        providerFamily={providerKey.provider}
        icon={
          <ProviderMark
            provider={providerKey.provider}
            size="sm"
            muted={removed}
          />
        }
        name={providerKey.name}
        status={STATUS[providerKey.status]}
        issue={
          providerKey.status === 'rejected'
            ? m.providers_key_rejected_hint({
                provider: providerName,
              })
            : undefined
        }
        cooldown={cooldown}
        capacity={capacity}
        nowMs={nowMs}
        lastUsedAt={providerKey.lastUsedAt}
        credentialRef={providerKey.credentialRef}
        profiles={profiles}
        models={providerKey.models}
        facts={[
          ...(providerKey.provider === 'openai_compatible' &&
          providerKey.baseUrl !== null
            ? [
                {
                  label: m.providers_base_url(),
                  value: (
                    <code className="font-mono-literal break-all">
                      {providerKey.baseUrl}
                    </code>
                  ),
                },
              ]
            : []),
          {
            label: m.providers_key_hint_label(),
            value: (
              <code className="font-mono-literal">…{providerKey.hint}</code>
            ),
          },
          {
            label: m.providers_last_check(),
            value: <TimestampFact value={providerKey.checkedAt} />,
          },
          {
            label: m.providers_last_accepted(),
            value: <TimestampFact value={providerKey.verifiedAt} />,
          },
        ]}
        primaryAction={
          removed ? (
            <Button
              variant="outline"
              size="sm"
              onClick={() => setDialog('replace')}
            >
              {m.providers_reactivate()}
            </Button>
          ) : providerKey.status === 'rejected' ? (
            <Button
              variant="outline"
              size="sm"
              onClick={() => setDialog('replace')}
            >
              {m.providers_replace()}
            </Button>
          ) : (
            <CheckKeyButton
              name={providerKey.name}
              requested={providerKey.checkRequested}
            />
          )
        }
        menu={
          removed ? undefined : (
            <DropdownMenuGroup>
              {providerKey.provider === 'openai_compatible' ? (
                <DropdownMenuItem onSelect={() => setDialog('context-windows')}>
                  {m.providers_context_windows()}
                </DropdownMenuItem>
              ) : null}
              {providerKey.status === 'rejected' ? (
                <CheckKeyMenuItem name={providerKey.name} />
              ) : (
                <DropdownMenuItem onSelect={() => setDialog('replace')}>
                  {m.providers_replace()}
                </DropdownMenuItem>
              )}
              <DropdownMenuItem
                variant="destructive"
                onSelect={() => setDialog('revoke')}
              >
                {m.common_remove()}
              </DropdownMenuItem>
            </DropdownMenuGroup>
          )
        }
      />
      <ReplaceKeyDialog
        open={dialog === 'replace'}
        onOpenChange={(open) => setDialog(open ? 'replace' : null)}
        name={providerKey.name}
        provider={providerKey.provider}
        baseUrl={providerKey.baseUrl}
        removed={removed}
      />
      {providerKey.provider === 'openai_compatible' ? (
        <ContextWindowsDialog
          open={dialog === 'context-windows'}
          onOpenChange={(open) => setDialog(open ? 'context-windows' : null)}
          providerKey={providerKey}
        />
      ) : null}
      <RevokeKeyDialog
        open={dialog === 'revoke'}
        onOpenChange={(open) => setDialog(open ? 'revoke' : null)}
        name={providerKey.name}
        profileCount={profiles.length}
      />
    </>
  );
}

function useCheckKey(name: string) {
  return useAdminChange({
    change: useServerFn(checkProviderKey),
    invalidates: [providerKeysQuery.queryKey],
    success: m.providers_check_requested({ name }),
  });
}

function CheckKeyButton({
  name,
  requested,
}: {
  name: string;
  requested: boolean;
}) {
  const check = useCheckKey(name);
  const waiting = requested || check.isPending;
  return (
    <Button
      variant="outline"
      size="sm"
      disabled={waiting}
      onClick={() => check.mutate({ data: { name } })}
    >
      {waiting ? <Spinner data-icon="inline-start" /> : null}
      {requested ? m.providers_checking() : m.providers_check_now()}
    </Button>
  );
}

function CheckKeyMenuItem({ name }: { name: string }) {
  const check = useCheckKey(name);
  return (
    <DropdownMenuItem
      disabled={check.isPending}
      onSelect={() => check.mutate({ data: { name } })}
    >
      {m.providers_check_now()}
    </DropdownMenuItem>
  );
}

function ReplaceKeyDialog({
  open,
  onOpenChange,
  name,
  provider,
  baseUrl,
  removed,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  name: string;
  provider: ProviderFamily;
  baseUrl: string | null;
  removed: boolean;
}) {
  const replace = useServerFn(replaceProviderKeySecret);
  const label = removed ? m.providers_reactivate() : m.providers_replace();
  const providerName = PROVIDER_IDENTITY[provider].name;

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>{label}</DialogTitle>
          <DialogDescription>
            {m.providers_replace_hint({ provider: providerName, name })}
          </DialogDescription>
        </DialogHeader>
        {open ? (
          <ProviderKeyForm
            provider={provider}
            baseUrl={baseUrl}
            submit={(secret) => replace({ data: { name, secret } })}
            onVerified={() => onOpenChange(false)}
          />
        ) : null}
      </DialogContent>
    </Dialog>
  );
}

function ContextWindowsDialog({
  open,
  onOpenChange,
  providerKey,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  providerKey: ProviderKey;
}) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-lg">
        <DialogHeader>
          <DialogTitle>{m.providers_context_windows()}</DialogTitle>
          <DialogDescription>
            {m.providers_context_windows_hint({ name: providerKey.name })}
          </DialogDescription>
        </DialogHeader>
        {open ? (
          <ContextWindowsForm
            providerKey={providerKey}
            onSaved={() => {
              toast.success(
                m.providers_context_windows_saved({ name: providerKey.name }),
              );
              onOpenChange(false);
            }}
            secondaryAction={
              <DialogClose asChild>
                <Button type="button" variant="outline">
                  {m.common_cancel()}
                </Button>
              </DialogClose>
            }
          />
        ) : null}
      </DialogContent>
    </Dialog>
  );
}

function RevokeKeyDialog({
  open,
  onOpenChange,
  name,
  profileCount,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  name: string;
  profileCount: number;
}) {
  const revoke = useAdminChange({
    change: useServerFn(revokeProviderKey),
    invalidates: [
      providerKeysQuery.queryKey,
      credentialModelsQuery(providerKeyCredentialRef(name)).queryKey,
    ],
    success: m.providers_removed_name({ name }),
  });

  return (
    <AlertDialog open={open} onOpenChange={onOpenChange}>
      <AlertDialogContent>
        <AlertDialogHeader>
          <AlertDialogTitle>
            {m.providers_confirm_remove({ name })}
          </AlertDialogTitle>
          <AlertDialogDescription>
            {m.providers_remove_key_hint()}{' '}
            {profileCount === 0
              ? m.providers_no_profiles()
              : m.providers_inactive_profiles({ count: String(profileCount) })}
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogCancel>{m.common_cancel()}</AlertDialogCancel>
          <AlertDialogAction
            variant="destructive"
            disabled={revoke.isPending}
            onClick={() => revoke.mutate({ data: { name } })}
          >
            {m.common_remove()}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}
