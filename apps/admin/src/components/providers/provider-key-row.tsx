import { m } from '@/paraglide/messages';
import {
  providerKeyCredentialRef,
  type AdminProfile,
  type CapacityCooldown,
  type ProviderKey,
} from '@sezzlee/patina-contracts/admin';
import { useServerFn } from '@tanstack/react-start';
import { useState } from 'react';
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
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from '@/components/ui/dialog';
import {
  replaceProviderKeySecret,
  revokeProviderKey,
} from '@/functions/providers.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { formatTimestamp } from '@/lib/format';
import { credentialModelsQuery, providerKeysQuery } from '@/queries';
import { ConnectionRow } from './connection-row';
import { ProviderKeyForm } from './provider-key-form';
import {
  PROVIDER_IDENTITY,
  ProviderMark,
  type ProviderFamily,
} from './provider-logo';

export function ProviderKeyRow({
  providerKey,
  profiles,
  cooldown = null,
  nowMs,
}: {
  providerKey: ProviderKey;
  profiles: AdminProfile[];
  cooldown?: CapacityCooldown | null | undefined;
  nowMs?: number | undefined;
}) {
  const active = providerKey.status === 'active';
  const identity = PROVIDER_IDENTITY[providerKey.provider];
  return (
    <ConnectionRow
      providerFamily={providerKey.provider}
      icon={
        <ProviderMark
          provider={providerKey.provider}
          size="sm"
          muted={!active}
        />
      }
      name={providerKey.name}
      kindLabel={identity.apiKeyLabel}
      details={
        <>
          <code className="font-mono-literal text-xs">…{providerKey.hint}</code>
          <span>
            {providerKey.verifiedAt === null
              ? m.providers_not_verified()
              : m.providers_verified_at({
                  time: formatTimestamp(providerKey.verifiedAt),
                })}
          </span>
        </>
      }
      status={
        active
          ? { label: m.common_enabled(), tone: 'ok' }
          : { label: m.providers_removed(), tone: 'off' }
      }
      cooldown={cooldown}
      nowMs={nowMs}
      credentialRef={providerKey.credentialRef}
      profiles={profiles}
      models={providerKey.models}
      actions={
        <>
          <ReplaceKeyDialog
            name={providerKey.name}
            provider={providerKey.provider}
            active={active}
          />
          {active ? (
            <RevokeKeyButton
              name={providerKey.name}
              profileCount={profiles.length}
            />
          ) : null}
        </>
      }
    />
  );
}

function ReplaceKeyDialog({
  name,
  provider,
  active,
}: {
  name: string;
  provider: ProviderFamily;
  active: boolean;
}) {
  const [open, setOpen] = useState(false);
  const replace = useServerFn(replaceProviderKeySecret);
  const label = active ? m.providers_replace() : m.providers_reactivate();
  const providerName = PROVIDER_IDENTITY[provider].name;

  return (
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogTrigger asChild>
        <Button variant="outline" size="sm">
          {label}
        </Button>
      </DialogTrigger>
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
            submit={(secret) => replace({ data: { name, secret } })}
            onVerified={() => setOpen(false)}
          />
        ) : null}
      </DialogContent>
    </Dialog>
  );
}

function RevokeKeyButton({
  name,
  profileCount,
}: {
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
    <AlertDialog>
      <AlertDialogTrigger asChild>
        <Button variant="ghost" size="sm" disabled={revoke.isPending}>
          {m.common_remove()}
        </Button>
      </AlertDialogTrigger>
      <AlertDialogContent>
        <AlertDialogHeader>
          <AlertDialogTitle>
            {m.providers_confirm_remove({ name: name })}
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
            onClick={() => revoke.mutate({ data: { name } })}
          >
            {m.common_remove()}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}
