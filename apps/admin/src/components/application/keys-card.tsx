import {
  type ApiKey,
  type ApplicationDetail,
} from '@sezzlee/patina-contracts/admin';
import { createApiKeyRequestSchema } from '@/lib/form-contracts';
import { useServerFn } from '@tanstack/react-start';
import { CircleAlertIcon, PlusIcon } from 'lucide-react';
import { useState } from 'react';
import { useAppForm } from '@/components/form/form';
import { SecretDialog, type RevealedSecret } from '@/components/secret-dialog';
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
  AlertDialogTrigger,
} from '@/components/ui/alert-dialog';
import { Button } from '@/components/ui/button';
import {
  Card,
  CardAction,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from '@/components/ui/dialog';
import { FieldGroup } from '@/components/ui/field';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { issueApiKey, revokeApiKey } from '@/functions/applications.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { formatNumber, formatTimestamp } from '@/lib/format';
import { m } from '@/paraglide/messages';

export function KeysCard({
  application,
}: {
  application: Pick<ApplicationDetail, 'id' | 'apiKeys'>;
}) {
  const [revealed, setRevealed] = useState<RevealedSecret>();
  const [showRevoked, setShowRevoked] = useState(false);

  const active = application.apiKeys.filter((key) => key.revokedAt === null);
  const revoked = application.apiKeys.filter((key) => key.revokedAt !== null);

  return (
    <Card>
      <CardHeader>
        <CardTitle>{m.applications_keys_title()}</CardTitle>
        <CardDescription>{m.applications_keys_help()}</CardDescription>
        <CardAction>
          <IssueKeyDialog application={application} onIssued={setRevealed} />
        </CardAction>
      </CardHeader>
      <CardContent className="flex flex-col gap-4">
        {active.length === 0 ? (
          <Alert variant="destructive">
            <CircleAlertIcon />
            <AlertTitle>{m.applications_keys_empty()}</AlertTitle>
            <AlertDescription>
              {m.applications_keys_empty_help()}
            </AlertDescription>
          </Alert>
        ) : (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>{m.applications_keys_label()}</TableHead>
                <TableHead>{m.common_created()}</TableHead>
                <TableHead />
              </TableRow>
            </TableHeader>
            <TableBody>
              {active.map((apiKey) => (
                <TableRow key={apiKey.id}>
                  <TableCell className="font-medium">{apiKey.label}</TableCell>
                  <TableCell className="text-muted-foreground">
                    {formatTimestamp(apiKey.createdAt)}
                  </TableCell>
                  <TableCell className="text-right">
                    <RevokeKeyButton
                      applicationId={application.id}
                      apiKey={apiKey}
                      isLast={active.length === 1}
                    />
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        )}
        {revoked.length === 0 ? null : (
          <div className="flex flex-col items-start gap-2">
            <Button
              variant="link"
              size="sm"
              className="px-0"
              onClick={() => setShowRevoked((shown) => !shown)}
            >
              {showRevoked
                ? m.applications_keys_hide_revoked()
                : m.applications_keys_show_revoked({
                    count: formatNumber(revoked.length),
                  })}
            </Button>
            {showRevoked ? (
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>{m.applications_keys_label()}</TableHead>
                    <TableHead>{m.common_created()}</TableHead>
                    <TableHead>{m.applications_keys_revoked_on()}</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody className="text-muted-foreground">
                  {revoked.map((apiKey) => (
                    <TableRow key={apiKey.id}>
                      <TableCell>{apiKey.label}</TableCell>
                      <TableCell>{formatTimestamp(apiKey.createdAt)}</TableCell>
                      <TableCell>
                        {apiKey.revokedAt === null
                          ? null
                          : formatTimestamp(apiKey.revokedAt)}
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            ) : null}
          </div>
        )}
      </CardContent>
      <SecretDialog
        revealed={revealed}
        onClose={() => setRevealed(undefined)}
      />
    </Card>
  );
}

function IssueKeyDialog({
  application,
  onIssued,
}: {
  application: Pick<ApplicationDetail, 'id'>;
  onIssued: (revealed: RevealedSecret) => void;
}) {
  const [open, setOpen] = useState(false);
  const issue = useAdminChange({
    change: useServerFn(issueApiKey),
    invalidates: [['applications', application.id]],
  });

  const form = useAppForm({
    defaultValues: { label: '' },
    validators: { onChange: createApiKeyRequestSchema },
    onSubmit: async ({ value, formApi }) => {
      const outcome = await issue.mutateAsync({
        data: { applicationId: application.id, label: value.label },
      });
      if (outcome.kind === 'done') {
        const { apiKey, secret } = outcome.value;
        formApi.reset();
        setOpen(false);
        onIssued({
          title: m.applications_keys_created(),
          label: apiKey.label,
          secret,
        });
      }
    },
  });

  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        setOpen(next);
        if (!next) form.reset();
      }}
    >
      <DialogTrigger asChild>
        <Button size="sm">
          <PlusIcon data-icon="inline-start" />
          {m.applications_keys_create()}
        </Button>
      </DialogTrigger>
      <DialogContent>
        <form
          className="flex flex-col gap-6"
          onSubmit={(event) => {
            event.preventDefault();
            void form.handleSubmit();
          }}
        >
          <DialogHeader>
            <DialogTitle>{m.applications_keys_create()}</DialogTitle>
            <DialogDescription>{m.applications_keys_once()}</DialogDescription>
          </DialogHeader>
          <FieldGroup>
            <form.AppField name="label">
              {(field) => (
                <field.TextField
                  label={m.applications_keys_label()}
                  placeholder="sezzlee-production"
                  description={m.applications_keys_label_help()}
                />
              )}
            </form.AppField>
          </FieldGroup>
          <DialogFooter>
            <form.AppForm>
              <form.SubmitButton>
                {m.applications_keys_create()}
              </form.SubmitButton>
            </form.AppForm>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}

function RevokeKeyButton({
  applicationId,
  apiKey,
  isLast,
}: {
  applicationId: ApplicationDetail['id'];
  apiKey: ApiKey;
  isLast: boolean;
}) {
  const revoke = useAdminChange({
    change: useServerFn(revokeApiKey),
    invalidates: [['applications', applicationId]],
    success: m.applications_keys_revoked({ name: apiKey.label }),
  });

  return (
    <AlertDialog>
      <AlertDialogTrigger asChild>
        <Button variant="ghost" size="sm" disabled={revoke.isPending}>
          {m.applications_keys_revoke()}
        </Button>
      </AlertDialogTrigger>
      <AlertDialogContent>
        <AlertDialogHeader>
          <AlertDialogTitle>
            {m.applications_keys_confirm({ name: apiKey.label })}
          </AlertDialogTitle>
          <AlertDialogDescription>
            {m.applications_keys_warning()}
            {isLast ? ` ${m.applications_keys_last()}` : null}
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogCancel>{m.common_cancel()}</AlertDialogCancel>
          <AlertDialogAction
            variant="destructive"
            onClick={() =>
              revoke.mutate({
                data: { applicationId, apiKeyId: apiKey.id },
              })
            }
          >
            {m.applications_keys_revoke()}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}
