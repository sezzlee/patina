import type { ApplicationId } from '@sezzlee/patina-contracts/admin';
import { useServerFn } from '@tanstack/react-start';
import {
  AlertTriangleIcon,
  LockIcon,
  PlusIcon,
  Trash2Icon,
} from 'lucide-react';
import { useState } from 'react';
import { Alert, AlertDescription } from '@/components/ui/alert';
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
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { Spinner } from '@/components/ui/spinner';
import {
  deleteApplicationMcpServerSecretHeaders,
  putApplicationMcpServerSecretHeaders,
} from '@/functions/applications.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { putMcpSecretHeadersSchema } from '@/lib/form-contracts';
import { m } from '@/paraglide/messages';
import {
  headerInputs,
  mcpServersQueryKey,
  newHeaderRowDraft,
  type HeaderRowDraft,
  type McpServer,
} from './mcp-server-types';

const MAX_HEADERS = 16;

export function McpServerSecretHeadersDialog({
  applicationId,
  server,
}: {
  applicationId: ApplicationId;
  server: McpServer;
}) {
  const [open, setOpen] = useState(false);
  const [rows, setRows] = useState<HeaderRowDraft[]>([newHeaderRowDraft()]);

  const save = useAdminChange({
    change: useServerFn(putApplicationMcpServerSecretHeaders),
    invalidates: [mcpServersQueryKey(applicationId)],
    success: m.applications_mcp_headers_saved(),
    onDone: () => {
      setRows([newHeaderRowDraft()]);
      setOpen(false);
    },
  });

  const remove = useAdminChange({
    change: useServerFn(deleteApplicationMcpServerSecretHeaders),
    invalidates: [mcpServersQueryKey(applicationId)],
    success: m.applications_mcp_headers_removed(),
    onDone: () => {
      setRows([newHeaderRowDraft()]);
      setOpen(false);
    },
  });

  const onlySecretMode =
    server.authModes.length === 1 &&
    server.authModes[0] === 'application_secret';

  const parsed = putMcpSecretHeadersSchema.safeParse({
    headers: headerInputs(rows),
  });

  const handleSubmit = (event: React.FormEvent) => {
    event.preventDefault();
    if (!parsed.success) return;
    save.mutate({
      data: {
        applicationId,
        serverId: server.id,
        body: parsed.data,
      },
    });
  };

  const resetForm = () => {
    setRows(
      server.secretHeaderNames.length > 0
        ? server.secretHeaderNames.map((name) => newHeaderRowDraft(name, ''))
        : [newHeaderRowDraft()],
    );
  };

  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        setOpen(next);
        if (next) {
          resetForm();
        } else {
          setRows([newHeaderRowDraft()]);
        }
      }}
    >
      <DialogTrigger asChild>
        <Button
          size="sm"
          variant={server.secretHeadersConfigured ? 'secondary' : 'outline'}
        >
          <LockIcon data-icon="inline-start" />
          {m.applications_mcp_headers_button()}
        </Button>
      </DialogTrigger>
      <DialogContent className="max-h-[90vh] overflow-y-auto sm:max-w-xl">
        <DialogHeader>
          <DialogTitle>
            {m.applications_mcp_headers_title({ name: server.name })}
          </DialogTitle>
          <DialogDescription>
            {m.applications_mcp_headers_help()}
          </DialogDescription>
        </DialogHeader>

        {server.allowWrites && (
          <Alert>
            <AlertTriangleIcon className="size-4" />
            <AlertDescription>
              {m.applications_mcp_writes_shared_secret_warning()}
            </AlertDescription>
          </Alert>
        )}

        <div className="rounded-md border p-3 text-sm">
          <p className="text-xs font-medium text-muted-foreground">
            {m.applications_mcp_headers_configured()}
          </p>
          {server.secretHeadersConfigured ? (
            <div className="mt-2 flex flex-wrap gap-1.5">
              {server.secretHeaderNames.map((name) => (
                <Badge
                  key={name}
                  variant="secondary"
                  className="font-mono text-xs"
                >
                  {name}
                </Badge>
              ))}
            </div>
          ) : (
            <p className="mt-1 text-xs text-muted-foreground">
              {m.applications_mcp_headers_none()}
            </p>
          )}
        </div>

        <form onSubmit={handleSubmit} className="flex flex-col gap-4">
          <div className="flex flex-col gap-2">
            <p className="text-xs text-muted-foreground">
              {m.applications_mcp_headers_replace_help()}
            </p>
            {rows.map((row, index) => (
              <div
                key={row.id}
                className="grid gap-2 sm:grid-cols-[1fr_1.4fr_auto]"
              >
                <div>
                  <Label
                    htmlFor={`secret-header-name-${row.id}`}
                    className={index === 0 ? 'mb-1 block text-xs' : 'sr-only'}
                  >
                    {m.applications_mcp_headers_name()}
                  </Label>
                  <Input
                    id={`secret-header-name-${row.id}`}
                    value={row.name}
                    placeholder="Authorization"
                    className="font-mono text-xs"
                    onChange={(event) =>
                      setRows((current) =>
                        current.map((item) =>
                          item.id === row.id
                            ? { ...item, name: event.target.value }
                            : item,
                        ),
                      )
                    }
                  />
                </div>
                <div>
                  <Label
                    htmlFor={`secret-header-value-${row.id}`}
                    className={index === 0 ? 'mb-1 block text-xs' : 'sr-only'}
                  >
                    {m.applications_mcp_headers_value()}
                  </Label>
                  <Input
                    id={`secret-header-value-${row.id}`}
                    type="password"
                    autoComplete="off"
                    value={row.value}
                    placeholder="Bearer …"
                    className="font-mono text-xs"
                    onChange={(event) =>
                      setRows((current) =>
                        current.map((item) =>
                          item.id === row.id
                            ? { ...item, value: event.target.value }
                            : item,
                        ),
                      )
                    }
                  />
                </div>
                <div className={index === 0 ? 'self-end' : ''}>
                  <Button
                    type="button"
                    size="icon-sm"
                    variant="ghost"
                    aria-label={m.common_remove()}
                    disabled={rows.length === 1}
                    onClick={() =>
                      setRows((current) =>
                        current.filter((item) => item.id !== row.id),
                      )
                    }
                  >
                    <Trash2Icon className="size-4" />
                  </Button>
                </div>
              </div>
            ))}
            {rows.length < MAX_HEADERS && (
              <div>
                <Button
                  type="button"
                  size="sm"
                  variant="outline"
                  onClick={() =>
                    setRows((current) => [...current, newHeaderRowDraft()])
                  }
                >
                  <PlusIcon data-icon="inline-start" />
                  {m.applications_mcp_headers_add_row()}
                </Button>
              </div>
            )}
          </div>

          {onlySecretMode && server.secretHeadersConfigured && (
            <p className="text-xs text-muted-foreground">
              {m.applications_mcp_headers_only_mode_note()}
            </p>
          )}

          <DialogFooter className="flex-wrap justify-between gap-2 sm:justify-between">
            {server.secretHeadersConfigured ? (
              <AlertDialog>
                <AlertDialogTrigger asChild>
                  <Button
                    type="button"
                    variant="destructive"
                    size="sm"
                    disabled={
                      remove.isPending || save.isPending || onlySecretMode
                    }
                  >
                    <Trash2Icon data-icon="inline-start" />
                    {m.applications_mcp_headers_remove()}
                  </Button>
                </AlertDialogTrigger>
                <AlertDialogContent>
                  <AlertDialogHeader>
                    <AlertDialogTitle>
                      {m.applications_mcp_headers_remove()}
                    </AlertDialogTitle>
                    <AlertDialogDescription>
                      {m.applications_mcp_headers_remove_warning()}
                    </AlertDialogDescription>
                  </AlertDialogHeader>
                  <AlertDialogFooter>
                    <AlertDialogCancel>{m.common_cancel()}</AlertDialogCancel>
                    <AlertDialogAction
                      variant="destructive"
                      onClick={() =>
                        remove.mutate({
                          data: { applicationId, serverId: server.id },
                        })
                      }
                    >
                      {m.applications_mcp_headers_remove()}
                    </AlertDialogAction>
                  </AlertDialogFooter>
                </AlertDialogContent>
              </AlertDialog>
            ) : (
              <span />
            )}

            <Button
              type="submit"
              disabled={save.isPending || remove.isPending || !parsed.success}
            >
              {save.isPending && <Spinner data-icon="inline-start" />}
              {m.applications_mcp_headers_save()}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
