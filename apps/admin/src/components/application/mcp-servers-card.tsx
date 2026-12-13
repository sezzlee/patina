import type { ApplicationId } from '@sezzlee/patina-contracts/admin';
import { useServerFn } from '@tanstack/react-start';
import { PlusIcon } from 'lucide-react';
import { useState } from 'react';
import { z } from 'zod';
import { useAppForm } from '@/components/form/form';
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
import { Switch } from '@/components/ui/switch';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import {
  createApplicationMcpServer,
  deleteApplicationMcpServer,
  type listApplicationMcpServers,
  updateApplicationMcpServer,
} from '@/functions/applications.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { newMcpServerSchema } from '@/lib/form-contracts';
import { formatNumber } from '@/lib/format';
import { m } from '@/paraglide/messages';

type McpServer = Awaited<ReturnType<typeof listApplicationMcpServers>>[number];

const queryKey = (applicationId: ApplicationId) => [
  'applications',
  applicationId,
  'mcp-servers',
];

export function McpServersCard({
  applicationId,
  servers,
}: {
  applicationId: ApplicationId;
  servers: readonly McpServer[];
}) {
  return (
    <Card>
      <CardHeader>
        <CardTitle>{m.applications_mcp_title()}</CardTitle>
        <CardDescription>{m.applications_mcp_help()}</CardDescription>
        <CardAction>
          <AddServerDialog applicationId={applicationId} />
        </CardAction>
      </CardHeader>
      <CardContent>
        {servers.length === 0 ? (
          <p className="text-muted-foreground">{m.applications_mcp_empty()}</p>
        ) : (
          <Table aria-label={m.applications_mcp_title()}>
            <TableHeader>
              <TableRow>
                <TableHead>{m.applications_mcp_server()}</TableHead>
                <TableHead>{m.applications_tool_scope()}</TableHead>
                <TableHead>{m.applications_mcp_calls()}</TableHead>
                <TableHead>{m.applications_mcp_write()}</TableHead>
                <TableHead>{m.common_enabled()}</TableHead>
                <TableHead />
              </TableRow>
            </TableHeader>
            <TableBody>
              {servers.map((server) => (
                <ServerRow
                  key={server.id}
                  applicationId={applicationId}
                  server={server}
                />
              ))}
            </TableBody>
          </Table>
        )}
      </CardContent>
    </Card>
  );
}

function ServerRow({
  applicationId,
  server,
}: {
  applicationId: ApplicationId;
  server: McpServer;
}) {
  const change = useAdminChange({
    change: useServerFn(updateApplicationMcpServer),
    invalidates: [queryKey(applicationId)],
  });
  const ceiling =
    server.toolCeiling.mode === 'all'
      ? m.applications_mcp_all()
      : server.toolCeiling.tools.join(', ') || m.applications_no_tools();

  return (
    <TableRow>
      <TableCell className="min-w-44 whitespace-normal">
        <p className="font-medium">{server.name}</p>
        <p className="font-mono text-xs break-all text-muted-foreground">
          {server.url}
        </p>
        <p className="font-mono text-xs break-all text-muted-foreground">
          {server.id}
        </p>
      </TableCell>
      <TableCell className="whitespace-normal wrap-anywhere text-muted-foreground">
        {ceiling}
      </TableCell>
      <TableCell>{formatNumber(server.maxConcurrentCalls)}</TableCell>
      <TableCell>
        <Switch
          aria-label={m.applications_mcp_write_name({ name: server.name })}
          checked={server.allowWrites}
          disabled={change.isPending}
          onCheckedChange={(allowWrites) =>
            change.mutate({
              data: {
                applicationId,
                serverId: server.id,
                update: { allowWrites },
              },
            })
          }
        />
      </TableCell>
      <TableCell>
        <Switch
          aria-label={m.common_enable_name({ name: server.name })}
          checked={server.enabled}
          disabled={change.isPending}
          onCheckedChange={(enabled) =>
            change.mutate({
              data: { applicationId, serverId: server.id, update: { enabled } },
            })
          }
        />
      </TableCell>
      <TableCell>
        <DeleteServerButton applicationId={applicationId} server={server} />
      </TableCell>
    </TableRow>
  );
}

const addServerForm = z.object({
  name: newMcpServerSchema.shape.name,
  url: newMcpServerSchema.shape.url,
  tools: z.string().max(4096),
  maxConcurrentCalls: z.int().gte(1).lte(32),
});

function toolNames(value: string) {
  return value
    .split(/[\s,]+/)
    .map((name) => name.trim())
    .filter((name) => name.length > 0);
}

function AddServerDialog({ applicationId }: { applicationId: ApplicationId }) {
  const [open, setOpen] = useState(false);
  const create = useAdminChange({
    change: useServerFn(createApplicationMcpServer),
    invalidates: [queryKey(applicationId)],
    success: m.applications_mcp_added(),
  });

  const form = useAppForm({
    defaultValues: { name: '', url: '', tools: '', maxConcurrentCalls: 4 },
    validators: { onChange: addServerForm },
    onSubmit: async ({ value, formApi }) => {
      const tools = toolNames(value.tools);
      const outcome = await create.mutateAsync({
        data: {
          applicationId,
          server: {
            name: value.name,
            url: value.url,
            maxConcurrentCalls: value.maxConcurrentCalls,
            toolCeiling:
              tools.length === 0
                ? { mode: 'all' }
                : { mode: 'allowlist', tools },
          },
        },
      });
      if (outcome.kind === 'done') {
        formApi.reset();
        setOpen(false);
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
          {m.applications_mcp_add()}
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
            <DialogTitle>{m.applications_mcp_add()}</DialogTitle>
            <DialogDescription>{m.applications_mcp_public()}</DialogDescription>
          </DialogHeader>
          <FieldGroup>
            <form.AppField name="name">
              {(field) => (
                <field.TextField
                  label={m.common_name()}
                  description={m.applications_mcp_name_help()}
                  mono
                />
              )}
            </form.AppField>
            <form.AppField name="url">
              {(field) => (
                <field.TextField
                  label={m.applications_mcp_address()}
                  invalidMessage={m.validation_https()}
                  placeholder="https://mcp.example.com/mcp"
                  mono
                />
              )}
            </form.AppField>
            <form.AppField name="tools">
              {(field) => (
                <field.TextField
                  label={m.applications_mcp_tools()}
                  description={m.applications_mcp_tools_help()}
                  mono
                />
              )}
            </form.AppField>
            <form.AppField name="maxConcurrentCalls">
              {(field) => (
                <field.NumberField label={m.applications_mcp_limit()} />
              )}
            </form.AppField>
          </FieldGroup>
          <DialogFooter>
            <form.AppForm>
              <form.SubmitButton>{m.applications_mcp_add()}</form.SubmitButton>
            </form.AppForm>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}

function DeleteServerButton({
  applicationId,
  server,
}: {
  applicationId: ApplicationId;
  server: McpServer;
}) {
  const remove = useAdminChange({
    change: useServerFn(deleteApplicationMcpServer),
    invalidates: [queryKey(applicationId)],
    success: m.applications_mcp_deleted({ name: server.name }),
  });

  return (
    <AlertDialog>
      <AlertDialogTrigger asChild>
        <Button variant="ghost" size="sm" disabled={remove.isPending}>
          {m.common_delete()}
        </Button>
      </AlertDialogTrigger>
      <AlertDialogContent>
        <AlertDialogHeader>
          <AlertDialogTitle>
            {m.common_delete_name({ name: server.name })}
          </AlertDialogTitle>
          <AlertDialogDescription>
            {m.applications_mcp_warning()}
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogCancel>{m.common_cancel()}</AlertDialogCancel>
          <AlertDialogAction
            variant="destructive"
            onClick={() =>
              remove.mutate({ data: { applicationId, serverId: server.id } })
            }
          >
            {m.common_delete()}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}
