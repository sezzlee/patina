import type { ApplicationId } from '@sezzlee/patina-contracts/admin';
import { useServerFn } from '@tanstack/react-start';
import { PlusIcon, Trash2Icon } from 'lucide-react';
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
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import {
  addApplicationMcpOAuthReturnUri,
  deleteApplicationMcpOAuthReturnUri,
} from '@/functions/applications.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { formatTimestamp } from '@/lib/format';
import { newMcpReturnUriSchema } from '@/lib/form-contracts';
import { m } from '@/paraglide/messages';
import { mcpReturnUrisQueryKey, type McpReturnUri } from './mcp-server-types';

export function McpOAuthReturnUris({
  applicationId,
  returnUris,
}: {
  applicationId: ApplicationId;
  returnUris: readonly McpReturnUri[];
}) {
  const [uri, setUri] = useState('');
  const [uriError, setUriError] = useState<string | null>(null);

  const add = useAdminChange({
    change: useServerFn(addApplicationMcpOAuthReturnUri),
    invalidates: [mcpReturnUrisQueryKey(applicationId)],
    success: m.applications_mcp_return_uris_added(),
    onDone: () => {
      setUri('');
      setUriError(null);
    },
  });

  const remove = useAdminChange({
    change: useServerFn(deleteApplicationMcpOAuthReturnUri),
    invalidates: [mcpReturnUrisQueryKey(applicationId)],
    success: m.applications_mcp_return_uris_deleted(),
  });

  const handleAdd = (event: React.FormEvent) => {
    event.preventDefault();
    const parsed = newMcpReturnUriSchema.safeParse({ uri: uri.trim() });
    if (!parsed.success) {
      setUriError(m.validation_https());
      return;
    }
    setUriError(null);
    add.mutate({ data: { applicationId, body: parsed.data } });
  };

  return (
    <div className="mt-8 flex flex-col gap-4 border-t pt-6">
      <div>
        <h3 className="text-sm font-medium">
          {m.applications_mcp_return_uris_title()}
        </h3>
        <p className="text-sm text-muted-foreground">
          {m.applications_mcp_return_uris_help()}
        </p>
      </div>

      <form
        onSubmit={handleAdd}
        className="flex flex-col gap-2 sm:flex-row sm:items-start"
      >
        <div className="flex-1">
          <Label htmlFor="mcp-return-uri-input" className="sr-only">
            {m.applications_mcp_return_uris_title()}
          </Label>
          <Input
            id="mcp-return-uri-input"
            type="url"
            value={uri}
            onChange={(event) => {
              setUri(event.target.value);
              if (uriError !== null) setUriError(null);
            }}
            placeholder="https://app.example.com/oauth/complete"
            className="font-mono"
            aria-invalid={uriError !== null}
          />
          {uriError !== null && (
            <p className="mt-1 text-xs text-destructive">{uriError}</p>
          )}
        </div>
        <Button type="submit" size="sm" disabled={add.isPending}>
          <PlusIcon data-icon="inline-start" />
          {m.applications_mcp_return_uris_add()}
        </Button>
      </form>

      {returnUris.length === 0 ? (
        <p className="text-sm text-muted-foreground">
          {m.applications_mcp_return_uris_empty()}
        </p>
      ) : (
        <Table aria-label={m.applications_mcp_return_uris_title()}>
          <TableHeader>
            <TableRow>
              <TableHead>{m.applications_mcp_address()}</TableHead>
              <TableHead>{m.common_created()}</TableHead>
              <TableHead />
            </TableRow>
          </TableHeader>
          <TableBody>
            {returnUris.map((item) => (
              <TableRow key={item.id}>
                <TableCell className="font-mono text-xs break-all whitespace-normal">
                  {item.uri}
                </TableCell>
                <TableCell className="text-xs text-muted-foreground">
                  {formatTimestamp(item.createdAt)}
                </TableCell>
                <TableCell className="text-right">
                  <AlertDialog>
                    <AlertDialogTrigger asChild>
                      <Button
                        size="icon-sm"
                        variant="ghost"
                        aria-label={m.common_remove()}
                        disabled={remove.isPending}
                      >
                        <Trash2Icon className="size-4" />
                      </Button>
                    </AlertDialogTrigger>
                    <AlertDialogContent>
                      <AlertDialogHeader>
                        <AlertDialogTitle>{m.common_remove()}</AlertDialogTitle>
                        <AlertDialogDescription>
                          {m.applications_mcp_return_uris_delete_warning()}
                        </AlertDialogDescription>
                      </AlertDialogHeader>
                      <AlertDialogFooter>
                        <AlertDialogCancel>
                          {m.common_cancel()}
                        </AlertDialogCancel>
                        <AlertDialogAction
                          variant="destructive"
                          onClick={() =>
                            remove.mutate({
                              data: { applicationId, returnUriId: item.id },
                            })
                          }
                        >
                          {m.common_remove()}
                        </AlertDialogAction>
                      </AlertDialogFooter>
                    </AlertDialogContent>
                  </AlertDialog>
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      )}
    </div>
  );
}
