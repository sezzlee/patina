import { GatewayCatalog } from './gateway-catalog';
import { PageSection } from '@/components/page-section';
import { zEffect, type ApplicationId } from '@sezzlee/patina-contracts/admin';
import { useServerFn } from '@tanstack/react-start';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from '@/components/ui/dialog';
import { Label } from '@/components/ui/label';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Spinner } from '@/components/ui/spinner';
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
  type getApplicationGateway,
  rediscoverApplicationGateway,
  updateApplicationGateway,
  updateApplicationGatewayTool,
} from '@/functions/applications.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { m } from '@/paraglide/messages';

type Gateway = NonNullable<Awaited<ReturnType<typeof getApplicationGateway>>>;
type GatewayTool = Gateway['tools'][number];

const discoveryLabels: Readonly<Record<string, () => string>> = {
  pending: m.applications_gateway_pending,
  succeeded: m.applications_gateway_complete,
  failed: m.common_failed,
};

export function GatewayCard({
  applicationId,
  gateway,
}: {
  applicationId: ApplicationId;
  gateway: Gateway;
}) {
  const invalidates = [['applications', applicationId, 'gateway']];
  const change = useAdminChange({
    change: useServerFn(updateApplicationGateway),
    invalidates,
  });
  const rediscover = useAdminChange({
    change: useServerFn(rediscoverApplicationGateway),
    invalidates,
    success: m.applications_gateway_requested(),
  });
  const { policy, tools, catalog } = gateway;
  const isStatic = catalog.policy.mode === 'static';
  const policyPending = change.isPending || rediscover.isPending;
  const ceiling =
    policy.toolCeiling.mode === 'all'
      ? m.applications_gateway_all()
      : policy.toolCeiling.tools.join(', ') || m.applications_no_tools();

  return (
    <PageSection
      title={m.applications_gateway_title()}
      className="flex flex-col gap-5"
    >
      <dl className="grid gap-4 sm:grid-cols-2">
        <div className="flex items-center gap-2">
          <dt>
            <Label htmlFor="gateway-enabled">
              {m.applications_gateway_enabled()}
            </Label>
          </dt>
          <dd>
            <Switch
              id="gateway-enabled"
              checked={policy.enabled}
              disabled={policyPending}
              onCheckedChange={(enabled) =>
                change.mutate({
                  data: { applicationId, update: { enabled } },
                })
              }
            />
          </dd>
        </div>
        {isStatic && (
          <>
            <div className="flex items-center gap-2">
              <dt>
                <Label htmlFor="gateway-enable-new">
                  {m.applications_gateway_automatic()}
                </Label>
              </dt>
              <dd>
                <Switch
                  id="gateway-enable-new"
                  checked={policy.enableNewTools}
                  disabled={policyPending}
                  onCheckedChange={(enableNewTools) =>
                    change.mutate({
                      data: { applicationId, update: { enableNewTools } },
                    })
                  }
                />
              </dd>
            </div>
            <div className="flex flex-wrap items-center gap-2">
              <dt>{m.applications_gateway_status()}</dt>
              <dd>
                <Badge
                  variant={
                    policy.discoveryState === 'failed'
                      ? 'destructive'
                      : 'secondary'
                  }
                >
                  {discoveryLabels[policy.discoveryState]?.() ??
                    m.common_unknown()}
                </Badge>
              </dd>
              <dd>
                <Button
                  type="button"
                  size="sm"
                  variant="outline"
                  disabled={policyPending}
                  onClick={() => rediscover.mutate({ data: { applicationId } })}
                >
                  {rediscover.isPending && <Spinner data-icon="inline-start" />}
                  {m.applications_gateway_rediscover()}
                </Button>
              </dd>
            </div>
          </>
        )}
        <div className="flex flex-col gap-1">
          <dt>{m.applications_tool_scope()}</dt>
          <dd className="wrap-anywhere text-muted-foreground">{ceiling}</dd>
        </div>
      </dl>
      <GatewayCatalog
        key={catalog.revision}
        applicationId={applicationId}
        catalog={catalog}
      />
      {isStatic && policy.discoveryState === 'pending' && (
        <p className="text-muted-foreground">
          {m.applications_gateway_scheduled()}
        </p>
      )}

      {!isStatic ? null : tools.length === 0 ? (
        <p className="text-muted-foreground">
          {m.applications_gateway_empty()}
        </p>
      ) : (
        <Table aria-label={m.applications_gateway_tools()}>
          <TableHeader>
            <TableRow>
              <TableHead>{m.applications_gateway_tool()}</TableHead>
              <TableHead>{m.applications_gateway_hint()}</TableHead>
              <TableHead>{m.applications_gateway_effect()}</TableHead>
              <TableHead>{m.applications_gateway_override()}</TableHead>
              <TableHead>{m.common_enabled()}</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {tools.map((tool) => (
              <GatewayToolRow
                key={tool.id}
                applicationId={applicationId}
                tool={tool}
              />
            ))}
          </TableBody>
        </Table>
      )}
    </PageSection>
  );
}

function GatewayToolRow({
  applicationId,
  tool,
}: {
  applicationId: ApplicationId;
  tool: GatewayTool;
}) {
  const change = useAdminChange({
    change: useServerFn(updateApplicationGatewayTool),
    invalidates: [['applications', applicationId, 'gateway']],
  });
  const hint = tool.definition.readOnly ? 'read' : 'write';
  const effect = tool.effectOverride ?? hint;

  return (
    <TableRow>
      <TableCell className="min-w-44 whitespace-normal">
        <div className="flex flex-wrap items-center gap-2">
          <Dialog>
            <DialogTrigger asChild>
              <Button
                variant="link"
                className="h-auto min-w-0 px-0 text-left font-mono break-all whitespace-normal"
              >
                {tool.originalName}
              </Button>
            </DialogTrigger>
            <DialogContent className="sm:max-w-2xl">
              <DialogHeader>
                <DialogTitle className="font-mono break-all">
                  {tool.originalName}
                </DialogTitle>
                <DialogDescription className="whitespace-pre-wrap wrap-anywhere">
                  {tool.definition.description ||
                    m.applications_gateway_no_description()}
                </DialogDescription>
              </DialogHeader>
              <div className="min-w-0">
                <p className="mb-2 text-sm font-medium">
                  {m.applications_gateway_input()}
                </p>
                <pre className="overflow-auto rounded-md bg-muted p-3 text-xs">
                  {JSON.stringify(tool.definition.inputSchema, null, 2)}
                </pre>
              </div>
            </DialogContent>
          </Dialog>
          {!tool.present && (
            <Badge variant="outline">{m.applications_gateway_missing()}</Badge>
          )}
        </div>
        {tool.definition.description && (
          <p className="max-w-xs truncate text-muted-foreground">
            {tool.definition.description}
          </p>
        )}
      </TableCell>
      <TableCell>
        <Badge variant="outline">
          {hint === 'read'
            ? m.applications_gateway_read()
            : m.applications_gateway_write()}
        </Badge>
      </TableCell>
      <TableCell className="whitespace-normal">
        <Badge variant="secondary">
          {effect === 'read'
            ? m.applications_gateway_read()
            : m.applications_gateway_write()}
        </Badge>
        {effect === 'write' && (
          <p className="mt-1 text-xs text-muted-foreground">
            {m.applications_gateway_approval()}
          </p>
        )}
      </TableCell>
      <TableCell>
        <Select
          value={tool.effectOverride ?? 'gateway'}
          disabled={change.isPending}
          onValueChange={(value) => {
            const effectOverride =
              value === 'gateway' ? null : zEffect.parse(value);
            change.mutate({
              data: {
                applicationId,
                toolId: tool.id,
                update: { effectOverride },
              },
            });
          }}
        >
          <SelectTrigger
            aria-label={m.applications_gateway_effect_name({
              name: tool.originalName,
            })}
          >
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value="gateway">
              {m.applications_gateway_follow()}
            </SelectItem>
            <SelectItem value="read">
              {m.applications_gateway_read()}
            </SelectItem>
            <SelectItem value="write">
              {m.applications_gateway_write()}
            </SelectItem>
          </SelectContent>
        </Select>
      </TableCell>
      <TableCell>
        <Switch
          aria-label={m.common_enable_name({ name: tool.originalName })}
          checked={tool.enabled}
          disabled={change.isPending}
          onCheckedChange={(enabled) =>
            change.mutate({
              data: { applicationId, toolId: tool.id, update: { enabled } },
            })
          }
        />
      </TableCell>
    </TableRow>
  );
}
