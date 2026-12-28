import {
  catalogEditor,
  catalogUpdate,
  type CatalogDraft,
} from './catalog-update';
import { useState } from 'react';
import { useServerFn } from '@tanstack/react-start';
import {
  type ApplicationId,
  type GatewayCatalogSettings,
  zCatalogRules,
} from '@sezzlee/patina-contracts/admin';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Field,
  FieldGroup,
  FieldLabel,
  FieldLegend,
  FieldSet,
} from '@/components/ui/field';
import { Input } from '@/components/ui/input';
import { Switch } from '@/components/ui/switch';
import { Textarea } from '@/components/ui/textarea';
import { updateGatewayCatalog } from '@/functions/applications.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { m } from '@/paraglide/messages';

const fleetLabels = {
  ready: m.gateway_fleet_ready,
  noWorkers: m.gateway_fleet_empty,
  draining: m.gateway_fleet_draining,
  incompatible: m.gateway_fleet_incompatible,
};

function FleetStatus({
  label,
  status,
}: {
  label: string;
  status: GatewayCatalogSettings['fleet'];
}) {
  return (
    <Badge
      className="whitespace-normal"
      variant={status === 'ready' ? 'secondary' : 'destructive'}
    >
      {label} · {fleetLabels[status]()}
    </Badge>
  );
}

const groups = [
  ['deny', m.gateway_deny],
  ['read', m.applications_gateway_read],
  ['write', m.applications_gateway_write],
] as const;

const limits = [
  ['maxTools', m.gateway_max_tools, 128],
  ['maxBytes', m.gateway_max_bytes, 524288],
  ['maxDiscoveryMs', m.gateway_max_time, 10000],
] as const;

export function GatewayCatalog({
  applicationId,
  catalog,
}: {
  applicationId: ApplicationId;
  catalog: GatewayCatalogSettings;
}) {
  const active = catalog.policy.mode === 'perUser';
  const [draft, setDraft] = useState<CatalogDraft | null>(null);
  const { current, conflict } = catalogEditor(catalog, draft);
  const { perUser, fields } = current;
  function edit(name: string, value: string) {
    setDraft({ ...current, fields: { ...fields, [name]: value } });
  }
  const rules = zCatalogRules.parse(
    current.base.policy.mode === 'perUser' ? current.base.policy.rules : {},
  );
  const change = useAdminChange({
    change: useServerFn(updateGatewayCatalog),
    invalidates: [['applications', applicationId]],
    success: m.gateway_saved(),
    onDone: () => setDraft(null),
  });
  function save(form: FormData) {
    if (conflict || change.isPending) return;
    const update = catalogUpdate(form, perUser, current.base.revision);
    change.mutate({ data: { applicationId, update } });
  }
  return (
    <form
      className="flex flex-col gap-4 border-t pt-4"
      onSubmit={(event) => {
        event.preventDefault();
        save(new FormData(event.currentTarget));
      }}
    >
      <div className="flex flex-wrap items-center gap-2">
        <h3 className="font-medium">{m.gateway_catalog()}</h3>
        <Badge variant="outline">
          {active ? m.gateway_per_user() : m.gateway_static()}
        </Badge>
        <FleetStatus label={m.gateway_fleet_runs()} status={catalog.fleet} />
        <FleetStatus
          label={m.gateway_fleet_workflows()}
          status={catalog.workflowFleet}
        />
      </div>
      <p className="text-sm text-muted-foreground">
        {m.gateway_recent({
          runs: catalog.recentRuns,
          failed: catalog.recentFailed,
          waiting: catalog.recentWaiting,
          attention: catalog.recentAttention,
        })}
      </p>
      <Field orientation="horizontal">
        <Switch
          id="gateway-per-user"
          checked={perUser}
          onCheckedChange={(checked) =>
            setDraft({ ...current, perUser: checked })
          }
          disabled={change.isPending}
        />
        <FieldLabel htmlFor="gateway-per-user">
          {m.gateway_use_per_user()}
        </FieldLabel>
      </Field>
      {perUser && (
        <FieldGroup>
          <p className="text-sm text-muted-foreground">
            {m.gateway_rule_help()}
          </p>
          {groups.map(([key, label]) => (
            <FieldSet key={key}>
              <FieldLegend variant="label">{label()}</FieldLegend>
              <div className="grid gap-3 sm:grid-cols-2">
                {(['exact', 'prefix'] as const).map((kind) => {
                  const name = key + '-' + kind;
                  const values = rules[key].flatMap((rule) =>
                    'exact' in rule
                      ? kind === 'exact'
                        ? [rule.exact]
                        : []
                      : kind === 'prefix'
                        ? [rule.prefix]
                        : [],
                  );
                  return (
                    <Field key={name}>
                      <FieldLabel htmlFor={name}>
                        {kind === 'exact'
                          ? m.gateway_exact()
                          : m.gateway_prefix()}
                      </FieldLabel>
                      <Textarea
                        id={name}
                        name={name}
                        value={fields[name] ?? values.join('\n')}
                        disabled={change.isPending}
                        onChange={(event) => edit(name, event.target.value)}
                        rows={2}
                        spellCheck={false}
                      />
                    </Field>
                  );
                })}
              </div>
            </FieldSet>
          ))}
          <div className="grid gap-3 sm:grid-cols-3">
            {limits.map(([name, label, max]) => (
              <Field key={name}>
                <FieldLabel htmlFor={name}>{label()}</FieldLabel>
                <Input
                  id={name}
                  name={name}
                  type="number"
                  min={1}
                  max={max}
                  required
                  value={fields[name] ?? rules[name] ?? max}
                  disabled={change.isPending}
                  onChange={(event) => edit(name, event.target.value)}
                />
              </Field>
            ))}
          </div>
        </FieldGroup>
      )}
      {conflict && (
        <p role="alert" className="text-sm text-destructive">
          {m.gateway_conflict()}
        </p>
      )}
      {draft && (
        <Button
          type="button"
          className="self-start"
          variant="outline"
          disabled={change.isPending}
          onClick={() => setDraft(null)}
        >
          {m.gateway_reload()}
        </Button>
      )}
      {perUser !== active && (
        <p role="alert" className="text-sm text-destructive">
          {m.gateway_rotation()}
        </p>
      )}
      {(perUser || active) && (
        <Button
          type="submit"
          className="self-start"
          variant={perUser !== active ? 'destructive' : 'default'}
          disabled={change.isPending || conflict}
        >
          {perUser !== active ? m.gateway_switch() : m.common_save()}
        </Button>
      )}
    </form>
  );
}
