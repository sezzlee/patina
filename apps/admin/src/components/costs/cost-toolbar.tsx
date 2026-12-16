import { m } from '@/paraglide/messages';
import {
  costProviderSchema,
  type Application,
  type CostReportQuery,
} from '@sezzlee/patina-contracts/admin';
import { useId, useMemo, useState } from 'react';
import { CalendarIcon, ChevronDownIcon, XIcon } from 'lucide-react';
import { costReportQuerySchema } from '@/lib/form-contracts';
import { Combobox, type ComboboxOption } from '@/components/combobox';
import { ProviderLogo } from '@/components/providers/provider-logo';
import { Button } from '@/components/ui/button';
import { Badge } from '@/components/ui/badge';
import { FieldError } from '@/components/ui/field';
import {
  Collapsible,
  CollapsibleTrigger,
  CollapsibleContent,
} from '@/components/ui/collapsible';
import { CostInput, formText } from './money-fields';
import { buildUtcPresets, matchingPresetId } from './cost-ranges';
import { providerLabels } from './cost-breakdown';
import type { CredentialOption } from './filter-options';
import {
  Popover,
  PopoverContent,
  PopoverTrigger,
} from '@/components/ui/popover';
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group';

const ALL = '__all__';

export function CostToolbar({
  filter,
  applications,
  profiles,
  models,
  credentials,
  tenants,
  features,
  services,
  onUpdate,
}: {
  filter: CostReportQuery;
  applications: Application[];
  profiles: ReadonlyMap<string, string>;
  models: string[];
  credentials: CredentialOption[];
  tenants: string[];
  features: string[];
  services: string[];
  onUpdate: (patch: Partial<CostReportQuery>) => void;
}) {
  const presets = useMemo(() => buildUtcPresets(), []);
  const activePreset = matchingPresetId(filter.from, filter.to, presets);
  const [dateOpen, setDateOpen] = useState(false);
  const [invalidRange, setInvalidRange] = useState(false);
  const providerSelectId = useId();

  const appOptions: ComboboxOption[] = useMemo(
    () =>
      applications.map(({ id, name }) => ({
        value: id,
        label: name,
      })),
    [applications],
  );
  const modelOptions: ComboboxOption[] = useMemo(
    () => models.map((model) => ({ value: model, label: model, mono: true })),
    [models],
  );
  const credentialOptions: ComboboxOption[] = useMemo(
    () =>
      credentials.map((credential) => ({
        value: credential.id,
        label: credential.label,
        description:
          credential.kind === 'subscription'
            ? m.common_subscription()
            : credential.kind === 'api_key'
              ? m.common_api_key()
              : undefined,
      })),
    [credentials],
  );
  const tenantOptions: ComboboxOption[] = useMemo(
    () =>
      tenants.map((tenant) => ({ value: tenant, label: tenant, mono: true })),
    [tenants],
  );
  const featureOptions: ComboboxOption[] = useMemo(
    () =>
      features.map((feature) => ({
        value: feature,
        label: feature,
        mono: true,
      })),
    [features],
  );
  const serviceOptions: ComboboxOption[] = useMemo(
    () =>
      services.map((service) => ({
        value: service,
        label: service,
        mono: true,
      })),
    [services],
  );

  const activeDimensionCount = [
    filter.applicationId,
    filter.profileId,
    filter.provider,
    filter.model,
    filter.credentialId,
    filter.tenantId,
    filter.feature,
    filter.service,
  ].filter((value) => value !== undefined).length;

  return (
    <div className="flex flex-col gap-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex min-w-0 flex-wrap items-center gap-2">
          <ToggleGroup
            type="single"
            variant="outline"
            size="sm"
            spacing={0}
            value={activePreset ?? ''}
            onValueChange={(value) => {
              const preset = presets.find((item) => item.id === value);
              if (preset !== undefined) {
                onUpdate({
                  from: preset.from,
                  to: preset.to,
                  period: preset.period,
                });
              }
            }}
            aria-label={m.costs_presets()}
            className="max-w-full flex-wrap"
          >
            {presets.map((preset) => (
              <ToggleGroupItem key={preset.id} value={preset.id}>
                {preset.label}
              </ToggleGroupItem>
            ))}
          </ToggleGroup>

          <Popover open={dateOpen} onOpenChange={setDateOpen}>
            <PopoverTrigger asChild>
              <Button
                type="button"
                variant={activePreset === undefined ? 'default' : 'outline'}
                size="sm"
                className="h-7 gap-1.5 font-mono-literal text-xs tabular-nums"
              >
                <CalendarIcon data-icon="inline-start" />
                {filter.from} – {filter.to}
              </Button>
            </PopoverTrigger>
            <PopoverContent align="start" className="w-80">
              <form
                key={`${filter.from}/${filter.to}`}
                className="flex flex-col gap-3"
                onSubmit={(event) => {
                  event.preventDefault();
                  const form = new FormData(event.currentTarget);
                  const parsed = costReportQuerySchema.safeParse({
                    ...filter,
                    from: formText(form, 'from'),
                    to: formText(form, 'to'),
                  });
                  setInvalidRange(!parsed.success);
                  if (parsed.success) {
                    onUpdate({ from: parsed.data.from, to: parsed.data.to });
                    setDateOpen(false);
                  }
                }}
              >
                <div className="grid grid-cols-2 gap-2.5">
                  <CostInput
                    label={m.costs_start()}
                    name="from"
                    type="date"
                    defaultValue={filter.from}
                    required
                  />
                  <CostInput
                    label={m.costs_end()}
                    name="to"
                    type="date"
                    defaultValue={filter.to}
                    required
                  />
                </div>
                {invalidRange ? (
                  <FieldError>{m.costs_invalid_dates()}</FieldError>
                ) : null}
                <Button type="submit" size="sm">
                  {m.costs_apply()}
                </Button>
              </form>
            </PopoverContent>
          </Popover>
        </div>

        <div className="flex items-center gap-2">
          <ToggleGroup
            type="single"
            variant="outline"
            size="sm"
            spacing={0}
            value={filter.period}
            onValueChange={(value) => {
              if (value === 'day' || value === 'month') {
                onUpdate({ period: value });
              }
            }}
            aria-label={m.costs_interval()}
          >
            <ToggleGroupItem value="day">{m.costs_daily()}</ToggleGroupItem>
            <ToggleGroupItem value="month">{m.costs_monthly()}</ToggleGroupItem>
          </ToggleGroup>

          {activeDimensionCount > 0 ? (
            <Button
              type="button"
              variant="ghost"
              size="sm"
              className="h-7 gap-1 px-2 text-xs text-muted-foreground"
              onClick={() =>
                onUpdate({
                  applicationId: undefined,
                  profileId: undefined,
                  provider: undefined,
                  model: undefined,
                  credentialId: undefined,
                  tenantId: undefined,
                  feature: undefined,
                  service: undefined,
                })
              }
            >
              <XIcon data-icon="inline-start" />
              {m.costs_clear({ count: activeDimensionCount })}
            </Button>
          ) : null}
        </div>
      </div>

      <div className="grid gap-2 sm:grid-cols-2 lg:grid-cols-4">
        <Combobox
          ariaLabel={m.runs_application_filter()}
          value={filter.applicationId ?? ''}
          onValueChange={(value) =>
            onUpdate({
              applicationId:
                value === ''
                  ? undefined
                  : applications.find(({ id }) => id === value)?.id,
            })
          }
          options={appOptions}
          placeholder={m.common_application()}
          searchPlaceholder={m.common_search_apps()}
          clearLabel={m.common_all_apps()}
        />

        <Combobox
          ariaLabel={m.costs_profile()}
          value={filter.profileId ?? ''}
          onValueChange={(value) => onUpdate({ profileId: value || undefined })}
          options={Array.from(profiles, ([value, label]) => ({
            value,
            label,
            keywords: [value],
          }))}
          placeholder={m.costs_profile()}
          searchPlaceholder={m.costs_search_profiles()}
          clearLabel={m.costs_all_profiles()}
        />
        <Combobox
          ariaLabel={m.costs_model_filter()}
          value={filter.model ?? ''}
          onValueChange={(value) =>
            onUpdate({ model: value === '' ? undefined : value })
          }
          options={modelOptions}
          placeholder={m.common_model()}
          searchPlaceholder={m.common_search_models()}
          clearLabel={m.common_all_models()}
          allowCustom
          mono
        />

        <Combobox
          ariaLabel={m.costs_connection_filter()}
          value={filter.credentialId ?? ''}
          onValueChange={(value) =>
            onUpdate({ credentialId: value === '' ? undefined : value })
          }
          options={credentialOptions}
          placeholder={m.common_connection()}
          searchPlaceholder={m.common_search_connections()}
          clearLabel={m.common_all_connections()}
        />
      </div>
      <Collapsible>
        <div className="flex flex-wrap items-center gap-2">
          <CollapsibleTrigger asChild>
            <Button size="sm" variant="ghost">
              {m.costs_more_filters()}
              <ChevronDownIcon data-icon="inline-end" />
            </Button>
          </CollapsibleTrigger>
          {filter.provider === undefined ? null : (
            <FilterChip
              label={m.costs_provider_label({
                name: providerLabels[filter.provider],
              })}
              onRemove={() => onUpdate({ provider: undefined })}
            />
          )}
          {filter.feature === undefined ? null : (
            <FilterChip
              label={m.costs_feature_label({ name: filter.feature })}
              onRemove={() => onUpdate({ feature: undefined })}
            />
          )}
          {filter.tenantId === undefined ? null : (
            <FilterChip
              label={m.costs_tenant_label({ name: filter.tenantId })}
              onRemove={() => onUpdate({ tenantId: undefined })}
            />
          )}
          {filter.service === undefined ? null : (
            <FilterChip
              label={m.costs_service_label({ name: filter.service })}
              onRemove={() => onUpdate({ service: undefined })}
            />
          )}
        </div>
        <CollapsibleContent className="grid gap-2 pt-2 sm:grid-cols-2 lg:grid-cols-4">
          <Select
            value={filter.provider ?? ALL}
            onValueChange={(value) => {
              const parsed = costProviderSchema.safeParse(value);
              onUpdate({
                provider: parsed.success ? parsed.data : undefined,
              });
            }}
          >
            <SelectTrigger
              id={providerSelectId}
              aria-label={m.costs_provider_filter()}
              className="h-8 w-full text-xs"
            >
              <SelectValue placeholder={m.common_provider()} />
            </SelectTrigger>
            <SelectContent>
              <SelectGroup>
                <SelectItem value={ALL}>{m.common_all_providers()}</SelectItem>
                {costProviderSchema.options.map((provider) => (
                  <SelectItem key={provider} value={provider}>
                    <span className="inline-flex items-center gap-2">
                      <ProviderLogo provider={provider} className="size-3.5" />
                      <span>{providerLabels[provider]}</span>
                    </span>
                  </SelectItem>
                ))}
              </SelectGroup>
            </SelectContent>
          </Select>

          <Combobox
            ariaLabel={m.costs_feature_filter()}
            value={filter.feature ?? ''}
            onValueChange={(value) =>
              onUpdate({ feature: value === '' ? undefined : value })
            }
            options={featureOptions}
            placeholder={m.costs_feature()}
            searchPlaceholder={m.costs_search_features()}
            clearLabel={m.costs_all_features()}
            allowCustom
            mono
          />

          <Combobox
            ariaLabel={m.costs_tenant_filter()}
            value={filter.tenantId ?? ''}
            onValueChange={(value) =>
              onUpdate({ tenantId: value === '' ? undefined : value })
            }
            options={tenantOptions}
            placeholder={m.common_tenant()}
            searchPlaceholder={m.costs_search_tenants()}
            clearLabel={m.costs_all_tenants()}
            allowCustom
            mono
          />

          <Combobox
            ariaLabel={m.costs_external_filter()}
            value={filter.service ?? ''}
            onValueChange={(value) => {
              if (value === '') {
                onUpdate({ service: undefined });
                return;
              }
              const parsed =
                costReportQuerySchema.shape.service.safeParse(value);
              if (parsed.success) onUpdate({ service: parsed.data });
            }}
            options={serviceOptions}
            placeholder={m.costs_external_service()}
            searchPlaceholder={m.costs_search_services()}
            clearLabel={m.costs_all_services()}
            allowCustom
            mono
          />
        </CollapsibleContent>
      </Collapsible>
    </div>
  );
}
function FilterChip({
  label,
  onRemove,
}: {
  label: string;
  onRemove: () => void;
}) {
  return (
    <Badge variant="secondary" className="gap-1 pr-1 font-normal">
      <span className="max-w-48 truncate">{label}</span>
      <button
        type="button"
        onClick={onRemove}
        aria-label={m.costs_remove_filter({ name: label })}
        className="rounded-xs p-0.5 text-muted-foreground hover:bg-foreground/10 hover:text-foreground"
      >
        <XIcon aria-hidden="true" className="size-3" />
      </button>
    </Badge>
  );
}
