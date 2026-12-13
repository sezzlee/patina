import { m } from '@/paraglide/messages';
import {
  costProviderSchema,
  type CostProvider,
  type modelPriceRevisionSchema,
} from '@sezzlee/patina-contracts/admin';
import { createModelPriceRevisionRequestSchema } from '@/lib/form-contracts';
import { useId, useMemo, useRef, useState } from 'react';
import type { z } from 'zod';
import { Combobox, type ComboboxOption } from '@/components/combobox';
import { ProviderLogo } from '@/components/providers/provider-logo';
import { Button } from '@/components/ui/button';
import { Field, FieldError, FieldLabel } from '@/components/ui/field';
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { addModelPriceRevision } from '@/functions/costs.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { formatTimestamp, formatUsdRate } from '@/lib/format';
import { providerLabels } from './cost-breakdown';
import { costReportKey, modelPricesQuery } from './cost-queries';
import { CostInput, formText, formUsd } from './money-fields';

const tokenFields = [
  {
    key: 'uncachedInput',
    get label() {
      return m.costs_uncached();
    },
  },
  {
    key: 'cacheRead',
    get label() {
      return m.costs_cache_read();
    },
  },
  {
    key: 'cacheWrite',
    get label() {
      return m.costs_cache_write();
    },
  },
  {
    key: 'output',
    get label() {
      return m.costs_output();
    },
  },
  {
    key: 'reasoning',
    get label() {
      return m.costs_reasoning();
    },
  },
] as const;

export function PriceRevisionForm({
  knownModels = [],
}: {
  knownModels?: readonly string[];
}) {
  const providerId = useId();
  const modelId = useId();
  const formRef = useRef<HTMLFormElement>(null);
  const [provider, setProvider] = useState<CostProvider>('openai');
  const [model, setModel] = useState('');
  const [invalid, setInvalid] = useState(false);

  const modelOptions: ComboboxOption[] = useMemo(
    () =>
      knownModels.map((item) => ({
        value: item,
        label: item,
        mono: true,
      })),
    [knownModels],
  );

  const mutation = useAdminChange({
    change: (data: z.input<typeof createModelPriceRevisionRequestSchema>) =>
      addModelPriceRevision({ data }),
    invalidates: [modelPricesQuery.queryKey, costReportKey],
    success: m.costs_price_added(),
    onDone: () => {
      formRef.current?.reset();
      setModel('');
    },
  });

  return (
    <form
      ref={formRef}
      className="flex flex-col gap-3"
      onSubmit={(event) => {
        event.preventDefault();
        if (mutation.isPending) return;
        const form = new FormData(event.currentTarget);
        const reasoning = formUsd(form, 'reasoning');
        const localTime = formText(form, 'effectiveFrom');
        const effectiveFrom =
          localTime.length === 16 ? `${localTime}:00Z` : `${localTime}Z`;
        const parsed = createModelPriceRevisionRequestSchema.safeParse({
          provider,
          model: model.trim(),
          effectiveFrom,
          usdPerMillion: {
            uncachedInput: formUsd(form, 'uncachedInput'),
            cacheRead: formUsd(form, 'cacheRead'),
            cacheWrite: formUsd(form, 'cacheWrite'),
            output: formUsd(form, 'output'),
            reasoning: reasoning === '' ? null : reasoning,
          },
        });
        setInvalid(!parsed.success);
        if (parsed.success) mutation.mutate(parsed.data);
      }}
    >
      <fieldset
        className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4"
        disabled={mutation.isPending}
      >
        <Field>
          <FieldLabel htmlFor={providerId}>{m.common_provider()}</FieldLabel>
          <Select
            value={provider}
            onValueChange={(value) => {
              const parsed = costProviderSchema.safeParse(value);
              if (parsed.success) setProvider(parsed.data);
            }}
          >
            <SelectTrigger id={providerId} className="w-full">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectGroup>
                {costProviderSchema.options.map((option) => (
                  <SelectItem key={option} value={option}>
                    <span className="inline-flex items-center gap-2">
                      <ProviderLogo provider={option} className="size-3.5" />
                      <span>{providerLabels[option]}</span>
                    </span>
                  </SelectItem>
                ))}
              </SelectGroup>
            </SelectContent>
          </Select>
        </Field>
        <Field>
          <FieldLabel htmlFor={modelId}>{m.common_model()}</FieldLabel>
          <Combobox
            id={modelId}
            value={model}
            onValueChange={setModel}
            options={modelOptions}
            placeholder={m.costs_choose_model()}
            searchPlaceholder={m.common_search_models()}
            emptyText={m.costs_no_model()}
            allowCustom
            customActionLabel={(query) => m.costs_use_model({ model: query })}
            mono
          />
        </Field>
        <CostInput
          label={m.costs_effective_utc()}
          name="effectiveFrom"
          type="datetime-local"
          required
        />
        {tokenFields.map(({ key, label }) => (
          <CostInput
            key={key}
            label={label}
            name={key}
            inputMode="decimal"
            placeholder="0.00"
            required={key !== 'reasoning'}
          />
        ))}
      </fieldset>
      {invalid ? <FieldError>{m.costs_check_price()}</FieldError> : null}
      <div>
        <Button type="submit" disabled={mutation.isPending}>
          {m.costs_add_price()}
        </Button>
      </div>
    </form>
  );
}

export function PriceHistory({
  revisions,
}: {
  revisions: z.output<typeof modelPriceRevisionSchema>[];
}) {
  const [search, setSearch] = useState('');
  const term = search.trim().toLowerCase();
  const matching = revisions.filter((revision) =>
    `${providerLabels[revision.provider]} ${revision.model}`
      .toLowerCase()
      .includes(term),
  );

  if (revisions.length === 0) {
    return (
      <p className="text-sm text-muted-foreground">{m.costs_no_prices()}</p>
    );
  }
  return (
    <div className="flex flex-col gap-3">
      <div className="max-w-xs">
        <CostInput
          label={m.costs_search_price()}
          type="search"
          value={search}
          onChange={(event) => setSearch(event.currentTarget.value)}
        />
      </div>
      {matching.length === 0 ? (
        <p className="text-sm text-muted-foreground">
          {m.costs_no_price_match()}
        </p>
      ) : (
        <div className="overflow-hidden rounded-lg border">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead scope="col">{m.common_provider()}</TableHead>
                <TableHead scope="col">{m.common_model()}</TableHead>
                <TableHead scope="col">{m.costs_effective()}</TableHead>
                {tokenFields.map(({ key, label }) => (
                  <TableHead key={key} scope="col" className="text-right">
                    {label}
                  </TableHead>
                ))}
              </TableRow>
            </TableHeader>
            <TableBody>
              {matching.map((revision) => (
                <TableRow key={revision.id}>
                  <TableCell>
                    <span className="inline-flex items-center gap-2">
                      <ProviderLogo
                        provider={revision.provider}
                        className="size-3.5"
                      />
                      <span>{providerLabels[revision.provider]}</span>
                    </span>
                  </TableCell>
                  <TableCell className="font-mono-literal text-xs">
                    {revision.model}
                  </TableCell>
                  <TableCell className="text-xs text-muted-foreground tabular-nums">
                    {formatTimestamp(revision.effectiveFrom)}
                  </TableCell>
                  {tokenFields.map(({ key }) => {
                    const rate = revision.usdPerMillion[key];
                    return (
                      <TableCell
                        key={key}
                        className="text-right font-mono-literal text-xs tabular-nums"
                      >
                        {rate === null
                          ? m.costs_in_output()
                          : formatUsdRate(rate)}
                      </TableCell>
                    );
                  })}
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </div>
      )}
    </div>
  );
}
