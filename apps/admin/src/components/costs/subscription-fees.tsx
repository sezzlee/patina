import { m } from '@/paraglide/messages';
import {
  type CostGroup,
  type subscriptionFeeRevisionSchema,
} from '@sezzlee/patina-contracts/admin';
import { createSubscriptionFeeRevisionRequestSchema } from '@/lib/form-contracts';
import { useId, useMemo, useRef, useState } from 'react';
import type { z } from 'zod';
import { Combobox, type ComboboxOption } from '@/components/combobox';
import { Button } from '@/components/ui/button';
import { Field, FieldError, FieldLabel } from '@/components/ui/field';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { addSubscriptionFeeRevision } from '@/functions/costs.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { compareLabels, formatUsdTotal, shortId } from '@/lib/format';
import { costReportKey, subscriptionFeesQuery } from './cost-queries';
import { CostInput, formText, formUsd } from './money-fields';

type Fee = z.output<typeof subscriptionFeeRevisionSchema>;

export function SubscriptionFeeForm({
  revisions,
  groups,
}: {
  revisions: Fee[];
  groups: CostGroup[];
}) {
  const accountFieldId = useId();
  const formRef = useRef<HTMLFormElement>(null);
  const [accountId, setAccountId] = useState('');
  const [invalid, setInvalid] = useState(false);

  const accountOptions: ComboboxOption[] = useMemo(() => {
    const accounts = new Map<string, string>();
    for (const fee of revisions) {
      accounts.set(fee.accountId, fee.accountName);
    }
    for (const group of groups) {
      if (
        group.credentialKind === 'subscription' &&
        group.credentialId !== null
      ) {
        accounts.set(
          group.credentialId,
          group.credentialName ?? group.credentialId,
        );
      }
    }
    return Array.from(accounts.entries())
      .map(([id, name]) => ({
        value: id,
        label: name,
        description: shortId(id),
        keywords: [id],
      }))
      .toSorted((left, right) => compareLabels(left.label, right.label));
  }, [revisions, groups]);

  const mutation = useAdminChange({
    change: (
      data: z.input<typeof createSubscriptionFeeRevisionRequestSchema>,
    ) => addSubscriptionFeeRevision({ data }),
    invalidates: [subscriptionFeesQuery.queryKey, costReportKey],
    success: m.costs_fee_added(),
    onDone: () => {
      formRef.current?.reset();
      setAccountId('');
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
        const parsed = createSubscriptionFeeRevisionRequestSchema.safeParse({
          accountId: accountId.trim(),
          effectiveMonth: `${formText(form, 'month')}-01`,
          monthlyFeeUsd: formUsd(form, 'monthlyFeeUsd'),
        });
        setInvalid(!parsed.success);
        if (parsed.success) mutation.mutate(parsed.data);
      }}
    >
      <fieldset
        className="grid gap-3 sm:grid-cols-2 xl:grid-cols-3"
        disabled={mutation.isPending}
      >
        <Field>
          <FieldLabel htmlFor={accountFieldId}>{m.costs_account()}</FieldLabel>
          <Combobox
            id={accountFieldId}
            value={accountId}
            onValueChange={setAccountId}
            options={accountOptions}
            placeholder={m.costs_choose_account()}
            searchPlaceholder={m.costs_search_account()}
            emptyText={m.costs_no_account()}
            allowCustom
            customActionLabel={(query) => m.costs_use_uuid({ id: query })}
          />
        </Field>
        <CostInput
          label={m.costs_start_month()}
          name="month"
          type="month"
          required
        />
        <CostInput
          label={m.costs_fee_usd()}
          name="monthlyFeeUsd"
          inputMode="decimal"
          placeholder="200.00"
          required
        />
      </fieldset>
      {invalid ? <FieldError>{m.costs_check_fee()}</FieldError> : null}
      <div>
        <Button type="submit" disabled={mutation.isPending}>
          {m.costs_add_fee()}
        </Button>
      </div>
    </form>
  );
}

export function SubscriptionFeeHistory({ revisions }: { revisions: Fee[] }) {
  if (revisions.length === 0) {
    return (
      <p className="text-sm text-muted-foreground">{m.costs_empty_fees()}</p>
    );
  }
  return (
    <div className="overflow-hidden rounded-lg border">
      <Table>
        <TableHeader>
          <TableRow>
            <TableHead scope="col">{m.costs_account()}</TableHead>
            <TableHead scope="col">{m.costs_start_month()}</TableHead>
            <TableHead scope="col" className="text-right">
              {m.costs_fee()}
            </TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {revisions.map((fee) => (
            <TableRow key={fee.id}>
              <TableCell className="font-medium">{fee.accountName}</TableCell>
              <TableCell className="font-mono-literal text-xs">
                {fee.effectiveMonth.slice(0, 7)}
              </TableCell>
              <TableCell className="text-right font-mono-literal text-xs tabular-nums">
                {formatUsdTotal(fee.monthlyFeeUsd)}
              </TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
    </div>
  );
}
