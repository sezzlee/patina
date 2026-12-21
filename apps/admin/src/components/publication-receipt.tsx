import {
  zGetAdminPlanPublicationPath,
  type PlanSummary,
} from '@sezzlee/patina-contracts/admin';
import { useMutation } from '@tanstack/react-query';
import { useServerFn } from '@tanstack/react-start';
import { useState } from 'react';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { getPlanPublication } from '@/functions/runs.functions';
import { m } from '@/paraglide/messages';

export function PublicationReceipt({
  applicationId,
  plan,
}: {
  applicationId: string;
  plan?: PlanSummary;
}) {
  const read = useServerFn(getPlanPublication);
  const [root, setRoot] = useState(plan?.rootId ?? '');
  const [source, setSource] = useState(plan?.planId ?? '');
  const [id, setId] = useState('');
  const path = zGetAdminPlanPublicationPath.safeParse({
    application_id: applicationId,
    root_id: root,
    plan_id: source,
    receipt_id: id,
  });
  const lookup = useMutation({
    mutationFn: async () => {
      if (!path.success) return null;
      return read({ data: path.data });
    },
  });
  const receipt = lookup.data;
  return (
    <details className="my-3 min-w-0 text-sm">
      <summary className="cursor-pointer font-medium">
        {m.receipt_title()}
      </summary>
      <fieldset
        disabled={lookup.isPending}
        className="mt-2 grid min-w-0 gap-2"
        onChange={() => lookup.reset()}
      >
        {!plan && (
          <>
            <label>
              {m.receipt_root()}
              <Input
                value={root}
                onChange={(event) => setRoot(event.target.value)}
              />
            </label>
            <label>
              {m.receipt_plan()}
              <Input
                value={source}
                onChange={(event) => setSource(event.target.value)}
              />
            </label>
          </>
        )}
        <label>
          {m.receipt_id()}
          <Input value={id} onChange={(event) => setId(event.target.value)} />
        </label>
        <Button
          className="justify-self-start"
          disabled={!path.success}
          variant="outline"
          onClick={() => lookup.mutate()}
        >
          {lookup.isPending ? m.common_loading() : m.receipt_lookup()}
        </Button>
      </fieldset>
      {lookup.isError && <p role="alert">{m.receipt_error()}</p>}
      {receipt && (
        <div aria-live="polite" className="mt-3 grid gap-1 wrap-anywhere">
          <p>
            {m.receipt_published()} · {receipt.publishedAt}
          </p>
          <p>
            <code>{receipt.entryId}</code> ·{' '}
            {receipt.previousVersion && <>v{receipt.previousVersion} → </>}v
            {receipt.version}
          </p>
          <p>
            {m.plans_digest()} · <code>{receipt.approvedDefinitionDigest}</code>
          </p>
          <p>
            {m.receipt_mapping()} · <code>{receipt.mappingDigest}</code>
          </p>
        </div>
      )}
    </details>
  );
}
