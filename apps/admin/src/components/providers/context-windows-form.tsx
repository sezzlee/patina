import { m } from '@/paraglide/messages';
import {
  providerKeyCredentialRef,
  type ProviderKey,
} from '@sezzlee/patina-contracts/admin';
import { useQueryClient } from '@tanstack/react-query';
import { useServerFn } from '@tanstack/react-start';
import { useId, useState, type ReactNode } from 'react';
import { RejectionAlert } from '@/components/rejection-alert';
import { Button } from '@/components/ui/button';
import { DialogFooter } from '@/components/ui/dialog';
import {
  Empty,
  EmptyDescription,
  EmptyHeader,
  EmptyTitle,
} from '@/components/ui/empty';
import {
  Field,
  FieldDescription,
  FieldError,
  FieldGroup,
  FieldLabel,
} from '@/components/ui/field';
import { Input } from '@/components/ui/input';
import { Spinner } from '@/components/ui/spinner';
import { setProviderKeyContextWindows } from '@/functions/providers.functions';
import { formatNumber } from '@/lib/format';
import type { AdminRejection } from '@/lib/outcome';
import { credentialModelsQuery, providerKeysQuery } from '@/queries';
import {
  initialContextWindowDrafts,
  MAX_CONTEXT_WINDOW_TOKENS,
  MAX_PROVIDER_KEY_CONTEXT_WINDOWS,
  mergeContextWindows,
} from './context-windows';

export function ContextWindowsForm({
  providerKey,
  onSaved,
  secondaryAction,
  notice,
}: {
  providerKey: ProviderKey;
  onSaved: (updated: ProviderKey) => void;
  secondaryAction?: ReactNode;
  notice?: ReactNode;
}) {
  const queryClient = useQueryClient();
  const saveWindows = useServerFn(setProviderKeyContextWindows);
  const idPrefix = useId();
  const [drafts, setDrafts] = useState<Record<string, string>>(() =>
    initialContextWindowDrafts(providerKey.models, providerKey.contextWindows),
  );
  const [invalidModels, setInvalidModels] = useState<ReadonlySet<string>>(
    () => new Set(),
  );
  const [tooMany, setTooMany] = useState(false);
  const [pending, setPending] = useState(false);
  const [rejection, setRejection] = useState<AdminRejection>();

  if (providerKey.models.length === 0) {
    return (
      <div className="flex flex-col gap-4">
        <Empty className="border border-dashed py-6">
          <EmptyHeader>
            <EmptyTitle>{m.providers_context_windows_empty_title()}</EmptyTitle>
            <EmptyDescription>
              {m.providers_context_windows_empty_hint()}
            </EmptyDescription>
          </EmptyHeader>
        </Empty>
        {secondaryAction === undefined ? null : (
          <DialogFooter>{secondaryAction}</DialogFooter>
        )}
      </div>
    );
  }

  const hasEditableModels = providerKey.models.some(
    (model) => model.capabilities?.contextWindow === undefined,
  );

  async function save(contextWindows: Record<string, number>) {
    setPending(true);
    try {
      const outcome = await saveWindows({
        data: { name: providerKey.name, contextWindows },
      });
      if (outcome.kind === 'rejected') {
        setRejection(outcome);
        return;
      }
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: providerKeysQuery.queryKey }),
        queryClient.invalidateQueries({
          queryKey: credentialModelsQuery(
            providerKeyCredentialRef(outcome.value.name),
          ).queryKey,
        }),
      ]);
      onSaved(outcome.value);
    } catch {
      setRejection({
        kind: 'rejected',
        code: 'internal',
        message: m.providers_context_windows_save_failed(),
      });
    } finally {
      setPending(false);
    }
  }

  return (
    <form
      noValidate
      className="flex flex-col gap-4"
      onSubmit={(event) => {
        event.preventDefault();
        if (pending || !hasEditableModels) return;
        setRejection(undefined);
        const merged = mergeContextWindows(providerKey.contextWindows, drafts);
        if (!merged.ok) {
          setInvalidModels(new Set(merged.invalidModels));
          setTooMany(merged.tooMany);
          return;
        }
        setInvalidModels(new Set());
        setTooMany(false);
        void save(merged.contextWindows);
      }}
    >
      {notice}
      <p className="text-xs text-muted-foreground">
        {m.providers_context_windows_sessions_hint()}
      </p>
      <div className="max-h-72 overflow-y-auto rounded-lg border p-3">
        <FieldGroup className="gap-3.5">
          {providerKey.models.map((model, index) => {
            const reported = model.capabilities?.contextWindow;
            if (reported !== undefined) {
              return (
                <div
                  key={model.id}
                  className="flex flex-wrap items-baseline justify-between gap-2 border-b pb-3 last:border-b-0 last:pb-0"
                >
                  <span className="font-mono-literal text-xs font-medium break-all">
                    {model.id}
                  </span>
                  <span className="text-xs text-muted-foreground tabular-nums">
                    {m.providers_context_window_reported({
                      count: formatNumber(reported),
                    })}
                  </span>
                </div>
              );
            }

            const fieldId = `${idPrefix}-model-${String(index)}`;
            const maxTrained = model.capabilities?.maxContextWindow;
            const hintId =
              maxTrained === undefined ? undefined : `${fieldId}-hint`;
            const isInvalid = invalidModels.has(model.id);
            const errorId = isInvalid ? `${fieldId}-error` : undefined;
            const describedBy =
              [hintId, errorId].filter(Boolean).join(' ') || undefined;

            return (
              <Field
                key={model.id}
                data-invalid={isInvalid || undefined}
                className="border-b pb-3 last:border-b-0 last:pb-0"
              >
                <FieldLabel
                  htmlFor={fieldId}
                  className="font-mono-literal text-xs break-all"
                >
                  {model.id}
                </FieldLabel>
                <Input
                  id={fieldId}
                  type="number"
                  inputMode="numeric"
                  min={1}
                  max={MAX_CONTEXT_WINDOW_TOKENS}
                  step={1}
                  value={drafts[model.id] ?? ''}
                  placeholder={m.providers_context_window_placeholder()}
                  disabled={pending}
                  aria-invalid={isInvalid || undefined}
                  aria-describedby={describedBy}
                  onChange={(event) => {
                    const value = event.target.value;
                    setDrafts((current) => ({ ...current, [model.id]: value }));
                    if (isInvalid) {
                      setInvalidModels((current) => {
                        const next = new Set(current);
                        next.delete(model.id);
                        return next;
                      });
                    }
                    if (tooMany) setTooMany(false);
                  }}
                  className="font-mono-literal text-xs tabular-nums"
                />
                {maxTrained === undefined ? null : (
                  <FieldDescription
                    id={hintId}
                    className="text-xs tabular-nums"
                  >
                    {m.providers_trained_max({
                      count: formatNumber(maxTrained),
                    })}
                  </FieldDescription>
                )}
                {isInvalid ? (
                  <FieldError id={errorId}>
                    {m.providers_context_window_invalid()}
                  </FieldError>
                ) : null}
              </Field>
            );
          })}
        </FieldGroup>
      </div>
      {tooMany ? (
        <FieldError>
          {m.providers_context_windows_limit({
            max: String(MAX_PROVIDER_KEY_CONTEXT_WINDOWS),
          })}
        </FieldError>
      ) : null}
      <RejectionAlert rejection={rejection} />
      <DialogFooter>
        {secondaryAction}
        {hasEditableModels ? (
          <Button type="submit" disabled={pending}>
            {pending ? <Spinner data-icon="inline-start" /> : null}
            {m.common_save()}
          </Button>
        ) : null}
      </DialogFooter>
    </form>
  );
}
