import { m } from '@/paraglide/messages';
import {
  providerKeyCredentialRef,
  type ProviderKey,
  type ProviderKeySecret,
} from '@sezzlee/patina-contracts/admin';
import { replaceProviderKeySecretRequestSchema } from '@/lib/form-contracts';
import { useQueryClient } from '@tanstack/react-query';
import { useId, useRef, useState } from 'react';
import { RejectionAlert } from '@/components/rejection-alert';
import { Button } from '@/components/ui/button';
import { DialogFooter } from '@/components/ui/dialog';
import {
  Field,
  FieldDescription,
  FieldError,
  FieldLabel,
} from '@/components/ui/field';
import { Input } from '@/components/ui/input';
import { Spinner } from '@/components/ui/spinner';
import type { AdminOutcome, AdminRejection } from '@/lib/outcome';
import { credentialModelsQuery, providerKeysQuery } from '@/queries';
import { PROVIDER_IDENTITY, type ProviderFamily } from './provider-logo';

export function describeProviderKeyRejection(
  rejection: AdminRejection,
  provider: ProviderFamily,
  baseUrl?: string | null,
): AdminRejection {
  const providerName = PROVIDER_IDENTITY[provider].name;
  switch (rejection.code) {
    case 'invalid_request':
      if (
        provider === 'openai_compatible' &&
        /\bbaseUrl\b/i.test(rejection.message)
      ) {
        return {
          ...rejection,
          message: m.providers_base_url_rejected(),
        };
      }
      return {
        ...rejection,
        message: m.providers_rejected({ provider: providerName }),
      };
    case 'unavailable':
      if (provider === 'openai_compatible') {
        const modelsUrl =
          baseUrl && baseUrl.trim() !== ''
            ? `${baseUrl.trim().replace(/\/+$/, '')}/models`
            : '<base URL>/models';
        return {
          ...rejection,
          message: m.providers_compatible_unreachable({ url: modelsUrl }),
        };
      }
      return {
        ...rejection,
        message: m.providers_unreachable({ provider: providerName }),
      };
    case 'conflict':
      return { ...rejection, message: m.providers_duplicate() };
    default:
      return rejection;
  }
}

export function ProviderKeyForm({
  provider,
  baseUrl,
  submit,
  onVerified,
  onBack,
}: {
  provider: ProviderFamily;
  baseUrl?: string | null | undefined;
  submit: (secret: ProviderKeySecret) => Promise<AdminOutcome<ProviderKey>>;
  onVerified: (key: ProviderKey) => void;
  onBack?: () => void;
}) {
  const queryClient = useQueryClient();
  const inputId = useId();
  const secretInput = useRef<HTMLInputElement>(null);
  const [pending, setPending] = useState(false);
  const [invalid, setInvalid] = useState(false);
  const [rejection, setRejection] = useState<AdminRejection>();
  const showCompatibleNote = provider === 'openai_compatible';
  const describedBy = [
    showCompatibleNote ? `${inputId}-description` : undefined,
    invalid ? `${inputId}-error` : undefined,
  ]
    .filter(Boolean)
    .join(' ');

  async function verify(secret: ProviderKeySecret) {
    setPending(true);
    try {
      const outcome = await submit(secret);
      if (outcome.kind === 'rejected') {
        setRejection(describeProviderKeyRejection(outcome, provider, baseUrl));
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
      if (secretInput.current !== null) onVerified(outcome.value);
    } catch {
      setRejection({
        kind: 'rejected',
        code: 'internal',
        message: m.providers_verify_error(),
      });
    } finally {
      setPending(false);
    }
  }

  return (
    <form
      className="flex flex-col gap-4"
      onSubmit={(event) => {
        event.preventDefault();
        if (pending || secretInput.current === null) return;
        const parsed = replaceProviderKeySecretRequestSchema.safeParse({
          secret: secretInput.current.value,
        });
        secretInput.current.value = '';
        setInvalid(!parsed.success);
        setRejection(undefined);
        if (parsed.success) void verify(parsed.data.secret);
      }}
    >
      <Field data-invalid={invalid || undefined}>
        <FieldLabel htmlFor={inputId}>{m.common_api_key()}</FieldLabel>
        <Input
          ref={secretInput}
          id={inputId}
          type="password"
          autoComplete="off"
          autoCorrect="off"
          autoCapitalize="none"
          spellCheck={false}
          disabled={pending}
          aria-invalid={invalid || undefined}
          aria-describedby={describedBy || undefined}
          onChange={() => setInvalid(false)}
          className="font-mono-literal text-xs"
        />
        {showCompatibleNote ? (
          <FieldDescription id={`${inputId}-description`}>
            {m.providers_compatible_key_note()}
          </FieldDescription>
        ) : null}
        {invalid ? (
          <FieldError id={`${inputId}-error`}>
            {m.providers_invalid()}
          </FieldError>
        ) : null}
      </Field>
      <RejectionAlert rejection={rejection} />
      <DialogFooter>
        {onBack === undefined ? null : (
          <Button
            type="button"
            variant="outline"
            disabled={pending}
            onClick={onBack}
          >
            {m.common_back()}
          </Button>
        )}
        <Button type="submit" disabled={pending}>
          {pending ? <Spinner data-icon="inline-start" /> : null}
          {m.providers_verify()}
        </Button>
      </DialogFooter>
    </form>
  );
}
