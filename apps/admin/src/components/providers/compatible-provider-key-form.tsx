import { m } from '@/paraglide/messages';
import {
  providerKeyCredentialRef,
  type ProviderKey,
  type ProviderKeySecret,
} from '@sezzlee/patina-contracts/admin';
import { useQueryClient } from '@tanstack/react-query';
import { useId, useRef, useState } from 'react';
import { RejectionAlert } from '@/components/rejection-alert';
import { Button } from '@/components/ui/button';
import { DialogFooter } from '@/components/ui/dialog';
import {
  Field,
  FieldDescription,
  FieldError,
  FieldGroup,
  FieldLabel,
} from '@/components/ui/field';
import { Input } from '@/components/ui/input';
import { Spinner } from '@/components/ui/spinner';
import { compatibleBaseUrlSchema } from '@/lib/compatible-base-url';
import { replaceProviderKeySecretRequestSchema } from '@/lib/form-contracts';
import type { AdminOutcome, AdminRejection } from '@/lib/outcome';
import { credentialModelsQuery, providerKeysQuery } from '@/queries';
import { describeProviderKeyRejection } from './provider-key-form';

export function CompatibleProviderKeyForm({
  submit,
  onVerified,
  onBack,
}: {
  submit: (
    baseUrl: string,
    secret: ProviderKeySecret,
  ) => Promise<AdminOutcome<ProviderKey>>;
  onVerified: (key: ProviderKey) => void;
  onBack?: () => void;
}) {
  const queryClient = useQueryClient();
  const baseUrlId = useId();
  const secretId = useId();
  const secretInput = useRef<HTMLInputElement>(null);
  const [baseUrl, setBaseUrl] = useState('');
  const [baseUrlInvalid, setBaseUrlInvalid] = useState(false);
  const [secretInvalid, setSecretInvalid] = useState(false);
  const [pending, setPending] = useState(false);
  const [rejection, setRejection] = useState<AdminRejection>();

  async function verify(validBaseUrl: string, secret: ProviderKeySecret) {
    setPending(true);
    try {
      const outcome = await submit(validBaseUrl, secret);
      if (outcome.kind === 'rejected') {
        setRejection(
          describeProviderKeyRejection(
            outcome,
            'openai_compatible',
            validBaseUrl,
          ),
        );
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
      noValidate
      className="flex flex-col gap-4"
      onSubmit={(event) => {
        event.preventDefault();
        if (pending || secretInput.current === null) return;
        const rawSecret = secretInput.current.value;
        secretInput.current.value = '';
        const parsedBaseUrl = compatibleBaseUrlSchema.safeParse(baseUrl);
        const parsedSecret = replaceProviderKeySecretRequestSchema.safeParse({
          secret: rawSecret,
        });
        setBaseUrlInvalid(!parsedBaseUrl.success);
        setSecretInvalid(!parsedSecret.success);
        setRejection(undefined);
        if (parsedBaseUrl.success && parsedSecret.success) {
          void verify(parsedBaseUrl.data, parsedSecret.data.secret);
        }
      }}
    >
      <FieldGroup>
        <Field data-invalid={baseUrlInvalid || undefined}>
          <FieldLabel htmlFor={baseUrlId}>{m.providers_base_url()}</FieldLabel>
          <Input
            id={baseUrlId}
            type="text"
            inputMode="url"
            placeholder="http://192.168.1.10:8080/v1"
            value={baseUrl}
            autoComplete="off"
            autoCorrect="off"
            autoCapitalize="none"
            spellCheck={false}
            disabled={pending}
            aria-invalid={baseUrlInvalid || undefined}
            aria-describedby={
              baseUrlInvalid
                ? `${baseUrlId}-description ${baseUrlId}-error`
                : `${baseUrlId}-description`
            }
            onChange={(event) => {
              setBaseUrl(event.target.value);
              setBaseUrlInvalid(false);
            }}
            className="font-mono-literal text-xs"
          />
          <FieldDescription id={`${baseUrlId}-description`}>
            {m.providers_base_url_hint()}
          </FieldDescription>
          {baseUrlInvalid ? (
            <FieldError id={`${baseUrlId}-error`}>
              {m.providers_base_url_invalid()}
            </FieldError>
          ) : null}
        </Field>
        <Field data-invalid={secretInvalid || undefined}>
          <FieldLabel htmlFor={secretId}>{m.common_api_key()}</FieldLabel>
          <Input
            ref={secretInput}
            id={secretId}
            type="password"
            autoComplete="off"
            autoCorrect="off"
            autoCapitalize="none"
            spellCheck={false}
            disabled={pending}
            aria-invalid={secretInvalid || undefined}
            aria-describedby={
              secretInvalid
                ? `${secretId}-description ${secretId}-error`
                : `${secretId}-description`
            }
            onChange={() => setSecretInvalid(false)}
            className="font-mono-literal text-xs"
          />
          <FieldDescription id={`${secretId}-description`}>
            {m.providers_compatible_key_note()}
          </FieldDescription>
          {secretInvalid ? (
            <FieldError id={`${secretId}-error`}>
              {m.providers_invalid()}
            </FieldError>
          ) : null}
        </Field>
      </FieldGroup>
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
