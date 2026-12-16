import { useId } from 'react';
import type { ComponentProps } from 'react';
import {
  Field,
  FieldLabel,
  FieldDescription,
  FieldError,
} from '@/components/ui/field';
import { Input } from '@/components/ui/input';

export function CostInput({
  label,
  description,
  error,
  ...props
}: ComponentProps<typeof Input> & {
  label: string;
  description?: string;
  error?: string | undefined;
}) {
  const id = useId();
  return (
    <Field data-invalid={error ? true : undefined}>
      <FieldLabel htmlFor={id}>{label}</FieldLabel>
      <Input
        {...props}
        id={id}
        aria-invalid={error ? true : props['aria-invalid']}
        aria-describedby={
          description ? `${id}-description` : props['aria-describedby']
        }
      />
      {description ? (
        <FieldDescription id={`${id}-description`}>
          {description}
        </FieldDescription>
      ) : null}
      {error ? <FieldError>{error}</FieldError> : null}
    </Field>
  );
}

export function formText(form: FormData, name: string): string {
  const entry = form.get(name);
  return typeof entry === 'string' ? entry.trim() : '';
}

export function formUsd(form: FormData, name: string): string {
  return formText(form, name).replace(',', '.');
}
