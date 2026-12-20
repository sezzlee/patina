import { useStore } from '@tanstack/react-form';
import { useId, type ReactNode } from 'react';
import { z } from 'zod';
import { Button } from '@/components/ui/button';
import {
  Field,
  FieldContent,
  FieldDescription,
  FieldError,
  FieldLabel,
  FieldLegend,
  FieldSet,
} from '@/components/ui/field';
import { Input } from '@/components/ui/input';
import { Spinner } from '@/components/ui/spinner';
import { Switch } from '@/components/ui/switch';
import { Textarea } from '@/components/ui/textarea';
import { formatNumber } from '@/lib/format';
import { cn } from '@/lib/utils';
import { m } from '@/paraglide/messages';
import { useFieldContext, useFormContext } from './form-context';

// An error shows once the operator has left the field or tried to submit, not
// on the first keystroke of a value that is still being typed.
function useFieldState<T>() {
  const field = useFieldContext<T>();
  const submitted = useStore(
    field.form.store,
    (state) => state.submissionAttempts > 0,
  );
  const invalid =
    !field.state.meta.isValid && (field.state.meta.isBlurred || submitted);
  return { field, invalid };
}

function FieldMessages({
  description,
  invalid,
  errors,
  invalidMessage,
  isEmptyString = false,
}: {
  description: ReactNode;
  invalid: boolean;
  errors: unknown[];
  invalidMessage?: string | undefined;
  isEmptyString?: boolean;
}) {
  const customMessages = errors.filter(
    (error): error is string => typeof error === 'string',
  );
  const resolvedErrors =
    isEmptyString && errors.length > 0
      ? [{ message: m.validation_required() }]
      : customMessages.length > 0
        ? toMessages(customMessages)
        : invalidMessage === undefined
          ? toMessages(errors)
          : [{ message: invalidMessage }];

  return (
    <>
      {description === undefined ? null : (
        <FieldDescription>{description}</FieldDescription>
      )}
      {invalid ? <FieldError errors={resolvedErrors} /> : null}
    </>
  );
}

// Schemas come from the contracts package, whose messages are Zod's English
// defaults; the panel words the common issues itself.
const issueSchema = z.looseObject({
  code: z.string(),
  origin: z.string().optional(),
  minimum: z.number().optional(),
  maximum: z.number().optional(),
  message: z.string().optional(),
});

export function issueMessage(error: unknown): string {
  if (typeof error === 'string') return error;
  const parsed = issueSchema.safeParse(error);
  if (!parsed.success) return m.validation_invalid();
  const { code, origin, minimum, maximum, message } = parsed.data;
  if (code === 'custom' && message !== undefined) return message;
  const text = origin === 'string';
  if (code === 'too_small' && minimum !== undefined) {
    if (!text) return m.validation_minimum({ limit: formatNumber(minimum) });
    return minimum <= 1
      ? m.validation_required()
      : m.validation_min_length({ limit: formatNumber(minimum) });
  }
  if (code === 'too_big' && maximum !== undefined) {
    return text
      ? m.validation_max_length({ limit: formatNumber(maximum) })
      : m.validation_maximum({ limit: formatNumber(maximum) });
  }
  if (code === 'invalid_format') return m.validation_format();
  if (code === 'invalid_type') return m.validation_invalid();
  return m.validation_invalid();
}

export function toMessages(errors: unknown[]): { message?: string }[] {
  return [...new Set(errors.map(issueMessage))].map((message) => ({
    message,
  }));
}

export function TextField({
  labelClassName,
  label,
  description,
  placeholder,
  mono,
  invalidMessage,
  normalize,
}: {
  labelClassName?: string;
  label: string;
  description?: ReactNode;
  placeholder?: string | undefined;
  mono?: boolean;
  invalidMessage?: string | undefined;
  normalize?: ((value: string) => string) | undefined;
}) {
  const { field, invalid } = useFieldState<string>();
  const id = useId();
  return (
    <Field data-invalid={invalid || undefined}>
      <FieldLabel className={labelClassName} htmlFor={id}>
        {label}
      </FieldLabel>
      <Input
        id={id}
        name={field.name}
        value={field.state.value}
        onBlur={field.handleBlur}
        onChange={(event) =>
          field.handleChange(
            normalize === undefined
              ? event.target.value
              : normalize(event.target.value),
          )
        }
        aria-invalid={invalid || undefined}
        autoComplete="off"
        autoCorrect="off"
        autoCapitalize="none"
        spellCheck={false}
        placeholder={placeholder}
        className={mono === true ? 'font-mono-literal text-xs' : undefined}
      />
      <FieldMessages
        description={description}
        invalid={invalid}
        errors={field.state.meta.errors}
        invalidMessage={invalidMessage}
        isEmptyString={field.state.value.trim() === ''}
      />
    </Field>
  );
}

export function TextAreaField({
  label,
  description,
}: {
  label: string;
  description?: ReactNode;
}) {
  const { field, invalid } = useFieldState<string>();
  return (
    <Field data-invalid={invalid || undefined}>
      <FieldLabel htmlFor={field.name}>{label}</FieldLabel>
      <Textarea
        id={field.name}
        name={field.name}
        value={field.state.value}
        onBlur={field.handleBlur}
        onChange={(event) => field.handleChange(event.target.value)}
        aria-invalid={invalid || undefined}
        className="min-h-28 font-mono-literal text-xs"
        autoCorrect="off"
        autoCapitalize="none"
        spellCheck={false}
      />
      <FieldMessages
        description={description}
        invalid={invalid}
        errors={field.state.meta.errors}
      />
    </Field>
  );
}

// An emptied input yields NaN, which the integer schemas reject, so the
// operator sees an error instead of a silent zero.
export function NumberField({
  label,
  description,
  unit,
  scale = 1,
  externalError,
}: {
  label: string;
  description?: ReactNode;
  unit?: string;
  /** Stored value per displayed unit, e.g. 60000 to edit milliseconds as minutes. */
  scale?: number;
  externalError?: string | undefined;
}) {
  const { field, invalid } = useFieldState<number>();
  const hasExternalError = externalError !== undefined;
  const isInvalid = invalid || hasExternalError;
  const combinedErrors = hasExternalError
    ? [externalError, ...field.state.meta.errors]
    : field.state.meta.errors;
  return (
    <Field data-invalid={isInvalid || undefined}>
      <FieldLabel htmlFor={field.name}>
        {label}
        {unit === undefined ? null : (
          <span className="font-normal text-muted-foreground">({unit})</span>
        )}
      </FieldLabel>
      <Input
        id={field.name}
        name={field.name}
        type="number"
        inputMode={scale === 1 ? 'numeric' : 'decimal'}
        min={scale === 1 ? 1 : 0}
        step={scale === 1 ? 1 : 'any'}
        value={Number.isNaN(field.state.value) ? '' : field.state.value / scale}
        onBlur={field.handleBlur}
        onChange={(event) =>
          field.handleChange(
            scale === 1
              ? event.target.valueAsNumber
              : Math.round(event.target.valueAsNumber * scale),
          )
        }
        aria-invalid={isInvalid || undefined}
        className="tabular-nums"
      />
      <FieldMessages
        description={description}
        invalid={isInvalid}
        errors={
          scale === 1
            ? combinedErrors
            : combinedErrors.map((error) => {
                const issue = issueSchema.safeParse(error).data;
                if (issue?.code === 'too_small' && issue.minimum !== undefined)
                  return m.validation_minimum({
                    limit: formatNumber(issue.minimum / scale, {
                      maximumFractionDigits: 9,
                      roundingMode: 'ceil',
                    }),
                  });
                if (issue?.code === 'too_big' && issue.maximum !== undefined)
                  return m.validation_maximum({
                    limit: formatNumber(issue.maximum / scale, {
                      maximumFractionDigits: 9,
                      roundingMode: 'floor',
                    }),
                  });
                return error;
              })
        }
      />
    </Field>
  );
}

export function SwitchField({
  disabled,
  label,
  description,
}: {
  label: string;
  description?: ReactNode;
  disabled?: boolean;
}) {
  const { field } = useFieldState<boolean>();
  return (
    <Field orientation="horizontal">
      <FieldContent>
        <FieldLabel htmlFor={field.name}>{label}</FieldLabel>
        {description === undefined ? null : (
          <FieldDescription>{description}</FieldDescription>
        )}
      </FieldContent>
      <Switch
        disabled={disabled}
        id={field.name}
        name={field.name}
        checked={field.state.value}
        onCheckedChange={field.handleChange}
      />
    </Field>
  );
}

export interface Choice {
  value: string;
  title: string;
  description?: ReactNode;
  icon?: ReactNode;
  accentClass?: string | undefined;
  badge?: ReactNode;
  disabled?: boolean;
}

export function ChoiceField({
  legendClassName,
  label,
  choices,
  empty,
}: {
  label: string;
  legendClassName?: string;
  choices: readonly Choice[];
  empty?: ReactNode;
}) {
  const { field, invalid } = useFieldState<string>();
  return (
    <FieldSet data-invalid={invalid || undefined}>
      <FieldLegend className={legendClassName} variant="label">
        {label}
      </FieldLegend>
      {choices.length === 0 ? (
        empty
      ) : (
        <div role="radiogroup" className="grid gap-2 sm:grid-cols-2">
          {choices.map((choice) => (
            <label
              key={choice.value}
              className={cn(
                'flex cursor-pointer items-start gap-3 rounded-lg border bg-card p-3 transition-colors has-checked:border-primary has-checked:bg-primary/5 has-focus-visible:border-ring has-focus-visible:ring-1 has-focus-visible:ring-ring has-disabled:cursor-not-allowed has-disabled:bg-muted/40 has-disabled:text-muted-foreground motion-reduce:transition-none',
                choice.accentClass,
              )}
            >
              <input
                type="radio"
                name={field.name}
                value={choice.value}
                checked={field.state.value === choice.value}
                disabled={choice.disabled === true}
                onChange={() => field.handleChange(choice.value)}
                onBlur={field.handleBlur}
                className="sr-only"
              />
              {choice.icon === undefined ? null : (
                <span aria-hidden="true" className="shrink-0">
                  {choice.icon}
                </span>
              )}
              <span className="flex min-w-0 flex-1 flex-col gap-0.5">
                <span className="flex items-center justify-between gap-2">
                  <span className="truncate text-sm font-medium">
                    {choice.title}
                  </span>
                  {choice.badge}
                </span>
                {choice.description === undefined ? null : (
                  <span className="text-xs text-muted-foreground">
                    {choice.description}
                  </span>
                )}
              </span>
            </label>
          ))}
        </div>
      )}
      <FieldMessages
        description={undefined}
        invalid={invalid}
        errors={field.state.meta.errors}
      />
    </FieldSet>
  );
}

// Left enabled while the form is invalid: pressing it is how the operator
// learns what is missing, since every field then shows its error.
export function SubmitButton({ children }: { children: ReactNode }) {
  const form = useFormContext();
  return (
    <form.Subscribe selector={(state) => state.isSubmitting}>
      {(isSubmitting) => (
        <Button type="submit" disabled={isSubmitting}>
          {isSubmitting ? <Spinner data-icon="inline-start" /> : null}
          {children}
        </Button>
      )}
    </form.Subscribe>
  );
}
