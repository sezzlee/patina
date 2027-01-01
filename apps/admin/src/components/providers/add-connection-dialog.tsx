import { m } from '@/paraglide/messages';
import {
  PROVIDER_KEY_CREDENTIAL_PREFIX,
  SUBSCRIPTION_CREDENTIAL_PREFIXES,
  createSubscriptionAccountRequestSchema,
  providerSchema,
  subscriptionProviderSchema,
  zCreateProviderKeyRequestWritable,
  type ProviderKey,
  type SubscriptionAccount,
  type SubscriptionProvider,
} from '@sezzlee/patina-contracts/admin';
import { useQueryClient } from '@tanstack/react-query';
import { useServerFn } from '@tanstack/react-start';
import {
  CircleAlertIcon,
  CircleCheckIcon,
  KeyRoundIcon,
  PlusIcon,
  RepeatIcon,
} from 'lucide-react';
import {
  createContext,
  useContext,
  useEffect,
  useRef,
  useState,
  type ComponentProps,
  type ReactNode,
} from 'react';
import type { z } from 'zod';
import { useAppForm } from '@/components/form/form';
import { RejectionAlert } from '@/components/rejection-alert';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogClose,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from '@/components/ui/dialog';
import { FieldGroup } from '@/components/ui/field';
import { addProviderKey } from '@/functions/providers.functions';
import { addSubscription } from '@/functions/subscriptions.functions';
import { normalizeSlugInput } from '@/lib/identifiers';
import type { AdminRejection } from '@/lib/outcome';
import { cn } from '@/lib/utils';
import { subscriptionsQuery } from '@/queries';
import { CompatibleProviderKeyForm } from './compatible-provider-key-form';
import { hasUnknownContextWindows } from './context-windows';
import { ContextWindowsForm } from './context-windows-form';
import { ProviderKeyForm } from './provider-key-form';
import {
  ALL_API_KEY_PROVIDERS,
  PROVIDER_IDENTITY,
  ProviderMark,
  SUBSCRIPTION_IDENTITY,
  SubscriptionMark,
  subscriptionFamilyOf,
} from './provider-logo';
import { SubscriptionState } from './subscription-row';
import { SignInSteps } from './subscription-sign-in';

type ApiKeyProvider = z.infer<typeof providerSchema>;
type Method = 'subscription' | 'api-key';
type Target =
  | { kind: 'subscription'; provider: SubscriptionProvider }
  | { kind: 'api-key'; provider: ApiKeyProvider };
type Step =
  | { kind: 'method' }
  | { kind: 'provider'; method: Method }
  | { kind: 'name'; target: Target }
  | { kind: 'subscription'; provider: SubscriptionProvider; name: string }
  | { kind: 'api-key'; provider: ApiKeyProvider; name: string }
  | { kind: 'context-windows'; providerKey: ProviderKey }
  | { kind: 'verified'; provider: ApiKeyProvider; name: string };

export type StartStep =
  | { kind: 'method' }
  | { kind: 'provider'; method: Method }
  | { kind: 'name'; target: Target };

const STEP_LABELS = [
  m.providers_method,
  m.common_provider,
  m.common_name,
  m.providers_verification,
];
const STEP_NUMBER: Record<Step['kind'], number> = {
  method: 1,
  provider: 2,
  name: 3,
  subscription: 4,
  'api-key': 4,
  'context-windows': 4,
  verified: 4,
};

function stepDescription(step: Step, active: boolean): string {
  if (active) {
    return m.providers_ready();
  }
  switch (step.kind) {
    case 'method':
      return m.providers_method_hint();
    case 'provider':
      return step.method === 'subscription'
        ? m.providers_choose_subscription()
        : m.providers_choose_key();
    case 'name':
      return m.providers_name_hint();
    case 'subscription':
      return m.providers_pending_hint();
    case 'api-key': {
      if (step.provider === 'openai_compatible') {
        return m.providers_compatible_key_hint();
      }
      const name = PROVIDER_IDENTITY[step.provider].name;
      return m.providers_key_hint({ provider: name });
    }
    case 'context-windows':
      return m.providers_context_windows_step_hint();
    case 'verified':
      return m.providers_ready();
  }
}

const StartStepContext = createContext<(start: StartStep) => void>(() => {});

export function AddConnectionButton({
  start = { kind: 'method' },
  variant,
  size,
  children = m.providers_add(),
}: {
  start?: StartStep;
  variant?: ComponentProps<typeof Button>['variant'];
  size?: ComponentProps<typeof Button>['size'];
  children?: ReactNode;
}) {
  const setStart = useContext(StartStepContext);
  return (
    <DialogTrigger asChild>
      <Button variant={variant} size={size} onClick={() => setStart(start)}>
        <PlusIcon data-icon="inline-start" />
        {children}
      </Button>
    </DialogTrigger>
  );
}

export function AddConnectionDialog({
  canStoreKeys,
  accounts,
  children,
}: {
  canStoreKeys: boolean;
  accounts: SubscriptionAccount[];
  children: ReactNode;
}) {
  const [open, setOpen] = useState(false);
  const [start, setStart] = useState<StartStep>({ kind: 'method' });
  return (
    <StartStepContext value={setStart}>
      <Dialog open={open} onOpenChange={setOpen}>
        {children}
        <DialogContent className="sm:max-w-lg">
          {open ? (
            <ConnectionWizard
              start={start}
              canStoreKeys={canStoreKeys}
              accounts={accounts}
            />
          ) : null}
        </DialogContent>
      </Dialog>
    </StartStepContext>
  );
}

function ConnectionWizard({
  start,
  canStoreKeys,
  accounts,
}: {
  start: StartStep;
  canStoreKeys: boolean;
  accounts: SubscriptionAccount[];
}) {
  const [step, setStep] = useState<Step>(start);
  const [nameDraft, setNameDraft] = useState('');
  const [startedKeys, setStartedKeys] = useState<ReadonlySet<string>>(
    () => new Set(),
  );
  const addKey = useServerFn(addProviderKey);
  const title = useRef<HTMLHeadingElement>(null);
  const account =
    step.kind === 'subscription'
      ? accounts.find(({ name }) => name === step.name)
      : undefined;
  const stepKind = step.kind;

  useEffect(() => {
    title.current?.focus();
  }, [stepKind]);

  const description = stepDescription(step, account?.status === 'active');
  const currentStep = STEP_NUMBER[step.kind];

  const supportedApiKeyProviders = providerSchema.options;
  const supportedSet = new Set<string>(supportedApiKeyProviders);
  const upcomingApiKeyProviders = ALL_API_KEY_PROVIDERS.filter(
    (provider) => !supportedSet.has(provider),
  );

  return (
    <>
      <DialogHeader>
        <DialogTitle ref={title} tabIndex={-1} className="outline-none">
          {m.providers_add()}
        </DialogTitle>
        <DialogDescription>{description}</DialogDescription>
      </DialogHeader>
      <ol className="grid grid-cols-4 gap-2" aria-label={m.providers_steps()}>
        {STEP_LABELS.map((getLabel, index) => {
          const label = getLabel();
          const number = index + 1;
          return (
            <li
              key={label}
              className="flex flex-col gap-1.5 text-xs text-muted-foreground aria-[current=step]:font-medium aria-[current=step]:text-foreground"
              aria-current={number === currentStep ? 'step' : undefined}
            >
              <span
                aria-hidden="true"
                className={cn(
                  'h-1 rounded-full transition-colors motion-reduce:transition-none',
                  number <= currentStep ? 'bg-primary' : 'bg-muted',
                )}
              />
              {label}
            </li>
          );
        })}
      </ol>
      {step.kind === 'method' ? (
        <div className="grid gap-3">
          <ChoiceTile
            icon={
              <span className="flex size-9 items-center justify-center rounded-lg border bg-muted/60 text-foreground">
                <RepeatIcon className="size-4" />
              </span>
            }
            title={m.common_subscription()}
            description={m.providers_sign_in_hint()}
            onClick={() =>
              setStep({ kind: 'provider', method: 'subscription' })
            }
          />
          <ChoiceTile
            icon={
              <span className="flex size-9 items-center justify-center rounded-lg border bg-muted/60 text-foreground">
                <KeyRoundIcon className="size-4" />
              </span>
            }
            title={m.common_api_key()}
            description={
              canStoreKeys
                ? m.providers_billing()
                : m.providers_key_unavailable()
            }
            badge={canStoreKeys ? undefined : m.effort_off()}
            disabled={!canStoreKeys}
            onClick={() => setStep({ kind: 'provider', method: 'api-key' })}
          />
        </div>
      ) : null}
      {step.kind === 'provider' ? (
        <>
          {step.method === 'subscription' ? (
            <div className="grid gap-2.5">
              {subscriptionProviderSchema.options.map((provider) => {
                const sub = SUBSCRIPTION_IDENTITY[provider];
                const identity =
                  PROVIDER_IDENTITY[subscriptionFamilyOf(provider)];
                return (
                  <ChoiceTile
                    key={provider}
                    icon={<SubscriptionMark provider={provider} />}
                    accentClass={identity.edgeClass}
                    title={sub.name}
                    description={sub.description}
                    onClick={() =>
                      setStep({
                        kind: 'name',
                        target: { kind: 'subscription', provider },
                      })
                    }
                  />
                );
              })}
            </div>
          ) : (
            <div className="flex flex-col gap-3">
              <div className="grid gap-2.5">
                {supportedApiKeyProviders.map((provider) => {
                  const identity = PROVIDER_IDENTITY[provider];
                  return (
                    <ChoiceTile
                      key={provider}
                      icon={<ProviderMark provider={provider} />}
                      accentClass={identity.edgeClass}
                      title={identity.name}
                      description={identity.apiKeyDescription}
                      onClick={() =>
                        setStep({
                          kind: 'name',
                          target: { kind: 'api-key', provider },
                        })
                      }
                    />
                  );
                })}
              </div>
              {upcomingApiKeyProviders.length === 0 ? null : (
                <p className="rounded-lg border border-dashed bg-muted/25 px-3 py-2 text-xs text-muted-foreground">
                  {upcomingApiKeyProviders
                    .map((provider) => PROVIDER_IDENTITY[provider].name)
                    .join(m.common_and())}{' '}
                  {m.providers_backend_hint()}
                </p>
              )}
            </div>
          )}
          <DialogFooter>
            <BackButton onClick={() => setStep({ kind: 'method' })} />
          </DialogFooter>
        </>
      ) : null}
      {step.kind === 'name' ? (
        <NameStep
          target={step.target}
          initialName={nameDraft}
          startedKeys={startedKeys}
          onBack={(name) => {
            setNameDraft(name);
            setStep({ kind: 'provider', method: step.target.kind });
          }}
          onContinue={(name) => {
            setNameDraft(name);
            if (step.target.kind === 'subscription') {
              const key = `${step.target.provider}:${name}`;
              setStartedKeys((keys) => new Set(keys).add(key));
              setStep({
                kind: 'subscription',
                provider: step.target.provider,
                name,
              });
            } else {
              setStep({
                kind: 'api-key',
                provider: step.target.provider,
                name,
              });
            }
          }}
        />
      ) : null}
      {step.kind === 'subscription' ? (
        <SignInStep
          provider={step.provider}
          name={step.name}
          account={account}
          onBack={() =>
            setStep({
              kind: 'name',
              target: { kind: 'subscription', provider: step.provider },
            })
          }
        />
      ) : null}
      {step.kind === 'api-key' ? (
        step.provider === 'openai_compatible' ? (
          <CompatibleProviderKeyForm
            submit={(baseUrl, secret) =>
              addKey({
                data: {
                  name: step.name,
                  provider: step.provider,
                  baseUrl,
                  secret,
                },
              })
            }
            onBack={() =>
              setStep({
                kind: 'name',
                target: { kind: 'api-key', provider: step.provider },
              })
            }
            onVerified={(created) => {
              if (hasUnknownContextWindows(created)) {
                setStep({ kind: 'context-windows', providerKey: created });
              } else {
                setStep({
                  kind: 'verified',
                  provider: step.provider,
                  name: step.name,
                });
              }
            }}
          />
        ) : (
          <ProviderKeyForm
            provider={step.provider}
            submit={(secret) =>
              addKey({
                data: {
                  name: step.name,
                  provider: step.provider,
                  secret,
                },
              })
            }
            onBack={() =>
              setStep({
                kind: 'name',
                target: { kind: 'api-key', provider: step.provider },
              })
            }
            onVerified={() =>
              setStep({
                kind: 'verified',
                provider: step.provider,
                name: step.name,
              })
            }
          />
        )
      ) : null}
      {step.kind === 'context-windows' ? (
        <ContextWindowsForm
          providerKey={step.providerKey}
          notice={
            <Alert>
              <CircleAlertIcon />
              <AlertTitle>{m.providers_verified()}</AlertTitle>
              <AlertDescription>
                {m.providers_context_windows_required_hint()}
              </AlertDescription>
            </Alert>
          }
          onSaved={() =>
            setStep({
              kind: 'verified',
              provider: step.providerKey.provider,
              name: step.providerKey.name,
            })
          }
          secondaryAction={
            <DialogClose asChild>
              <Button type="button" variant="outline">
                {m.providers_context_windows_skip()}
              </Button>
            </DialogClose>
          }
        />
      ) : null}
      {step.kind === 'verified' ? (
        <>
          <Alert>
            <CircleCheckIcon />
            <AlertTitle>{m.providers_verified()}</AlertTitle>
            <AlertDescription>
              {m.providers_key_saved({
                name: step.name,
                provider: PROVIDER_IDENTITY[step.provider].name,
              })}
            </AlertDescription>
          </Alert>
          <DialogFooter>
            <DoneButton />
          </DialogFooter>
        </>
      ) : null}
    </>
  );
}

const subscriptionNameFormSchema = createSubscriptionAccountRequestSchema.pick({
  name: true,
});
const providerKeyNameFormSchema = zCreateProviderKeyRequestWritable.pick({
  name: true,
});

function NameStep({
  target,
  initialName,
  startedKeys,
  onBack,
  onContinue,
}: {
  target: Target;
  initialName: string;
  startedKeys: ReadonlySet<string>;
  onBack: (name: string) => void;
  onContinue: (name: string) => void;
}) {
  const [rejection, setRejection] = useState<AdminRejection>();
  const queryClient = useQueryClient();
  const add = useServerFn(addSubscription);
  const subscription = target.kind === 'subscription';
  const credentialPrefix = subscription
    ? SUBSCRIPTION_CREDENTIAL_PREFIXES[target.provider]
    : PROVIDER_KEY_CREDENTIAL_PREFIX;

  const form = useAppForm({
    defaultValues: { name: initialName },
    validators: {
      onChange: subscription
        ? subscriptionNameFormSchema
        : providerKeyNameFormSchema,
    },
    onSubmit: async ({ value }) => {
      setRejection(undefined);
      if (
        !subscription ||
        startedKeys.has(`${target.provider}:${value.name}`)
      ) {
        onContinue(value.name);
        return;
      }
      try {
        const outcome = await add({
          data: { name: value.name, provider: target.provider },
        });
        if (outcome.kind === 'rejected') {
          setRejection(
            outcome.code === 'conflict'
              ? { ...outcome, message: m.providers_duplicate() }
              : outcome.code === 'unsupported_capability'
                ? {
                    ...outcome,
                    message: m.providers_unsupported(),
                  }
                : outcome,
          );
          return;
        }
        await queryClient.invalidateQueries({
          queryKey: subscriptionsQuery.queryKey,
        });
        onContinue(outcome.value.name);
      } catch {
        setRejection({
          kind: 'rejected',
          code: 'internal',
          message: m.providers_add_failed(),
        });
      }
    },
  });

  return (
    <form
      className="flex flex-col gap-4"
      onSubmit={(event) => {
        event.preventDefault();
        void form.handleSubmit();
      }}
    >
      <FieldGroup>
        <form.AppField name="name">
          {(field) => (
            <field.TextField
              label={m.common_name()}
              mono
              normalize={normalizeSlugInput}
              invalidMessage={m.profiles_id_error()}
              description={
                <form.Subscribe selector={(state) => state.values.name}>
                  {(name) => (
                    <>
                      {m.providers_profile_ref()}{' '}
                      <code className="font-mono-literal break-all">
                        {credentialPrefix}
                        {name === '' ? '<ad>' : name}
                      </code>
                    </>
                  )}
                </form.Subscribe>
              }
            />
          )}
        </form.AppField>
      </FieldGroup>
      <RejectionAlert rejection={rejection} />
      <DialogFooter>
        <form.Subscribe selector={(state) => state.isSubmitting}>
          {(pending) => (
            <BackButton
              disabled={pending}
              onClick={() => onBack(form.state.values.name)}
            />
          )}
        </form.Subscribe>
        <form.AppForm>
          <form.SubmitButton>{m.live_resume()}</form.SubmitButton>
        </form.AppForm>
      </DialogFooter>
    </form>
  );
}

function SignInStep({
  provider,
  name,
  account,
  onBack,
}: {
  provider: SubscriptionProvider;
  name: string;
  account: SubscriptionAccount | undefined;
  onBack: () => void;
}) {
  const active = account?.status === 'active';

  return (
    <>
      {active ? (
        <Alert>
          <CircleCheckIcon />
          <AlertTitle>{m.providers_signed_in()}</AlertTitle>
          <AlertDescription>{m.providers_connected({ name })}</AlertDescription>
        </Alert>
      ) : account === undefined ? (
        <SignInSteps name={name} provider={provider} login={null} />
      ) : (
        <SubscriptionState account={account} />
      )}
      <DialogFooter>
        {active ? (
          <DoneButton />
        ) : (
          <>
            <BackButton onClick={onBack} />
            <DialogClose asChild>
              <Button>{m.common_close()}</Button>
            </DialogClose>
          </>
        )}
      </DialogFooter>
    </>
  );
}

function ChoiceTile({
  icon,
  title,
  description,
  accentClass,
  badge,
  disabled = false,
  onClick,
}: {
  icon: ReactNode;
  title: string;
  description: string;
  accentClass?: string | undefined;
  badge?: string | undefined;
  disabled?: boolean;
  onClick?: (() => void) | undefined;
}) {
  return (
    <button
      type="button"
      disabled={disabled}
      onClick={onClick}
      className={cn(
        'flex items-start gap-3 rounded-lg border bg-card p-3.5 text-left transition-colors outline-none hover:border-foreground/20 hover:bg-accent/50 disabled:cursor-not-allowed disabled:bg-muted/40 disabled:hover:border-border disabled:hover:bg-muted/40 motion-reduce:transition-none',
        !disabled && accentClass,
      )}
    >
      <span
        aria-hidden="true"
        className={cn('shrink-0', disabled && 'opacity-60 grayscale')}
      >
        {icon}
      </span>
      <span className="flex min-w-0 flex-col gap-0.5">
        <span className="flex flex-wrap items-center gap-2 text-sm font-medium">
          {title}
          {badge === undefined ? null : (
            <Badge variant="secondary">{badge}</Badge>
          )}
        </span>
        <span className="text-xs leading-relaxed text-muted-foreground">
          {description}
        </span>
      </span>
    </button>
  );
}

function BackButton({
  onClick,
  disabled = false,
}: {
  onClick: () => void;
  disabled?: boolean;
}) {
  return (
    <Button
      type="button"
      variant="outline"
      disabled={disabled}
      onClick={onClick}
    >
      {m.common_back()}
    </Button>
  );
}

function DoneButton() {
  return (
    <DialogClose asChild>
      <Button>{m.common_done()}</Button>
    </DialogClose>
  );
}
