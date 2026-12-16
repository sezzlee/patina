import { m } from '@/paraglide/messages';
import type {
  SubscriptionAccount,
  SubscriptionProvider,
} from '@sezzlee/patina-contracts/admin';
import { useSuspenseQuery } from '@tanstack/react-query';
import { useServerFn } from '@tanstack/react-start';
import { ExternalLinkIcon } from 'lucide-react';
import { useEffect, useState, type ReactNode } from 'react';
import { CopyButton } from '@/components/copy-button';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Spinner } from '@/components/ui/spinner';
import { submitSubscriptionLoginCallback } from '@/functions/subscriptions.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { formatTimestamp } from '@/lib/format';
import { subscriptionsQuery } from '@/queries';
import { SUBSCRIPTION_PROVIDER_LABEL } from './provider-logo';

// A worker usually gets the code in seconds. A longer wait can mean no
// running worker holds the subscription key.
const SLOW_CODE_MS = 20_000;

export function useSubscriptions() {
  return useSuspenseQuery({
    ...subscriptionsQuery,
    refetchInterval: (query) =>
      query.state.data?.some(
        ({ status, refreshRequested }) =>
          status === 'awaiting_login' ||
          (status === 'active' && refreshRequested),
      )
        ? 3_000
        : false,
  });
}

export function SignInSteps({
  name,
  provider,
  login,
}: {
  name: string;
  provider: SubscriptionProvider;
  login: SubscriptionAccount['login'];
}) {
  if (login === null) return <PreparingCode provider={provider} />;
  if (login.kind === 'paste') {
    return (
      <PasteSignIn
        key={login.verificationUrl}
        name={name}
        provider={provider}
        login={login}
      />
    );
  }
  const providerLabel = SUBSCRIPTION_PROVIDER_LABEL[provider];
  const hasUserCode = login.userCode !== null;
  return (
    <ol className="flex flex-col gap-4 text-sm">
      <Step
        number={1}
        title={m.providers_open_login({ provider: providerLabel })}
      >
        <Button variant="outline" size="sm" asChild>
          <a href={login.verificationUrl} target="_blank" rel="noreferrer">
            {new URL(login.verificationUrl).host}
            <ExternalLinkIcon data-icon="inline-end" />
          </a>
        </Button>
      </Step>
      {login.userCode === null ? null : (
        <Step number={2} title={m.providers_enter_code()}>
          <div className="flex items-center gap-1">
            <code className="rounded-md bg-muted px-3 py-1.5 font-mono text-lg font-semibold tracking-widest">
              {login.userCode}
            </code>
            <CopyButton
              value={login.userCode}
              label={m.providers_copy_code()}
            />
          </div>
        </Step>
      )}
      <Step number={hasUserCode ? 3 : 2} title={m.providers_confirm()}>
        <p className="text-muted-foreground">
          {m.providers_auto_update()}{' '}
          {m.providers_expires({
            item: hasUserCode ? m.providers_code() : m.providers_link(),
            time: formatTimestamp(login.expiresAt),
          })}
        </p>
      </Step>
    </ol>
  );
}

const PASTE_STEPS: Record<
  Exclude<SubscriptionProvider, 'chatgpt'>,
  { account: string; copyTitle: string; copyHint: string; field: string }
> = {
  antigravity: {
    account: 'Google',
    get copyTitle() {
      return m.providers_copy_address();
    },
    get copyHint() {
      return m.providers_localhost();
    },
    get field() {
      return m.providers_callback();
    },
  },
  claude: {
    account: 'Claude',
    get copyTitle() {
      return m.providers_copy_shown();
    },
    get copyHint() {
      return m.providers_copy_claude();
    },
    get field() {
      return m.providers_claude_code();
    },
  },
};

function PasteSignIn({
  name,
  provider,
  login,
}: {
  name: string;
  provider: SubscriptionProvider;
  login: NonNullable<SubscriptionAccount['login']>;
}) {
  const steps = PASTE_STEPS[provider === 'claude' ? 'claude' : 'antigravity'];
  const [callback, setCallback] = useState('');
  const submitCallback = useServerFn(submitSubscriptionLoginCallback);
  const submit = useAdminChange({
    change: submitCallback,
    invalidates: [subscriptionsQuery.queryKey],
    success: m.providers_submitted(),
    onDone: () => setCallback(''),
  });
  return (
    <ol className="flex flex-col gap-4 text-sm">
      <Step
        number={1}
        title={m.providers_open_link({ account: steps.account })}
      >
        <Button variant="outline" size="sm" asChild>
          <a href={login.verificationUrl} target="_blank" rel="noreferrer">
            {new URL(login.verificationUrl).host}
            <ExternalLinkIcon data-icon="inline-end" />
          </a>
        </Button>
      </Step>
      <Step number={2} title={steps.copyTitle}>
        <p className="text-muted-foreground">{steps.copyHint}</p>
      </Step>
      <Step number={3} title={m.providers_paste()}>
        <form
          className="flex w-full flex-wrap gap-2"
          onSubmit={(event) => {
            event.preventDefault();
            submit.mutate({ data: { name, callback } });
          }}
        >
          <Input
            aria-label={steps.field}
            autoComplete="off"
            spellCheck={false}
            maxLength={4096}
            value={callback}
            onChange={(event) => setCallback(event.target.value)}
          />
          <Button
            size="sm"
            type="submit"
            disabled={!callback.trim() || submit.isPending}
          >
            {submit.isPending ? <Spinner data-icon="inline-start" /> : null}
            {m.common_submit()}
          </Button>
        </form>
        <p className="text-muted-foreground">
          {m.providers_link_expires({ time: formatTimestamp(login.expiresAt) })}
        </p>
      </Step>
    </ol>
  );
}

function Step({
  number,
  title,
  children,
}: {
  number: number;
  title: string;
  children: ReactNode;
}) {
  return (
    <li className="flex gap-3">
      <Badge variant="outline" className="size-6 shrink-0 rounded-full">
        {number}
      </Badge>
      <div className="flex flex-col items-start gap-2">
        <span className="font-medium">{title}</span>
        {children}
      </div>
    </li>
  );
}

function PreparingCode({ provider }: { provider: SubscriptionProvider }) {
  const [slow, setSlow] = useState(false);
  useEffect(() => {
    const timer = setTimeout(() => setSlow(true), SLOW_CODE_MS);
    return () => clearTimeout(timer);
  }, []);
  const providerLabel = SUBSCRIPTION_PROVIDER_LABEL[provider];
  const slowMessage =
    provider === 'antigravity'
      ? m.providers_no_link()
      : m.providers_no_details();

  return (
    <Alert>
      <Spinner />
      <AlertTitle>{m.providers_preparing()}</AlertTitle>
      <AlertDescription>
        {slow
          ? slowMessage
          : m.providers_requesting({ provider: providerLabel })}
      </AlertDescription>
    </Alert>
  );
}
