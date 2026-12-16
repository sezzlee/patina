import {
  parseSubscriptionCredentialRef,
  type AdminProfile,
  type ApplicationDetail,
} from '@sezzlee/patina-contracts/admin';
import { Link } from '@tanstack/react-router';
import { useServerFn } from '@tanstack/react-start';
import { CircleAlertIcon, CircleCheckIcon, CircleIcon } from 'lucide-react';
import type { ReactNode } from 'react';
import { useProfileConnections } from '@/components/profile/use-profile-connections';
import { Button } from '@/components/ui/button';
import { updateApplication } from '@/functions/applications.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { cn } from '@/lib/utils';
import { m } from '@/paraglide/messages';

type Tone = 'done' | 'todo' | 'problem';

const TONE_ICON = {
  done: <CircleCheckIcon className="size-4 text-status-live" />,
  todo: <CircleIcon className="size-4 text-muted-foreground" />,
  problem: <CircleAlertIcon className="size-4 text-destructive" />,
} satisfies Record<Tone, ReactNode>;

export function ApplicationReadiness({
  application,
  profiles,
  editingSettings,
}: {
  editingSettings: boolean;
  application: Pick<
    ApplicationDetail,
    'id' | 'apiKeys' | 'profileIds' | 'envelope' | 'settingsVersion'
  >;
  profiles: AdminProfile[];
}) {
  const { credentials } = useProfileConnections();
  const usable = new Set(credentials.map(({ reference }) => reference));
  const allowed = profiles.filter(({ id }) =>
    application.profileIds.includes(id),
  );
  const activeKeys = application.apiKeys.filter(
    ({ revokedAt }) => revokedAt === null,
  ).length;
  const needsSubscription = allowed.filter(
    ({ credentialRef }) =>
      parseSubscriptionCredentialRef(credentialRef) !== undefined,
  );
  const subscriptionBlocked =
    needsSubscription.length > 0 && !application.envelope.allowSubscription;
  const brokenConnection = allowed.filter(
    ({ credentialRef }) => credentialRef === null || !usable.has(credentialRef),
  );

  const enable = useAdminChange({
    change: useServerFn(updateApplication),
    invalidates: [['applications']],
    success: m.applications_subscription_enabled(),
  });

  const steps: { tone: Tone; text: ReactNode; action?: ReactNode }[] = [
    {
      tone: activeKeys > 0 ? 'done' : 'todo',
      text:
        activeKeys > 0
          ? m.applications_ready_keys({ count: activeKeys })
          : m.applications_ready_no_keys(),
      action:
        activeKeys > 0 ? undefined : (
          <Button variant="outline" size="sm" asChild>
            <Link to="." hash="keys">
              {m.applications_ready_create_key()}
            </Link>
          </Button>
        ),
    },
    {
      tone: allowed.length > 0 ? 'done' : 'todo',
      text:
        allowed.length > 0
          ? m.applications_ready_profiles({ count: allowed.length })
          : m.applications_ready_no_profiles(),
      action:
        allowed.length > 0 ? undefined : (
          <Button variant="outline" size="sm" asChild>
            <Link to="." hash="profiles">
              {m.applications_ready_choose_profile()}
            </Link>
          </Button>
        ),
    },
  ];
  if (subscriptionBlocked) {
    steps.push({
      tone: 'problem',
      text: m.applications_ready_subscription_blocked({
        names: needsSubscription
          .map(({ displayName }) => displayName)
          .join(', '),
      }),
      action: editingSettings ? (
        <Button variant="outline" size="sm" asChild>
          <Link to="." hash="permissions">
            {m.applications_section_permissions()}
          </Link>
        </Button>
      ) : (
        <Button
          size="sm"
          disabled={enable.isPending}
          onClick={() =>
            enable.mutate({
              data: {
                applicationId: application.id,
                update: {
                  envelope: {
                    ...application.envelope,
                    allowSubscription: true,
                  },
                  expectedSettingsVersion: application.settingsVersion,
                },
              },
            })
          }
        >
          {m.applications_ready_allow_subscription()}
        </Button>
      ),
    });
  }
  for (const profile of brokenConnection) {
    steps.push({
      tone: 'problem',
      text: m.applications_ready_broken_connection({
        name: profile.displayName,
      }),
      action: (
        <Button variant="outline" size="sm" asChild>
          <Link to="/profiles/$profileId" params={{ profileId: profile.id }}>
            {m.applications_ready_open_profile()}
          </Link>
        </Button>
      ),
    });
  }

  const ready =
    activeKeys > 0 &&
    allowed.some(
      ({ credentialRef }) =>
        credentialRef !== null &&
        usable.has(credentialRef) &&
        (application.envelope.allowSubscription ||
          parseSubscriptionCredentialRef(credentialRef) === undefined),
    );
  const partial = ready && (subscriptionBlocked || brokenConnection.length > 0);

  return (
    <section
      aria-labelledby="readiness-title"
      className={cn(
        'mt-6 rounded-xl border bg-card p-4',
        (!ready || partial) && 'border-amber-500/40',
      )}
    >
      <h2 id="readiness-title" className="text-sm font-semibold">
        {partial
          ? m.applications_partial_title()
          : ready
            ? m.applications_ready_title()
            : m.applications_not_ready_title()}
      </h2>
      <p className="mt-0.5 text-sm text-muted-foreground">
        {partial
          ? m.applications_partial_help()
          : ready
            ? m.applications_ready_help()
            : m.applications_not_ready_help()}
      </p>
      <ul className="mt-3 flex flex-col divide-y">
        {steps.map((step, index) => (
          <li key={index} className="flex items-center gap-3 py-2.5">
            {TONE_ICON[step.tone]}
            <span className="mr-auto text-sm">{step.text}</span>
            {step.action}
          </li>
        ))}
      </ul>
    </section>
  );
}
