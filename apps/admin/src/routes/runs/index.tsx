import { m } from '@/paraglide/messages';
import {
  isTerminalRunStatus,
  runStatusSchema,
  zSessionId,
  type AdminProfile,
  type AdminRun,
  type Application,
  type RunId,
  type SessionId,
} from '@sezzlee/patina-contracts/admin';
import { useQueryClient, useSuspenseQuery } from '@tanstack/react-query';
import { Link, createFileRoute, useNavigate } from '@tanstack/react-router';
import {
  ActivityIcon,
  ChevronDownIcon,
  CopyIcon,
  EyeIcon,
  EllipsisIcon,
  ListFilterIcon,
  ChevronRightIcon,
  RefreshCwIcon,
  SearchIcon,
  XIcon,
} from 'lucide-react';
import { useId, useMemo, useState, type FormEvent } from 'react';
import { Combobox, type ComboboxOption } from '@/components/combobox';
import { toast } from 'sonner';
import {
  RunModel,
  RunStatusLabel,
  connectionKind,
  jobDuration,
  jobCost,
} from '@/components/runs/run-display';
import { isStreamableRunStatus } from '@/components/runs/run-event-sync';
import {
  DropdownMenu,
  DropdownMenuTrigger,
  DropdownMenuContent,
  DropdownMenuGroup,
  DropdownMenuItem,
} from '@/components/ui/dropdown-menu';
import {
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
} from '@/components/ui/collapsible';
import { PageBody, PageHeader } from '@/components/page-header';
import {
  ProviderLogo,
  providerFamilyForModel,
} from '@/components/providers/provider-logo';
import { CancelRunButton } from '@/components/runs/cancel-run-button';
import { RunDetailSheet } from '@/components/runs/run-detail-sheet';
import { Button } from '@/components/ui/button';
import {
  Empty,
  EmptyDescription,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from '@/components/ui/empty';
import {
  FieldGroup,
  Field,
  FieldError,
  FieldLabel,
} from '@/components/ui/field';
import { Input } from '@/components/ui/input';
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { useDocumentVisible, useLiveNow } from '@/hooks/use-live-clock';
import { listAdminRunsQuerySchema } from '@/lib/form-contracts';
import {
  formatRelativeTime,
  formatTimestampWithSeconds,
  formatTokens,
} from '@/lib/format';
import { applicationsQuery, profilesQuery, runsQuery } from '@/queries';

const ALL = '__all__';
const LIVE_REFRESH_MS = 3_000;

const searchShape = listAdminRunsQuerySchema.shape;

const searchSchema = listAdminRunsQuerySchema
  .pick({
    applicationId: true,
    status: true,
    before: true,
    after: true,
    sessionId: true,
    profileId: true,
    model: true,
    createdFrom: true,
    createdTo: true,
  })
  .safeExtend({
    applicationId: searchShape.applicationId.catch(undefined),
    status: searchShape.status.catch(undefined),
    before: searchShape.before.catch(undefined),
    after: searchShape.after.catch(undefined),
    sessionId: searchShape.sessionId.catch(undefined),
    profileId: searchShape.profileId.catch(undefined),
    model: searchShape.model.catch(undefined),
    createdFrom: searchShape.createdFrom.catch(undefined),
    createdTo: searchShape.createdTo.catch(undefined),
  });

type RunsSearch = ReturnType<typeof searchSchema.parse>;

export const Route = createFileRoute('/runs/')({
  validateSearch: searchSchema,
  loaderDeps: ({ search }) => ({
    applicationId: search.applicationId,
    status: search.status,
    before: search.before,
    after: search.after,
    sessionId: search.sessionId,
    profileId: search.profileId,
    model: search.model,
    createdFrom: search.createdFrom,
    createdTo: search.createdTo,
  }),
  loader: ({ context, deps }) =>
    Promise.all([
      context.queryClient.query({ ...runsQuery(deps), staleTime: 'static' }),
      context.queryClient.query({ ...applicationsQuery, staleTime: 'static' }),
      context.queryClient.query({ ...profilesQuery, staleTime: 'static' }),
    ]),
  component: RunsPage,
});

function isoToLocalInput(iso: string | undefined): string {
  if (iso === undefined) return '';
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return '';
  const pad = (value: number) => String(value).padStart(2, '0');
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

function localInputToIso(localValue: string): string | undefined {
  const trimmed = localValue.trim();
  if (trimmed === '') return undefined;
  const date = new Date(trimmed);
  if (Number.isNaN(date.getTime())) return undefined;
  return date.toISOString();
}

function RunsPage() {
  const search = Route.useSearch();
  const navigate = useNavigate({ from: Route.fullPath });
  const queryClient = useQueryClient();
  const { data: applications } = useSuspenseQuery(applicationsQuery);
  const { data: profiles } = useSuspenseQuery(profilesQuery);

  const isVisible = useDocumentVisible();
  const [selectedRun, setSelectedRun] = useState<AdminRun | null>(null);

  const { data: page, isFetching } = useSuspenseQuery({
    ...runsQuery(search),
    refetchInterval: (query) => {
      if (!isVisible) return false;
      const runs = query.state.data?.runs;
      if (runs === undefined) return false;
      return runs.some((run) => isStreamableRunStatus(run.status))
        ? LIVE_REFRESH_MS
        : false;
    },
    refetchIntervalInBackground: false,
  });

  const hasActiveRun = page.runs.some((run) =>
    isStreamableRunStatus(run.status),
  );
  const isLive = isVisible && hasActiveRun;
  const profileNames = useMemo(
    () => new Map(profiles.map(({ id, displayName }) => [id, displayName])),
    [profiles],
  );

  const names = useMemo(
    () => new Map(applications.map(({ id, name }) => [id, name])),
    [applications],
  );

  const initialSheetRun =
    selectedRun === null
      ? undefined
      : (page.runs.find((run) => run.id === selectedRun.id) ?? selectedRun);
  const selectedRunId = selectedRun?.id ?? null;

  function updateFilters(patch: Partial<RunsSearch>) {
    void navigate({
      search: (previous) => ({
        ...previous,
        ...patch,
        before: undefined,
        after: undefined,
      }),
    });
  }

  function clearFilters() {
    void navigate({
      search: {},
    });
  }

  function handleSelectRun(run: AdminRun) {
    setSelectedRun(run);
  }

  const hasFilters =
    search.applicationId !== undefined ||
    search.status !== undefined ||
    search.sessionId !== undefined ||
    search.profileId !== undefined ||
    search.model !== undefined ||
    search.createdFrom !== undefined ||
    search.createdTo !== undefined;

  return (
    <>
      <PageHeader
        title={m.nav_runs()}
        description={m.runs_list_hint()}
        actions={
          <div className="flex items-center gap-2">
            {isLive ? (
              <div
                className="inline-flex h-8 items-center gap-1.5 rounded-lg border bg-card px-2.5 text-xs font-medium"
                aria-live="polite"
              >
                <span
                  aria-hidden="true"
                  className="size-2 animate-pulse rounded-full bg-status-live"
                />
                <span>{m.nav_live()}</span>
                <span className="text-muted-foreground tabular-nums">
                  {m.runs_refresh_interval()}
                </span>
              </div>
            ) : null}
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={isFetching}
              onClick={() => {
                void queryClient.invalidateQueries({ queryKey: ['runs'] });
              }}
            >
              <RefreshCwIcon
                data-icon="inline-start"
                className={isFetching ? 'animate-spin' : undefined}
              />
              {m.common_refresh()}
            </Button>
          </div>
        }
      />
      <PageBody>
        <div className="flex min-w-0 flex-col gap-4">
          <FilterBar
            key={`${search.sessionId ?? ''}|${search.createdFrom ?? ''}|${search.createdTo ?? ''}`}
            applications={applications}
            profiles={profiles}
            search={search}
            hasFilters={hasFilters}
            onPatch={updateFilters}
            onClear={clearFilters}
          />

          {page.runs.length === 0 ? (
            <Empty>
              <EmptyHeader>
                <EmptyMedia variant="icon">
                  <ActivityIcon />
                </EmptyMedia>
                <EmptyTitle>{m.runs_empty()}</EmptyTitle>
                <EmptyDescription>{m.runs_no_matches()}</EmptyDescription>
              </EmptyHeader>
            </Empty>
          ) : (
            <div className="@container overflow-hidden rounded-xl border bg-card">
              <RunsTable
                runs={page.runs}
                names={names}
                profileNames={profileNames}
                selectedRunId={selectedRunId}
                onSelectRun={handleSelectRun}
                onFilterSession={(sessionId) => updateFilters({ sessionId })}
              />
            </div>
          )}

          <div className="flex flex-wrap items-center justify-between gap-2">
            <span className="text-xs text-muted-foreground tabular-nums">
              {m.runs_page_count({ count: page.runs.length })}
              {hasActiveRun ? m.runs_auto_refresh() : ''}
            </span>
            <div className="flex justify-end gap-2">
              {search.before === undefined &&
              search.after === undefined ? null : (
                <Button variant="outline" size="sm" asChild>
                  <Link
                    from={Route.fullPath}
                    search={(previous) => ({
                      ...previous,
                      before: undefined,
                      after: undefined,
                    })}
                  >
                    {m.runs_newest()}
                  </Link>
                </Button>
              )}
              {page.nextBefore === null ? null : (
                <Button variant="outline" size="sm" asChild>
                  <Link
                    from={Route.fullPath}
                    search={(previous) => ({
                      ...previous,
                      before: page.nextBefore ?? undefined,
                      after: undefined,
                    })}
                  >
                    {m.runs_older()}
                  </Link>
                </Button>
              )}
            </div>
          </div>
        </div>
      </PageBody>

      <RunDetailSheet
        runId={selectedRunId}
        run={initialSheetRun}
        applicationName={
          initialSheetRun === undefined
            ? undefined
            : names.get(initialSheetRun.applicationId)
        }
        open={selectedRunId !== null}
        onOpenChange={(open) => {
          if (!open) setSelectedRun(null);
        }}
      />
    </>
  );
}

function FilterBar({
  applications,
  profiles,
  search,
  hasFilters,
  onPatch,
  onClear,
}: {
  applications: Application[];
  profiles: AdminProfile[];
  search: RunsSearch;
  hasFilters: boolean;
  onPatch: (patch: Partial<RunsSearch>) => void;
  onClear: () => void;
}) {
  const sessionInputId = useId();
  const advanced = [
    search.sessionId,
    search.createdFrom,
    search.createdTo,
  ].filter(Boolean).length;
  const fromInputId = useId();
  const toInputId = useId();

  const [sessionDraft, setSessionDraft] = useState(search.sessionId ?? '');
  const [fromDraft, setFromDraft] = useState(() =>
    isoToLocalInput(search.createdFrom),
  );
  const [toDraft, setToDraft] = useState(() =>
    isoToLocalInput(search.createdTo),
  );
  const [sessionError, setSessionError] = useState<string | null>(null);

  const modelOptions: ComboboxOption[] = useMemo(() => {
    const models = new Set<string>();
    for (const profile of profiles) {
      for (const allowed of profile.allowedModels) {
        models.add(allowed);
      }
      const defaultModel = profile.settings.model;
      if (typeof defaultModel === 'string' && defaultModel.length > 0) {
        models.add(defaultModel);
      }
    }
    if (search.model !== undefined && search.model.length > 0) {
      models.add(search.model);
    }
    return Array.from(models)
      .toSorted()
      .map((model) => {
        const family = providerFamilyForModel(model);
        return {
          value: model,
          label: model,
          mono: true,
          leading:
            family === undefined ? undefined : (
              <ProviderLogo provider={family} className="size-3.5" />
            ),
        };
      });
  }, [profiles, search.model]);

  function applyTextFilters(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const trimmedSession = sessionDraft.trim();
    let parsedSession: SessionId | undefined;
    if (trimmedSession !== '') {
      const checked = zSessionId.safeParse(trimmedSession);
      if (!checked.success) {
        setSessionError(m.runs_invalid_session());
        return;
      }
      parsedSession = checked.data;
    }
    setSessionError(null);

    onPatch({
      sessionId: parsedSession,
      createdFrom:
        fromDraft === isoToLocalInput(search.createdFrom)
          ? search.createdFrom
          : localInputToIso(fromDraft),
      createdTo:
        toDraft === isoToLocalInput(search.createdTo)
          ? search.createdTo
          : localInputToIso(toDraft),
    });
  }

  return (
    <Collapsible defaultOpen={advanced > 0} className="flex flex-col gap-3">
      <div className="flex flex-wrap items-center gap-2 max-sm:grid max-sm:grid-cols-2 max-sm:[&>button]:w-full">
        <Select
          value={search.applicationId ?? ALL}
          onValueChange={(value) =>
            onPatch({
              applicationId: applications.find(({ id }) => id === value)?.id,
            })
          }
        >
          <SelectTrigger
            className="w-44"
            aria-label={m.runs_application_filter()}
          >
            <SelectValue className="truncate" />
          </SelectTrigger>
          <SelectContent>
            <SelectGroup>
              <SelectItem value={ALL}>{m.common_all_apps()}</SelectItem>
              {applications.map(({ id, name }) => (
                <SelectItem key={id} value={id}>
                  {name}
                </SelectItem>
              ))}
            </SelectGroup>
          </SelectContent>
        </Select>

        <Select
          value={search.profileId ?? ALL}
          onValueChange={(value) =>
            onPatch({
              profileId:
                value === ALL
                  ? undefined
                  : profiles.find(({ id }) => id === value)?.id,
            })
          }
        >
          <SelectTrigger className="w-40" aria-label={m.runs_profile_filter()}>
            <SelectValue className="truncate" />
          </SelectTrigger>
          <SelectContent>
            <SelectGroup>
              <SelectItem value={ALL}>{m.runs_all_profiles()}</SelectItem>
              {profiles.map(({ id, displayName }) => (
                <SelectItem key={id} value={id}>
                  {displayName} ({id})
                </SelectItem>
              ))}
            </SelectGroup>
          </SelectContent>
        </Select>

        <Select
          value={search.status ?? ALL}
          onValueChange={(value) => {
            const parsed = runStatusSchema.safeParse(value);
            onPatch({
              status: parsed.success ? parsed.data : undefined,
            });
          }}
        >
          <SelectTrigger className="w-40" aria-label={m.runs_status_filter()}>
            <SelectValue className="truncate" />
          </SelectTrigger>
          <SelectContent>
            <SelectGroup>
              <SelectItem value={ALL}>{m.runs_all_statuses()}</SelectItem>
              {runStatusSchema.options.map((option) => (
                <SelectItem key={option} value={option}>
                  <RunStatusLabel status={option} />
                </SelectItem>
              ))}
            </SelectGroup>
          </SelectContent>
        </Select>

        <Combobox
          ariaLabel={m.common_model()}
          className="w-48 max-w-full"
          value={search.model ?? ''}
          onValueChange={(value) =>
            onPatch({ model: value === '' ? undefined : value })
          }
          options={modelOptions}
          placeholder={m.common_all_models()}
          searchPlaceholder={m.common_search_models()}
          clearLabel={m.common_all_models()}
          allowCustom
          customActionLabel={(query) => m.runs_filter_model({ model: query })}
          mono
        />
        <CollapsibleTrigger asChild>
          <Button type="button" variant="outline" className="group">
            {m.runs_more_filters()}
            {advanced ? ` (${advanced})` : null}
            <ChevronDownIcon
              data-icon="inline-end"
              className="transition-transform group-data-[state=open]:rotate-180"
            />
          </Button>
        </CollapsibleTrigger>
        {hasFilters ? (
          <Button type="button" variant="ghost" size="sm" onClick={onClear}>
            <XIcon data-icon="inline-start" />
            {m.common_clear()}
          </Button>
        ) : null}
      </div>
      <CollapsibleContent>
        <form onSubmit={applyTextFilters}>
          <FieldGroup className="grid items-end gap-3 rounded-xl border bg-card p-3 sm:grid-cols-2 xl:grid-cols-[minmax(12rem,1fr)_auto_auto_auto]">
            <Field data-invalid={sessionError !== null ? true : undefined}>
              <FieldLabel htmlFor={sessionInputId} className="text-xs">
                {m.runs_session_id()}
              </FieldLabel>
              <Input
                id={sessionInputId}
                value={sessionDraft}
                onChange={(event) => {
                  setSessionDraft(event.target.value);
                  if (sessionError !== null) setSessionError(null);
                }}
                placeholder={m.runs_session_uuid()}
                aria-invalid={sessionError !== null ? true : undefined}
                className="h-8 font-mono text-xs"
              />
              {sessionError === null ? null : (
                <FieldError>{sessionError}</FieldError>
              )}
            </Field>

            <Field>
              <FieldLabel htmlFor={fromInputId} className="text-xs">
                {m.runs_start_time()}
              </FieldLabel>
              <Input
                id={fromInputId}
                type="datetime-local"
                value={fromDraft}
                onChange={(event) => setFromDraft(event.target.value)}
                className="h-8 text-xs tabular-nums"
              />
            </Field>

            <Field>
              <FieldLabel htmlFor={toInputId} className="text-xs">
                {m.runs_end_time()}
              </FieldLabel>
              <Input
                id={toInputId}
                type="datetime-local"
                value={toDraft}
                onChange={(event) => setToDraft(event.target.value)}
                className="h-8 text-xs tabular-nums"
              />
            </Field>

            <Button type="submit" variant="secondary" size="sm" className="h-8">
              <SearchIcon data-icon="inline-start" />
              {m.runs_apply()}
            </Button>
          </FieldGroup>
        </form>
      </CollapsibleContent>
    </Collapsible>
  );
}

type RowActions = {
  onSelectRun: (run: AdminRun) => void;
  onFilterSession: (sessionId: SessionId) => void;
};

function RunsTable({
  runs,
  names,
  profileNames,
  selectedRunId,
  ...actions
}: RowActions & {
  runs: AdminRun[];
  names: Map<string, string>;
  profileNames: Map<string, string>;
  selectedRunId: RunId | null;
}) {
  const visible = useDocumentVisible();
  const nowMs = useLiveNow(visible);
  return (
    <Table className="@max-[56rem]:block">
      <TableHeader className="@max-[56rem]:sr-only">
        <TableRow>
          <TableHead className="pl-4">{m.common_application()}</TableHead>
          <TableHead>{m.applications_profiles_profile()}</TableHead>
          <TableHead>{m.common_model()}</TableHead>
          <TableHead>{m.common_connection()}</TableHead>
          <TableHead className="text-right">{m.common_duration()}</TableHead>
          <TableHead className="text-right">{m.runs_tokens_cost()}</TableHead>
          <TableHead className="text-right">{m.runs_started()}</TableHead>
          <TableHead className="w-0">
            <span className="sr-only">{m.common_action()}</span>
          </TableHead>
        </TableRow>
      </TableHeader>
      <TableBody className="@max-[56rem]:block">
        {runs.map((run) => (
          <RunRow
            key={run.id}
            run={run}
            application={names.get(run.applicationId) ?? run.applicationId}
            profile={
              run.profileId
                ? (profileNames.get(run.profileId) ?? run.profileId)
                : m.common_none()
            }
            selected={run.id === selectedRunId}
            nowMs={nowMs}
            {...actions}
          />
        ))}
      </TableBody>
    </Table>
  );
}

function RunRow({
  run,
  application,
  profile,
  selected,
  nowMs,
  onSelectRun,
  onFilterSession,
}: RowActions & {
  run: AdminRun;
  application: string;
  profile: string;
  selected: boolean;
  nowMs: number;
}) {
  const { credential, startedAt: started } = run;

  return (
    <TableRow
      data-state={selected ? 'selected' : undefined}
      className="relative cursor-pointer @max-[56rem]:grid @max-[56rem]:grid-cols-2 @max-[56rem]:items-center @max-[56rem]:gap-x-3 @max-[56rem]:p-4 @max-[56rem]:[&>td]:p-0 @max-[56rem]:[&>td]:py-1"
    >
      <TableCell className="pl-4">
        <Link
          to="/runs/$runId"
          params={{ runId: run.id }}
          aria-label={m.runs_open_details({
            id: `${application} · ${run.id.slice(-8)}`,
          })}
          title={run.id}
          className="flex min-w-0 flex-col items-start gap-1 after:absolute after:inset-0"
        >
          <span className="max-w-40 truncate font-medium @max-[56rem]:max-w-full">
            {application}
          </span>
          <span className="text-xs text-muted-foreground">
            <RunStatusLabel status={run.status} />
          </span>
        </Link>
      </TableCell>
      <TableCell>
        <div
          className="flex max-w-40 flex-col gap-0.5 @max-[56rem]:max-w-full"
          title={run.profileId ?? undefined}
        >
          <span className="truncate">
            <span className="hidden text-muted-foreground @max-[56rem]:inline">
              {m.applications_profiles_profile()} ·{' '}
            </span>
            {profile}
          </span>
          {run.profileRevision != null ? (
            <span className="font-mono-literal text-xs text-muted-foreground">
              r{run.profileRevision}
            </span>
          ) : null}
        </div>
      </TableCell>
      <TableCell className="max-w-56 @max-[56rem]:col-span-2 @max-[56rem]:max-w-none">
        <RunModel model={run.model} credential={credential} />
      </TableCell>
      <TableCell>
        {credential ? (
          <div className="flex max-w-40 flex-col gap-0.5 @max-[56rem]:max-w-full">
            <span className="truncate" title={credential.name}>
              {credential.name}
            </span>
            <span className="text-xs whitespace-normal text-muted-foreground">
              {connectionKind(credential)}
            </span>
          </div>
        ) : (
          m.common_unknown()
        )}
      </TableCell>
      <TableCell className="text-right text-xs tabular-nums">
        <span className="hidden text-muted-foreground @max-[56rem]:inline">
          {m.common_duration()} ·{' '}
        </span>
        <span suppressHydrationWarning>{jobDuration(run, started, nowMs)}</span>
      </TableCell>
      <TableCell className="text-right text-xs tabular-nums @max-[56rem]:text-left">
        <div
          className="flex flex-col gap-0.5"
          title={m.runs_token_summary({
            input: formatTokens(run.usage.inputTokens),
            output: formatTokens(run.usage.outputTokens),
          })}
        >
          <span>
            {run.totalTokens === null
              ? m.common_unknown()
              : m.runs_token_count({ count: formatTokens(run.totalTokens) })}
          </span>
          <span className="text-muted-foreground">
            {jobCost(run, credential)}
          </span>
        </div>
      </TableCell>
      <TableCell className="text-right text-xs text-muted-foreground @max-[56rem]:whitespace-normal">
        {started ? (
          <time
            title={formatTimestampWithSeconds(started)}
            dateTime={started}
            suppressHydrationWarning
          >
            <span className="hidden @max-[56rem]:inline">
              {m.runs_started()} ·{' '}
            </span>
            {formatRelativeTime(started, nowMs)}
          </time>
        ) : (
          m.runs_not_started()
        )}
      </TableCell>
      <TableCell className="pr-3 @max-[56rem]:col-span-2">
        <div className="flex items-center justify-end gap-1">
          {!isTerminalRunStatus(run.status) ? (
            <div className="relative">
              <CancelRunButton run={run} />
            </div>
          ) : null}
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <Button
                variant="ghost"
                size="icon-xs"
                className="relative"
                aria-label={m.common_action()}
              >
                <EllipsisIcon />
              </Button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end" className="w-auto">
              <DropdownMenuGroup>
                <DropdownMenuItem onSelect={() => onSelectRun(run)}>
                  <EyeIcon />
                  {m.runs_preview()}
                </DropdownMenuItem>
                <DropdownMenuItem asChild>
                  <Link
                    to="/applications/$applicationId"
                    params={{ applicationId: run.applicationId }}
                  >
                    {m.runs_open_application()}
                  </Link>
                </DropdownMenuItem>
                <DropdownMenuItem
                  onSelect={() => onFilterSession(run.sessionId)}
                >
                  <ListFilterIcon />
                  {m.runs_filter_session()}
                </DropdownMenuItem>
                <DropdownMenuItem
                  onSelect={() =>
                    void navigator.clipboard.writeText(run.id).then(
                      () => toast.success(m.common_copied()),
                      () => toast.error(m.common_action_failed()),
                    )
                  }
                >
                  <CopyIcon />
                  {m.runs_copy_id()}
                </DropdownMenuItem>
              </DropdownMenuGroup>
            </DropdownMenuContent>
          </DropdownMenu>
          <ChevronRightIcon
            aria-hidden
            className="size-4 text-muted-foreground"
          />
        </div>
      </TableCell>
    </TableRow>
  );
}
