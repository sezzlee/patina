import { m } from '@/paraglide/messages';
import {
  isTerminalRunStatus,
  runStatusSchema,
  zSessionId,
  type AdminProfile,
  type AdminRun,
  type Application,
  type RunId,
  type RunStatus,
  type SessionId,
} from '@sezzlee/patina-contracts/admin';
import { useQueryClient, useSuspenseQuery } from '@tanstack/react-query';
import { Link, createFileRoute, useNavigate } from '@tanstack/react-router';
import { cn } from 'cn';
import {
  ActivityIcon,
  ArrowUpRightIcon,
  ChevronRightIcon,
  RefreshCwIcon,
  SearchIcon,
  XIcon,
} from 'lucide-react';
import { useId, useMemo, useState, type FormEvent } from 'react';
import { Combobox, type ComboboxOption } from '@/components/combobox';
import { CopyButton } from '@/components/copy-button';
import { PageBody, PageHeader } from '@/components/page-header';
import {
  ProviderLogo,
  providerFamilyForModel,
} from '@/components/providers/provider-logo';
import {
  RUN_STATUS_LABEL,
  RunStatusBadge,
} from '@/components/run-status-badge';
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
import { Field, FieldError, FieldLabel } from '@/components/ui/field';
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
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from '@/components/ui/tooltip';
import { useDocumentVisible, useLiveNow } from '@/hooks/use-live-clock';
import { listAdminRunsQuerySchema } from '@/lib/form-contracts';
import {
  formatElapsedMs,
  formatRelativeTime,
  formatTimestampWithSeconds,
  formatTokens,
  formatUsdTotal,
  shortId,
} from '@/lib/format';
import { applicationsQuery, profilesQuery, runsQuery } from '@/queries';

const ALL = 'all';
const LIVE_REFRESH_MS = 3_000;

const QUICK_STATUS_FILTERS: readonly RunStatus[] = [
  'running',
  'queued',
  'needs_attention',
  'failed',
  'succeeded',
  'cancelled',
];

function isActiveRunStatus(status: RunStatus): boolean {
  return (
    status === 'queued' ||
    status === 'running' ||
    status === 'waiting_approval' ||
    status === 'waiting_mcp_task' ||
    status === 'recovering'
  );
}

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
      return runs.some((run) => isActiveRunStatus(run.status))
        ? LIVE_REFRESH_MS
        : false;
    },
    refetchIntervalInBackground: false,
  });

  const hasActiveRun = page.runs.some((run) => isActiveRunStatus(run.status));
  const isLive = isVisible && hasActiveRun;
  const nowMs = useLiveNow(isLive);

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
        title={m.common_runs()}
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
              onClick={() =>
                void queryClient.invalidateQueries({ queryKey: ['runs'] })
              }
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
        <div className="flex flex-col gap-3">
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
            <div className="overflow-hidden rounded-xl border bg-card">
              <RunsTable
                runs={page.runs}
                names={names}
                nowMs={nowMs}
                selectedRunId={selectedRunId}
                onSelectRun={handleSelectRun}
                onFilterSession={(sessionId) => updateFilters({ sessionId })}
              />
            </div>
          )}

          <div className="flex items-center justify-between gap-2">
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
  const modelInputId = useId();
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
      createdFrom: localInputToIso(fromDraft),
      createdTo: localInputToIso(toDraft),
    });
  }

  return (
    <div className="flex flex-col gap-3 rounded-xl border bg-card p-3">
      <div className="flex flex-wrap items-center gap-2">
        <fieldset className="flex flex-wrap items-center gap-1.5 border-0 p-0">
          <legend className="sr-only">{m.runs_quick_filters()}</legend>
          <Button
            type="button"
            size="xs"
            variant={search.status === undefined ? 'default' : 'outline'}
            aria-pressed={search.status === undefined}
            onClick={() => onPatch({ status: undefined })}
          >
            {m.common_all()}
          </Button>
          {QUICK_STATUS_FILTERS.map((option) => {
            const active = search.status === option;
            return (
              <Button
                key={option}
                type="button"
                size="xs"
                variant={active ? 'default' : 'outline'}
                aria-pressed={active}
                onClick={() =>
                  onPatch({
                    status: active ? undefined : option,
                  })
                }
              >
                {RUN_STATUS_LABEL[option]}
              </Button>
            );
          })}
        </fieldset>

        <div className="ml-auto flex flex-wrap items-center gap-2">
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
              <SelectValue />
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
            <SelectTrigger
              className="w-40"
              aria-label={m.runs_profile_filter()}
            >
              <SelectValue />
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
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectGroup>
                <SelectItem value={ALL}>{m.runs_all_statuses()}</SelectItem>
                {runStatusSchema.options.map((option) => (
                  <SelectItem key={option} value={option}>
                    {RUN_STATUS_LABEL[option]}
                  </SelectItem>
                ))}
              </SelectGroup>
            </SelectContent>
          </Select>

          {hasFilters ? (
            <Button type="button" variant="ghost" size="sm" onClick={onClear}>
              <XIcon data-icon="inline-start" />
              {m.common_clear()}
            </Button>
          ) : null}
        </div>
      </div>

      <form
        onSubmit={applyTextFilters}
        className="grid grid-cols-1 items-end gap-2.5 border-t pt-2.5 sm:grid-cols-2 lg:grid-cols-[1.2fr_1fr_1fr_1fr_auto]"
      >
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
          <FieldLabel htmlFor={modelInputId} className="text-xs">
            {m.common_model()}
          </FieldLabel>
          <Combobox
            id={modelInputId}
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
      </form>
    </div>
  );
}

function RunsTable({
  runs,
  names,
  nowMs,
  selectedRunId,
  onSelectRun,
  onFilterSession,
}: {
  runs: AdminRun[];
  names: Map<Application['id'], string>;
  nowMs: number;
  selectedRunId: RunId | null;
  onSelectRun: (run: AdminRun) => void;
  onFilterSession: (sessionId: SessionId) => void;
}) {
  return (
    <Table>
      <TableHeader>
        <TableRow>
          <TableHead scope="col">{m.common_status()}</TableHead>
          <TableHead scope="col">{m.runs_app_model()}</TableHead>
          <TableHead scope="col">{m.runs_id()}</TableHead>
          <TableHead scope="col">{m.runs_session()}</TableHead>
          <TableHead scope="col">{m.common_created()}</TableHead>
          <TableHead scope="col" className="text-right">
            {m.common_duration()}
          </TableHead>
          <TableHead scope="col" className="text-right">
            {m.runs_tokens_cost()}
          </TableHead>
          <TableHead scope="col" className="text-right">
            {m.common_action()}
          </TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {runs.map((run) => {
          const active =
            run.finishedAt === null && isActiveRunStatus(run.status);
          const durationMs =
            run.durationMs !== null && !active
              ? run.durationMs
              : Math.max(
                  0,
                  (run.finishedAt === null
                    ? nowMs
                    : new Date(run.finishedAt).getTime()) -
                    new Date(run.createdAt).getTime(),
                );
          const selected = run.id === selectedRunId;

          return (
            <TableRow
              key={run.id}
              data-state={selected ? 'selected' : undefined}
              className="cursor-pointer"
              onClick={() => onSelectRun(run)}
            >
              <TableCell>
                <div className="flex flex-col items-start gap-1">
                  <RunStatusBadge status={run.status} />
                  {run.failureCode === null ? null : (
                    <span className="max-w-44 truncate font-mono text-[11px] text-destructive">
                      {run.failureCode}
                    </span>
                  )}
                  {run.failureCode === null && run.attention !== null ? (
                    <span className="max-w-44 truncate font-mono text-[11px] text-destructive">
                      {run.attention}
                    </span>
                  ) : null}
                  {run.gatewayApproval === undefined ? null : (
                    <span className="max-w-44 truncate font-mono text-[11px] text-muted-foreground">
                      {m.runs_approval_label()} {shortId(run.gatewayApproval)}
                    </span>
                  )}
                </div>
              </TableCell>
              <TableCell>
                <div className="flex flex-col gap-0.5">
                  <Link
                    to="/applications/$applicationId"
                    params={{ applicationId: run.applicationId }}
                    className="font-medium underline-offset-4 hover:underline"
                    onClick={(event) => event.stopPropagation()}
                  >
                    {names.get(run.applicationId) ?? run.applicationId}
                  </Link>
                  <span className="max-w-56 truncate text-xs text-muted-foreground">
                    <span className="font-mono">{run.profileId}</span>
                    {run.model === null ? null : (
                      <>
                        {' '}
                        · <span className="font-mono">{run.model}</span>
                      </>
                    )}
                  </span>
                </div>
              </TableCell>
              <TableCell>
                <div className="flex items-center gap-1">
                  <Tooltip>
                    <TooltipTrigger asChild>
                      <Link
                        to="/runs/$runId"
                        params={{ runId: run.id }}
                        className="rounded px-1 py-0.5 font-mono text-xs font-medium underline-offset-4 hover:underline focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                        aria-label={m.runs_open_details({
                          id: shortId(run.id),
                        })}
                        onClick={(event) => event.stopPropagation()}
                      >
                        {shortId(run.id)}
                      </Link>
                    </TooltipTrigger>
                    <TooltipContent>
                      <span className="font-mono">{run.id}</span>
                    </TooltipContent>
                  </Tooltip>
                  <CopyButton
                    value={run.id}
                    label={m.runs_copy_id()}
                    size="icon-xs"
                    stopPropagation
                  />
                </div>
              </TableCell>
              <TableCell>
                <Tooltip>
                  <TooltipTrigger asChild>
                    <button
                      type="button"
                      className="rounded px-1 py-0.5 font-mono text-xs text-muted-foreground underline-offset-4 hover:text-foreground hover:underline focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                      aria-label={m.runs_filter_by_session({
                        id: shortId(run.sessionId),
                      })}
                      onClick={(event) => {
                        event.stopPropagation();
                        onFilterSession(run.sessionId);
                      }}
                    >
                      {shortId(run.sessionId)}
                    </button>
                  </TooltipTrigger>
                  <TooltipContent>
                    <span className="font-mono">{run.sessionId}</span>
                  </TooltipContent>
                </Tooltip>
              </TableCell>
              <TableCell className="text-xs text-muted-foreground">
                <Tooltip>
                  <TooltipTrigger asChild>
                    <time
                      dateTime={run.createdAt}
                      className="tabular-nums"
                      suppressHydrationWarning
                    >
                      {formatRelativeTime(run.createdAt, nowMs)}
                    </time>
                  </TooltipTrigger>
                  <TooltipContent>
                    {formatTimestampWithSeconds(run.createdAt)}
                  </TooltipContent>
                </Tooltip>
              </TableCell>
              <TableCell className="text-right text-xs tabular-nums">
                <span
                  className={cn(
                    active
                      ? 'font-medium text-foreground'
                      : 'text-muted-foreground',
                  )}
                  suppressHydrationWarning
                >
                  {formatElapsedMs(durationMs)}
                </span>
              </TableCell>
              <TableCell className="text-right text-xs tabular-nums">
                <div className="flex flex-col items-end gap-0.5">
                  <span className="text-muted-foreground">
                    {formatTokens(run.usage.inputTokens)} /{' '}
                    {formatTokens(run.usage.outputTokens)}
                  </span>
                  <span className="font-mono text-[11px] text-muted-foreground">
                    {run.totalCostUsd === null
                      ? 'bilinmiyor'
                      : formatUsdTotal(run.totalCostUsd)}
                  </span>
                </div>
              </TableCell>
              <TableCell className="text-right">
                <div className="flex items-center justify-end gap-1">
                  {isTerminalRunStatus(run.status) ? null : (
                    <CancelRunButton run={run} stopPropagation />
                  )}
                  <Tooltip>
                    <TooltipTrigger asChild>
                      <Button
                        variant="ghost"
                        size="icon-xs"
                        asChild
                        aria-label={m.runs_open({ id: shortId(run.id) })}
                        onClick={(event) => event.stopPropagation()}
                      >
                        <Link
                          to="/runs/$runId"
                          params={{ runId: run.id }}
                          aria-label={m.runs_open({ id: shortId(run.id) })}
                        >
                          <ArrowUpRightIcon aria-hidden="true" />
                        </Link>
                      </Button>
                    </TooltipTrigger>
                    <TooltipContent>{m.runs_open_page()}</TooltipContent>
                  </Tooltip>
                  <Tooltip>
                    <TooltipTrigger asChild>
                      <Button
                        type="button"
                        variant="ghost"
                        size="icon-xs"
                        aria-label={m.runs_quick_preview({
                          id: shortId(run.id),
                        })}
                        onClick={(event) => {
                          event.stopPropagation();
                          onSelectRun(run);
                        }}
                      >
                        <ChevronRightIcon />
                      </Button>
                    </TooltipTrigger>
                    <TooltipContent>{m.runs_preview()}</TooltipContent>
                  </Tooltip>
                </div>
              </TableCell>
            </TableRow>
          );
        })}
      </TableBody>
    </Table>
  );
}
