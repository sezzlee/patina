import { m } from '@/paraglide/messages';
import type {
  AdminRunDetail,
  AdminRunEvent,
} from '@sezzlee/patina-contracts/admin';
import { cn } from 'cn';
import {
  AlertTriangleIcon,
  BanIcon,
  CheckCircle2Icon,
  ChevronDownIcon,
  ChevronRightIcon,
  CircleAlertIcon,
  ClockIcon,
  CpuIcon,
  ExternalLinkIcon,
  FileTextIcon,
  GlobeIcon,
  HourglassIcon,
  LoaderCircleIcon,
  PauseCircleIcon,
  PlayIcon,
  RefreshCwIcon,
  WrenchIcon,
  XCircleIcon,
  type LucideIcon,
} from 'lucide-react';
import { useMemo, useState } from 'react';
import { CopyButton } from '@/components/copy-button';
import { isWebUrl, prettyJson } from '@/components/runs/run-payload-format';
import {
  buildTimelineEntries,
  formatOffsetFromStart,
  type TimelineCategory,
  type TimelineEntry,
  type ToolOutcomeValue,
} from '@/components/runs/run-timeline';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Skeleton } from '@/components/ui/skeleton';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group';
import type { StreamConnectionState } from '@/hooks/use-run-event-stream';
import {
  formatNumber,
  formatElapsedMs,
  formatTimestampWithSeconds,
} from '@/lib/format';

type FilterMode = 'all' | TimelineCategory;

const FILTER_OPTIONS: Array<{ value: FilterMode; label: string }> = [
  {
    value: 'all',
    get label() {
      return m.common_all();
    },
  },
  {
    value: 'tool',
    get label() {
      return m.profiles_tools_label();
    },
  },
  {
    value: 'wait',
    get label() {
      return m.timeline_wait();
    },
  },
  {
    value: 'model',
    get label() {
      return m.timeline_model();
    },
  },
  {
    value: 'output',
    get label() {
      return m.timeline_text();
    },
  },
  {
    value: 'status',
    get label() {
      return m.common_status();
    },
  },
];

function StreamStateBadge({
  connection,
}: {
  connection: StreamConnectionState;
}) {
  switch (connection.kind) {
    case 'live':
      return (
        <Badge variant="outline" className="gap-1.5">
          <span
            aria-hidden="true"
            className="size-2 animate-pulse rounded-full bg-status-live"
          />
          {m.timeline_live()}
        </Badge>
      );
    case 'connecting':
      return (
        <Badge variant="secondary">
          <LoaderCircleIcon
            aria-hidden="true"
            data-icon="inline-start"
            className="animate-spin"
          />
          {m.timeline_connecting()}
        </Badge>
      );
    case 'reconnecting':
      return (
        <Badge variant="secondary">
          <RefreshCwIcon
            aria-hidden="true"
            data-icon="inline-start"
            className="animate-spin"
          />
          {m.timeline_reconnecting({ attempt: connection.attempt })}
        </Badge>
      );
    case 'paused':
      return (
        <Badge variant="outline">
          <PauseCircleIcon aria-hidden="true" data-icon="inline-start" />
          {m.timeline_paused()}
        </Badge>
      );
    case 'ended':
    case 'cursor_expired':
    case 'error':
      return null;
    default: {
      const _exhaustive: never = connection;
      return _exhaustive;
    }
  }
}

export function RunTimelineView({
  run,
  events,
  connection,
  nowMs,
  hasMorePages,
  loadingMore,
  loadError,
  loading,
  onRetryLoad,
  onLoadMore,
  onRetryStream,
}: {
  run: AdminRunDetail;
  events: AdminRunEvent[];
  connection: StreamConnectionState;
  nowMs: number;
  hasMorePages: boolean;
  loadingMore: boolean;
  loadError: boolean;
  loading: boolean;
  onRetryLoad: () => void;
  onLoadMore: () => void;
  onRetryStream: () => void;
}) {
  const [filter, setFilter] = useState<FilterMode>('all');
  const [expandedIds, setExpandedIds] = useState<Set<string>>(() => new Set());

  const originIso = run.startedAt ?? run.createdAt;
  const entries = useMemo(
    () => buildTimelineEntries({ run, events }),
    [run, events],
  );

  const visibleEntries = useMemo(
    () =>
      filter === 'all'
        ? entries
        : entries.filter((entry) => entry.category === filter),
    [entries, filter],
  );

  function toggleExpanded(id: string) {
    setExpandedIds((prev) => {
      const next = new Set(prev);
      if (next.has(id)) {
        next.delete(id);
      } else {
        next.add(id);
      }
      return next;
    });
  }

  const allExpanded =
    visibleEntries.length > 0 &&
    visibleEntries.every((entry) => expandedIds.has(entry.id));

  function toggleAll() {
    if (allExpanded) {
      setExpandedIds(new Set());
    } else {
      setExpandedIds(new Set(visibleEntries.map((entry) => entry.id)));
    }
  }

  return (
    <div className="flex min-w-0 flex-col gap-3">
      <div className="flex flex-wrap items-center gap-2">
        <span className="text-xs text-muted-foreground tabular-nums">
          {m.timeline_count({ count: formatNumber(events.length) })}
        </span>
        <StreamStateBadge connection={connection} />
        {visibleEntries.length ? (
          <Button
            type="button"
            variant="ghost"
            size="xs"
            className="ml-auto"
            onClick={toggleAll}
          >
            {allExpanded ? m.timeline_collapse() : m.timeline_expand()}
          </Button>
        ) : null}
      </div>
      {loadError ? (
        <Alert variant="destructive">
          <CircleAlertIcon />
          <AlertDescription>
            {m.runs_events_error()}{' '}
            <Button
              variant="outline"
              size="xs"
              disabled={loadingMore}
              onClick={onRetryLoad}
            >
              {m.common_retry()}
            </Button>
          </AlertDescription>
        </Alert>
      ) : null}
      {connection.kind === 'cursor_expired' || run.eventsPurged ? (
        <Alert variant="destructive">
          <AlertTriangleIcon />
          <AlertTitle>{m.timeline_history_expired()}</AlertTitle>
          <AlertDescription>{m.runs_history_expired()}</AlertDescription>
        </Alert>
      ) : null}

      {connection.kind === 'error' ? (
        <Alert variant="destructive">
          <CircleAlertIcon />
          <AlertTitle>{m.timeline_disconnected()}</AlertTitle>
          <AlertDescription className="flex flex-wrap items-center justify-between gap-2">
            <span>{m.runs_stream_failed()}</span>
            <Button
              type="button"
              variant="outline"
              size="xs"
              onClick={onRetryStream}
            >
              {m.timeline_reconnect()}
            </Button>
          </AlertDescription>
        </Alert>
      ) : null}

      <ToggleGroup
        type="single"
        size="sm"
        spacing={1}
        className="flex-wrap"
        aria-label={m.runs_activity()}
        value={filter}
        onValueChange={(value) => {
          const option = FILTER_OPTIONS.find((item) => item.value === value);
          if (option) setFilter(option.value);
        }}
      >
        {FILTER_OPTIONS.map((option) => (
          <ToggleGroupItem key={option.value} value={option.value}>
            {option.label}
          </ToggleGroupItem>
        ))}
      </ToggleGroup>

      {loading && events.length === 0 ? (
        <Skeleton className="h-20" />
      ) : visibleEntries.length === 0 ? (
        <p className="rounded-lg border border-dashed px-3 py-8 text-center text-xs text-muted-foreground">
          {events.length === 0
            ? run.eventsPurged
              ? m.timeline_cleared()
              : m.timeline_empty()
            : m.timeline_no_matches()}
        </p>
      ) : (
        <ol className="flex flex-col divide-y overflow-hidden rounded-lg border">
          {visibleEntries.map((entry) => (
            <TimelineRow
              key={entry.id}
              entry={entry}
              originIso={originIso}
              nowMs={nowMs}
              expanded={expandedIds.has(entry.id)}
              onToggle={() => toggleExpanded(entry.id)}
            />
          ))}
        </ol>
      )}

      {hasMorePages && !loadError ? (
        <div className="flex justify-center pt-1">
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={loadingMore}
            onClick={onLoadMore}
          >
            {loadingMore ? (
              <LoaderCircleIcon
                data-icon="inline-start"
                className="animate-spin"
              />
            ) : null}
            {m.timeline_more()}
          </Button>
        </div>
      ) : null}
    </div>
  );
}

function toolOutcomeMeta(outcome: ToolOutcomeValue | 'pending'): {
  label: string;
  variant: 'default' | 'secondary' | 'destructive' | 'outline';
  icon: LucideIcon;
} {
  switch (outcome) {
    case 'succeeded':
      return {
        label: m.status_succeeded(),
        variant: 'secondary',
        icon: CheckCircle2Icon,
      };
    case 'failed':
      return {
        label: m.status_failed(),
        variant: 'destructive',
        icon: XCircleIcon,
      };
    case 'rejected':
      return {
        label: m.timeline_rejected(),
        variant: 'destructive',
        icon: BanIcon,
      };
    case 'uncertain':
      return {
        label: m.timeline_unknown(),
        variant: 'destructive',
        icon: AlertTriangleIcon,
      };
    case 'pending':
      return {
        label: m.status_running(),
        variant: 'outline',
        icon: LoaderCircleIcon,
      };
    default: {
      const _exhaustive: never = outcome;
      return _exhaustive;
    }
  }
}

function decisionBadge(decision: string | null): {
  label: string;
  variant: 'default' | 'secondary' | 'destructive' | 'outline';
} {
  switch (decision) {
    case 'approve':
    case 'approve_always':
    case 'approved':
      return { label: m.runs_approved(), variant: 'secondary' };
    case 'accept':
    case 'answer':
    case 'submitted':
      return { label: m.runs_answered(), variant: 'secondary' };
    case 'decline':
    case 'declined':
    case 'revoked':
      return { label: m.timeline_rejected(), variant: 'destructive' };
    case 'expired':
      return { label: m.runs_expired(), variant: 'destructive' };
    case 'terminated':
    case 'cancel':
    case 'run_cancelled':
    case 'cancelled':
      return { label: m.timeline_canceled(), variant: 'destructive' };
    case null:
      return { label: m.timeline_waiting(), variant: 'outline' };
    default:
      return { label: m.runs_completed(), variant: 'outline' };
  }
}

function TimelineRow({
  entry,
  originIso,
  nowMs,
  expanded,
  onToggle,
}: {
  entry: TimelineEntry;
  originIso: string;
  nowMs: number;
  expanded: boolean;
  onToggle: () => void;
}) {
  const offset = formatOffsetFromStart(entry.at, originIso);
  const meta = describeEntry(entry, nowMs);
  const RowIcon = meta.icon;

  return (
    <li
      className={cn(
        'flex flex-col',
        meta.highlightWait ? 'bg-muted/35' : 'bg-card',
      )}
    >
      <button
        type="button"
        aria-expanded={expanded}
        onClick={onToggle}
        className="flex w-full items-start gap-2 px-3 py-3 text-left text-sm transition-colors hover:bg-muted/40"
      >
        <span className="mt-0.5 shrink-0 text-muted-foreground">
          {expanded ? (
            <ChevronDownIcon aria-hidden="true" className="size-3.5" />
          ) : (
            <ChevronRightIcon aria-hidden="true" className="size-3.5" />
          )}
        </span>

        <span
          className="w-16 shrink-0 pt-0.5 text-xs text-muted-foreground tabular-nums"
          title={formatTimestampWithSeconds(entry.at)}
        >
          {offset}
        </span>

        <span className="mt-0.5 shrink-0 text-muted-foreground">
          <RowIcon
            aria-hidden="true"
            className={cn(
              'size-3.5',
              meta.spin ? 'animate-spin' : undefined,
              meta.destructive ? 'text-destructive' : undefined,
            )}
          />
        </span>

        <span className="flex min-w-0 flex-1 flex-wrap items-center gap-x-2 gap-y-1">
          <span className="min-w-0 flex-[1_1_12rem] wrap-anywhere text-foreground">
            {meta.summary}
          </span>

          {meta.statusBadge === null ? null : (
            <Badge
              variant={meta.statusBadge.variant}
              className="max-w-full truncate"
            >
              {meta.statusBadge.icon === undefined ? null : (
                <meta.statusBadge.icon
                  aria-hidden="true"
                  data-icon="inline-start"
                  className={meta.statusBadge.spin ? 'animate-spin' : undefined}
                />
              )}
              {meta.statusBadge.label}
            </Badge>
          )}

          {meta.durationText === null ? null : (
            <span
              suppressHydrationWarning
              className="shrink-0 text-[11px] text-muted-foreground tabular-nums"
            >
              {meta.durationText}
            </span>
          )}
        </span>
      </button>

      {expanded ? (
        <div className="flex min-w-0 flex-col gap-3 border-t bg-muted/20 px-4 py-3 text-xs wrap-anywhere">
          <TimelineEntryDetails entry={entry} />
        </div>
      ) : null}
    </li>
  );
}

function describeEntry(
  entry: TimelineEntry,
  nowMs: number,
): {
  icon: LucideIcon;
  spin: boolean;
  destructive: boolean;
  highlightWait: boolean;
  summary: string;
  statusBadge: {
    label: string;
    variant: 'default' | 'secondary' | 'destructive' | 'outline';
    icon?: LucideIcon;
    spin?: boolean;
  } | null;
  durationText: string | null;
} {
  switch (entry.kind) {
    case 'queue_wait': {
      const durationMs =
        entry.durationMs ?? Math.max(0, nowMs - new Date(entry.at).getTime());
      return {
        icon: ClockIcon,
        spin: false,
        destructive: false,
        highlightWait: true,
        summary: entry.active ? m.timeline_worker() : m.timeline_queue(),
        statusBadge: {
          label: entry.active ? m.status_queued() : m.runs_completed(),
          variant: entry.active ? 'secondary' : 'outline',
        },
        durationText: formatElapsedMs(durationMs),
      };
    }

    case 'tool_call': {
      const outcome = toolOutcomeMeta(entry.outcome);
      const lastProgress = entry.progressUpdates.at(-1);
      const progressSuffix =
        entry.outcome === 'pending' && lastProgress !== undefined
          ? lastProgress.message !== null
            ? ` — ${lastProgress.message}`
            : lastProgress.total !== null
              ? ` (${lastProgress.progress}/${lastProgress.total})`
              : ` (${lastProgress.progress})`
          : '';
      const durationMs =
        entry.durationMs ??
        (entry.outcome === 'pending'
          ? Math.max(0, nowMs - new Date(entry.at).getTime())
          : null);
      return {
        icon: WrenchIcon,
        spin: false,
        destructive:
          entry.outcome === 'failed' ||
          entry.outcome === 'rejected' ||
          entry.outcome === 'uncertain',
        highlightWait: false,
        summary: `${entry.name}${progressSuffix}`,
        statusBadge: {
          label: outcome.label,
          variant: outcome.variant,
          icon: outcome.icon,
          spin: entry.outcome === 'pending',
        },
        durationText: durationMs === null ? null : formatElapsedMs(durationMs),
      };
    }

    case 'input_wait': {
      const badge = decisionBadge(entry.decision);
      const durationMs =
        entry.durationMs ??
        (entry.decision === null
          ? Math.max(0, nowMs - new Date(entry.at).getTime())
          : null);
      return {
        icon: HourglassIcon,
        spin: false,
        destructive: badge.variant === 'destructive',
        highlightWait: true,
        summary:
          entry.decision !== null
            ? m.runs_step_decision()
            : entry.inputKind === 'approval'
              ? m.runs_approval()
              : m.runs_answer(),
        statusBadge: badge,
        durationText: durationMs === null ? null : formatElapsedMs(durationMs),
      };
    }

    case 'text_stream': {
      const preview = entry.text.replace(/\s+/g, ' ').trim();
      const snippet =
        preview.length > 96 ? `${preview.slice(0, 96)}…` : preview;
      return {
        icon: FileTextIcon,
        spin: false,
        destructive: false,
        highlightWait: false,
        summary:
          snippet.length > 0
            ? snippet
            : m.timeline_chunks({ count: entry.deltaCount }),
        statusBadge: {
          label: entry.completed
            ? m.timeline_chars({ count: formatNumber(entry.text.length) })
            : m.timeline_streaming(),
          variant: entry.completed ? 'outline' : 'secondary',
        },
        durationText:
          entry.durationMs === null ? null : formatElapsedMs(entry.durationMs),
      };
    }

    case 'event': {
      let icon: LucideIcon = CpuIcon;
      let destructive = false;
      if (entry.eventType === 'run.started') icon = PlayIcon;
      else if (entry.eventType === 'run.succeeded') icon = CheckCircle2Icon;
      else if (entry.eventType === 'run.failed') {
        icon = XCircleIcon;
        destructive = true;
      } else if (entry.eventType === 'run.cancelled') icon = BanIcon;
      else if (entry.eventType === 'citation') icon = GlobeIcon;
      else if (entry.isWait) icon = ClockIcon;
      else if (entry.badgeTone === 'destructive') {
        icon = AlertTriangleIcon;
        destructive = true;
      }

      return {
        icon,
        spin: false,
        destructive,
        highlightWait: entry.isWait,
        summary: entry.summary,
        statusBadge:
          entry.badgeLabel === null
            ? null
            : { label: entry.badgeLabel, variant: entry.badgeTone },
        durationText: null,
      };
    }

    default: {
      const _exhaustive: never = entry;
      return _exhaustive;
    }
  }
}

function TimelineEntryDetails({ entry }: { entry: TimelineEntry }) {
  const rawPayload = entry.events.length === 1 ? entry.events[0] : entry.events;
  const rawJson = prettyJson(rawPayload);

  return (
    <>
      <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-[11px] text-muted-foreground tabular-nums">
        {entry.events[0] ? <code>{entry.events[0].type}</code> : null}
        <span>
          {m.timeline_time()} {formatTimestampWithSeconds(entry.at)}
        </span>
        {'endedAt' in entry && entry.endedAt !== null ? (
          <span>
            {m.timeline_end()} {formatTimestampWithSeconds(entry.endedAt)}
          </span>
        ) : null}
        {entry.events.length > 0 ? (
          <span className="font-mono">
            {m.timeline_seq()}{' '}
            {entry.events.length === 1
              ? `#${entry.events[0]?.seq}`
              : m.timeline_range({
                  first: entry.events[0]?.seq ?? '—',
                  last: entry.events.at(-1)?.seq ?? '—',
                  count: entry.events.length,
                })}
          </span>
        ) : null}
      </div>

      {entry.kind === 'tool_call' ? (
        <div className="grid gap-3 md:grid-cols-2">
          <PayloadValueBox
            title={m.timeline_tool_input()}
            value={entry.input}
            missingLabel={m.runs_unavailable()}
          />
          <PayloadValueBox
            title={m.timeline_tool_output()}
            value={entry.hasOutput ? entry.output : undefined}
            missingLabel={
              entry.outcome === 'pending'
                ? m.timeline_incomplete()
                : m.common_none()
            }
          />
          {entry.progressUpdates.length > 0 ? (
            <div className="flex flex-col gap-1 md:col-span-2">
              <span className="text-[11px] font-medium text-muted-foreground">
                {m.timeline_progress({ count: entry.progressUpdates.length })}
              </span>
              <ul className="flex flex-col gap-1 rounded-md border bg-background p-2 font-mono text-[11px]">
                {entry.progressUpdates.map((update) => (
                  <li
                    key={update.seq}
                    className="flex flex-wrap items-center justify-between gap-2"
                  >
                    <span>
                      {update.total === null
                        ? `${update.progress}`
                        : `${update.progress}/${update.total}`}
                      {update.message === null ? '' : ` — ${update.message}`}
                    </span>
                    <span className="text-muted-foreground tabular-nums">
                      {formatTimestampWithSeconds(update.at)}
                    </span>
                  </li>
                ))}
              </ul>
            </div>
          ) : null}
        </div>
      ) : null}

      {entry.kind === 'input_wait' ? (
        <dl className="grid grid-cols-1 gap-2 rounded-md border bg-background p-2.5 sm:grid-cols-2">
          <div>
            <dt className="text-[11px] text-muted-foreground">
              {m.timeline_input_id()}
            </dt>
            <dd className="font-mono">{entry.inputId}</dd>
          </div>
          {entry.source === null ? null : (
            <div>
              <dt className="text-[11px] text-muted-foreground">
                {m.common_type()}
              </dt>
              <dd className="font-mono">{entry.source}</dd>
            </div>
          )}
          {entry.inputKind === null ? null : (
            <div>
              <dt className="text-[11px] text-muted-foreground">
                {m.common_type()}
              </dt>
              <dd className="font-mono">{entry.inputKind}</dd>
            </div>
          )}
          {entry.expiresAt === null ? null : (
            <div>
              <dt className="text-[11px] text-muted-foreground">
                {m.timeline_expires()}
              </dt>
              <dd className="tabular-nums">
                {formatTimestampWithSeconds(entry.expiresAt)}
              </dd>
            </div>
          )}
        </dl>
      ) : null}

      {entry.kind === 'text_stream' ? (
        <div className="flex flex-col gap-1.5">
          <div className="flex items-center justify-between gap-2">
            <span className="text-[11px] font-medium text-muted-foreground">
              {m.timeline_merged({ count: entry.deltaCount })}
            </span>
            <CopyButton
              value={entry.text}
              label={m.timeline_copy_text()}
              size="icon-xs"
            />
          </div>
          <pre className="max-h-72 overflow-auto rounded-md border bg-background p-2.5 font-mono text-[11px] leading-relaxed whitespace-pre-wrap break-words">
            {entry.text}
          </pre>
        </div>
      ) : null}

      {entry.kind === 'event' &&
      entry.citationUrl !== null &&
      isWebUrl(entry.citationUrl) ? (
        <a
          href={entry.citationUrl}
          target="_blank"
          rel="noopener noreferrer"
          referrerPolicy="no-referrer"
          className="inline-flex items-center gap-1.5 font-mono text-xs underline-offset-4 hover:underline"
        >
          <ExternalLinkIcon aria-hidden="true" className="size-3 shrink-0" />
          <span className="truncate">
            {entry.citationTitle ?? entry.citationUrl}
          </span>
        </a>
      ) : null}

      <div className="flex flex-col gap-1.5">
        <div className="flex items-center justify-between gap-2">
          <span className="text-[11px] font-medium text-muted-foreground">
            {m.timeline_raw()}
          </span>
          <CopyButton
            value={rawJson}
            label={m.timeline_copy_json()}
            size="icon-xs"
          />
        </div>
        <pre className="max-h-80 overflow-auto rounded-md border bg-background p-2.5 font-mono text-[11px] leading-relaxed whitespace-pre-wrap break-words">
          {rawJson}
        </pre>
      </div>
    </>
  );
}

function PayloadValueBox({
  title,
  value,
  missingLabel,
}: {
  title: string;
  value: unknown;
  missingLabel: string;
}) {
  const formatted =
    value === undefined
      ? null
      : typeof value === 'string'
        ? value
        : prettyJson(value);

  return (
    <div className="flex flex-col gap-1.5">
      <div className="flex items-center justify-between gap-2">
        <span className="text-[11px] font-medium text-muted-foreground">
          {title}
        </span>
        {formatted !== null ? (
          <CopyButton
            value={formatted}
            label={m.timeline_copy({ title })}
            size="icon-xs"
          />
        ) : null}
      </div>
      {formatted === null ? (
        <div className="flex items-center gap-1.5 rounded-md border border-dashed bg-background p-2.5 text-[11px] text-muted-foreground">
          <span>{missingLabel}</span>
        </div>
      ) : (
        <pre className="max-h-64 overflow-auto rounded-md border bg-background p-2.5 font-mono text-[11px] leading-relaxed whitespace-pre-wrap break-words">
          {formatted}
        </pre>
      )}
    </div>
  );
}
