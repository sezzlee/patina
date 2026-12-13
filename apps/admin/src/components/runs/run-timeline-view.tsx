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
  EyeOffIcon,
  FileTextIcon,
  GlobeIcon,
  HourglassIcon,
  LoaderCircleIcon,
  PauseCircleIcon,
  PlayIcon,
  RadioIcon,
  RefreshCwIcon,
  ShieldAlertIcon,
  WrenchIcon,
  XCircleIcon,
  type LucideIcon,
} from 'lucide-react';
import { useMemo, useState } from 'react';
import { CopyButton } from '@/components/copy-button';
import { detectNotRetained, prettyJson } from '@/components/runs/run-retention';
import {
  buildTimelineEntries,
  formatOffsetFromStart,
  type TimelineCategory,
  type TimelineEntry,
  type ToolOutcomeValue,
} from '@/components/runs/run-timeline';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Card,
  CardAction,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card';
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

export function StreamStateBadge({
  connection,
  onRetry,
}: {
  connection: StreamConnectionState;
  onRetry?: () => void;
}) {
  switch (connection.kind) {
    case 'live':
      return (
        <Badge variant="outline" className="gap-1.5">
          <span
            aria-hidden="true"
            className="size-2 animate-pulse rounded-full bg-status-live"
          />
          <RadioIcon aria-hidden="true" data-icon="inline-start" />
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
      return (
        <Badge variant="outline">
          <CheckCircle2Icon aria-hidden="true" data-icon="inline-start" />
          {m.timeline_done()}
        </Badge>
      );
    case 'cursor_expired':
      return (
        <Badge variant="destructive">
          <AlertTriangleIcon aria-hidden="true" data-icon="inline-start" />
          {m.timeline_expired()}
        </Badge>
      );
    case 'error':
      return (
        <div className="flex items-center gap-1.5">
          <Badge variant="destructive">
            <CircleAlertIcon aria-hidden="true" data-icon="inline-start" />
            {m.timeline_error()}
          </Badge>
          {onRetry === undefined ? null : (
            <Button type="button" variant="outline" size="xs" onClick={onRetry}>
              {m.timeline_reconnect()}
            </Button>
          )}
        </div>
      );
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
  onLoadMore,
  onRetryStream,
}: {
  run: AdminRunDetail;
  events: AdminRunEvent[];
  connection: StreamConnectionState;
  nowMs: number;
  hasMorePages: boolean;
  loadingMore: boolean;
  onLoadMore: () => void;
  onRetryStream: () => void;
}) {
  const [filter, setFilter] = useState<FilterMode>('all');
  const [expandedIds, setExpandedIds] = useState<Set<string>>(() => new Set());

  const originIso = run.startedAt ?? run.createdAt;
  const entries = useMemo(
    () => buildTimelineEntries({ run, events, nowMs }),
    [run, events, nowMs],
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
    <Card>
      <CardHeader className="border-b pb-4">
        <div className="flex flex-wrap items-center gap-2">
          <CardTitle className="text-sm">{m.timeline_title()}</CardTitle>
          <Badge variant="outline" className="font-mono tabular-nums">
            {m.timeline_count({ count: formatNumber(events.length) })}
          </Badge>
          <StreamStateBadge connection={connection} onRetry={onRetryStream} />
        </div>
        <CardDescription>
          {m.timeline_origin()}{' '}
          <span className="font-mono">
            {run.startedAt === null
              ? m.timeline_created()
              : m.timeline_started()}
          </span>
          {m.timeline_description()}
        </CardDescription>
        <CardAction>
          {visibleEntries.length > 0 ? (
            <Button type="button" variant="ghost" size="xs" onClick={toggleAll}>
              {allExpanded ? m.timeline_collapse() : m.timeline_expand()}
            </Button>
          ) : null}
        </CardAction>
      </CardHeader>

      <CardContent className="flex flex-col gap-3 pt-4">
        {connection.kind === 'cursor_expired' || run.eventsPurged ? (
          <Alert variant="destructive">
            <AlertTriangleIcon />
            <AlertTitle className="flex flex-wrap items-center gap-2">
              <span>{m.timeline_history_expired()}</span>
              <Badge variant="destructive" className="font-mono">
                cursor_expired
              </Badge>
            </AlertTitle>
            <AlertDescription>
              {connection.kind === 'cursor_expired'
                ? connection.message
                : m.timeline_history_hint()}
            </AlertDescription>
          </Alert>
        ) : null}

        {connection.kind === 'error' ? (
          <Alert variant="destructive">
            <CircleAlertIcon />
            <AlertTitle>{m.timeline_disconnected()}</AlertTitle>
            <AlertDescription className="flex flex-wrap items-center justify-between gap-2">
              <span>{connection.message}</span>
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

        <div className="flex flex-wrap items-center gap-1.5">
          {FILTER_OPTIONS.map((option) => {
            const active = filter === option.value;
            return (
              <Button
                key={option.value}
                type="button"
                size="xs"
                variant={active ? 'default' : 'outline'}
                aria-pressed={active}
                onClick={() => setFilter(option.value)}
              >
                {option.label}
              </Button>
            );
          })}
        </div>

        {visibleEntries.length === 0 ? (
          <p className="rounded-lg border border-dashed px-3 py-8 text-center text-xs text-muted-foreground">
            {events.length === 0
              ? run.eventsPurged
                ? m.timeline_cleared()
                : m.timeline_empty()
              : m.timeline_no_matches()}
          </p>
        ) : (
          <ol className="flex flex-col divide-y rounded-lg border">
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

        {hasMorePages ? (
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
      </CardContent>
    </Card>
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
    case 'approved':
    case 'submitted':
      return { label: decision, variant: 'secondary' };
    case 'declined':
    case 'expired':
    case 'cancelled':
      return { label: decision, variant: 'destructive' };
    case null:
      return { label: m.timeline_waiting(), variant: 'outline' };
    default:
      return { label: decision, variant: 'outline' };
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
        className="flex w-full items-start gap-2.5 px-3 py-2.5 text-left text-xs transition-colors hover:bg-muted/40 focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
      >
        <span className="mt-0.5 shrink-0 text-muted-foreground">
          {expanded ? (
            <ChevronDownIcon aria-hidden="true" className="size-3.5" />
          ) : (
            <ChevronRightIcon aria-hidden="true" className="size-3.5" />
          )}
        </span>

        <span
          className="w-16 shrink-0 pt-0.5 font-mono text-[11px] text-muted-foreground tabular-nums"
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

        <div className="flex min-w-0 flex-1 flex-wrap items-center gap-x-2 gap-y-1">
          <Badge variant="outline" className="shrink-0 font-mono text-[11px]">
            {meta.typeLabel}
          </Badge>

          <span className="min-w-0 flex-1 truncate font-medium text-foreground">
            {meta.summary}
          </span>

          {meta.statusBadge === null ? null : (
            <Badge
              variant={meta.statusBadge.variant}
              className="shrink-0 font-mono text-[11px]"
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
            <span className="shrink-0 font-mono text-[11px] text-muted-foreground tabular-nums">
              {meta.durationText}
            </span>
          )}
        </div>
      </button>

      {expanded ? (
        <div className="flex flex-col gap-3 border-t bg-muted/20 px-4 py-3 text-xs">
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
  typeLabel: string;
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
        typeLabel: 'wait.queued',
        summary: entry.active ? m.timeline_worker() : m.timeline_queue(),
        statusBadge: {
          label: entry.active ? m.status_queued() : m.timeline_start(),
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
        typeLabel: 'tool',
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

    case 'approval_wait': {
      const badge = decisionBadge(entry.decision);
      const target =
        entry.gatewayTool !== null
          ? `${entry.gatewayTool.name} (${entry.gatewayTool.targetSummary})`
          : entry.command !== null
            ? entry.command
            : (entry.approvalKind ?? m.timeline_tool());
      const durationMs =
        entry.durationMs ??
        (entry.decision === null
          ? Math.max(0, nowMs - new Date(entry.at).getTime())
          : null);
      return {
        icon: ShieldAlertIcon,
        spin: false,
        destructive: badge.variant === 'destructive',
        highlightWait: true,
        typeLabel: 'wait.approval',
        summary: m.timeline_approval({ target }),
        statusBadge: badge,
        durationText: durationMs === null ? null : formatElapsedMs(durationMs),
      };
    }

    case 'mcp_input_wait': {
      const badge = decisionBadge(entry.decision);
      const target = [entry.server, entry.inputKind]
        .filter((part): part is string => part !== null)
        .join(' · ');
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
        typeLabel: 'wait.mcp_input',
        summary:
          target.length > 0
            ? m.timeline_mcp_target({ target })
            : m.timeline_mcp(),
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
        typeLabel: 'text',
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
        typeLabel: entry.eventType,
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
            missingLabel={m.timeline_not_saved()}
          />
          <PayloadValueBox
            title={m.timeline_tool_output()}
            value={entry.hasOutput ? entry.output : undefined}
            missingLabel={
              entry.outcome === 'pending'
                ? m.timeline_incomplete()
                : m.timeline_empty_output()
            }
            notRetainedWhenMissing={entry.outcome !== 'pending'}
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

      {entry.kind === 'approval_wait' ? (
        <dl className="grid grid-cols-1 gap-2 rounded-md border bg-background p-2.5 sm:grid-cols-2">
          <div>
            <dt className="text-[11px] text-muted-foreground">
              {m.timeline_approval_id()}
            </dt>
            <dd className="font-mono">{entry.approvalId}</dd>
          </div>
          {entry.approvalKind === null ? null : (
            <div>
              <dt className="text-[11px] text-muted-foreground">
                {m.common_type()}
              </dt>
              <dd className="font-mono">{entry.approvalKind}</dd>
            </div>
          )}
          {entry.command === null ? null : (
            <div className="sm:col-span-2">
              <dt className="text-[11px] text-muted-foreground">
                {m.timeline_command()}
              </dt>
              <dd className="font-mono break-all">{entry.command}</dd>
            </div>
          )}
          {entry.cwd === null ? null : (
            <div>
              <dt className="text-[11px] text-muted-foreground">
                {m.timeline_directory()}
              </dt>
              <dd className="font-mono">{entry.cwd}</dd>
            </div>
          )}
          {entry.reason === null ? null : (
            <div className="sm:col-span-2">
              <dt className="text-[11px] text-muted-foreground">
                {m.timeline_reason()}
              </dt>
              <dd>{entry.reason}</dd>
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

      {entry.kind === 'mcp_input_wait' ? (
        <dl className="grid grid-cols-1 gap-2 rounded-md border bg-background p-2.5 sm:grid-cols-2">
          <div>
            <dt className="text-[11px] text-muted-foreground">
              {m.timeline_input_id()}
            </dt>
            <dd className="font-mono">{entry.inputId}</dd>
          </div>
          {entry.server === null ? null : (
            <div>
              <dt className="text-[11px] text-muted-foreground">
                {m.timeline_server()}
              </dt>
              <dd className="font-mono">{entry.server}</dd>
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

      {entry.kind === 'event' && entry.citationUrl !== null ? (
        <a
          href={entry.citationUrl}
          target="_blank"
          rel="noopener noreferrer"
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
  notRetainedWhenMissing = false,
}: {
  title: string;
  value: unknown;
  missingLabel: string;
  notRetainedWhenMissing?: boolean;
}) {
  const notRetained = detectNotRetained(value);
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
        {formatted !== null && notRetained === null ? (
          <CopyButton
            value={formatted}
            label={m.timeline_copy({ title })}
            size="icon-xs"
          />
        ) : null}
      </div>
      {notRetained !== null ? (
        <div className="flex items-center gap-1.5 rounded-md border border-dashed bg-background p-2.5 text-[11px] text-muted-foreground">
          <EyeOffIcon aria-hidden="true" className="size-3.5 shrink-0" />
          <span>{notRetained.label}</span>
        </div>
      ) : formatted === null ? (
        <div className="flex items-center gap-1.5 rounded-md border border-dashed bg-background p-2.5 text-[11px] text-muted-foreground">
          {notRetainedWhenMissing ? (
            <EyeOffIcon aria-hidden="true" className="size-3.5 shrink-0" />
          ) : null}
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
