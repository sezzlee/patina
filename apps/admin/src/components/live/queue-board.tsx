import { m } from '@/paraglide/messages';
import type {
  LiveBoardRun,
  LiveProviderScope,
  LiveWorker,
} from '@sezzlee/patina-contracts/admin';
import { Link } from '@tanstack/react-router';
import {
  AnimatePresence,
  LayoutGroup,
  motion,
  useReducedMotion,
} from 'motion/react';
import { useMemo } from 'react';
import {
  formatCooldownOpensIn,
  heldReasonTitle,
} from '@/components/live/live-format';
import { Badge } from '@/components/ui/badge';
import { useLiveNow } from '@/hooks/use-live-clock';
import type { LiveBoardState } from '@/hooks/use-live-board';
import { formatAgeSeconds, formatTokens } from '@/lib/format';
import { cn } from '@/lib/utils';

const FINISHED_SHOWN = 12;

const IN_SLOT: ReadonlySet<LiveBoardRun['state']> = new Set([
  'running',
  'waiting_input',
  'waiting_approval',
  'waiting',
  'needs_attention',
]);

type Grouped = {
  queue: LiveBoardRun[];
  bySlotOwner: Map<string, LiveBoardRun[]>;
  orphaned: LiveBoardRun[];
  finished: LiveBoardRun[];
};

function group(
  runs: ReadonlyMap<string, LiveBoardRun>,
  workers: readonly LiveWorker[],
): Grouped {
  const workerIds = new Set(workers.map(({ instanceId }) => instanceId));
  const grouped: Grouped = {
    queue: [],
    bySlotOwner: new Map(),
    orphaned: [],
    finished: [],
  };
  for (const run of runs.values()) {
    if (run.state === 'finished') grouped.finished.push(run);
    else if (!IN_SLOT.has(run.state)) grouped.queue.push(run);
    else if (run.workerId !== null && workerIds.has(run.workerId)) {
      const list = grouped.bySlotOwner.get(run.workerId) ?? [];
      list.push(run);
      grouped.bySlotOwner.set(run.workerId, list);
    } else grouped.orphaned.push(run);
  }
  grouped.queue.sort((a, b) => a.queuedAt.localeCompare(b.queuedAt));
  for (const list of grouped.bySlotOwner.values()) {
    list.sort((a, b) =>
      (a.startedAt ?? a.queuedAt).localeCompare(b.startedAt ?? b.queuedAt),
    );
  }
  grouped.finished.sort((a, b) =>
    (b.finishedAt ?? '').localeCompare(a.finishedAt ?? ''),
  );
  grouped.finished.length = Math.min(grouped.finished.length, FINISHED_SHOWN);
  return grouped;
}

export function QueueBoard({ board }: { board: LiveBoardState }) {
  const nowMs = useLiveNow(board.connection === 'live');
  const { queue, bySlotOwner, orphaned, finished } = useMemo(
    () => group(board.runs, board.workers),
    [board.runs, board.workers],
  );

  return (
    <div className="flex flex-col gap-4">
      <LayoutGroup>
        <div className="grid gap-4 lg:grid-cols-[minmax(0,1fr)_minmax(0,1.6fr)_minmax(0,1fr)]">
          <Column
            title={m.live_board_queue()}
            count={queue.length}
            empty={m.live_board_queue_empty()}
          >
            {queue.map((run) => (
              <RunCard key={run.runId} run={run} nowMs={nowMs} />
            ))}
          </Column>

          <div className="flex min-w-0 flex-col gap-3">
            <ColumnTitle
              title={m.live_board_workers()}
              count={board.workers.reduce(
                (total, { slots }) => total + Math.max(slots, 0),
                0,
              )}
              countLabel={m.live_board_slots}
            />
            {board.workers.length === 0 ? (
              <EmptyNote>{m.live_board_no_workers()}</EmptyNote>
            ) : (
              board.workers.map((worker, index) => (
                <WorkerSlots
                  key={worker.instanceId}
                  label={
                    worker.name ?? m.live_board_worker({ number: index + 1 })
                  }
                  worker={worker}
                  runs={bySlotOwner.get(worker.instanceId) ?? []}
                  nowMs={nowMs}
                />
              ))
            )}
            {orphaned.length === 0 ? null : (
              <div className="flex flex-col gap-2 rounded-xl border border-dashed p-3">
                <p className="text-xs text-muted-foreground">
                  {m.live_board_unknown_worker()}
                </p>
                <AnimatePresence initial={false} mode="popLayout">
                  {orphaned.map((run) => (
                    <RunCard key={run.runId} run={run} nowMs={nowMs} />
                  ))}
                </AnimatePresence>
              </div>
            )}
          </div>

          <Column
            title={m.live_board_finished()}
            count={finished.length}
            empty={m.live_board_finished_empty()}
          >
            {finished.map((run) => (
              <RunCard key={run.runId} run={run} nowMs={nowMs} />
            ))}
          </Column>
        </div>
      </LayoutGroup>

      {board.providerScopes.length === 0 ? null : (
        <ProviderScopes scopes={board.providerScopes} nowMs={nowMs} />
      )}
      {board.truncated ? (
        <p className="text-xs text-muted-foreground">
          {m.live_board_truncated()}
        </p>
      ) : null}
    </div>
  );
}

export function ConnectionBadge({
  connection,
}: {
  connection: LiveBoardState['connection'];
}) {
  const live = connection === 'live';
  return (
    <span className="flex items-center gap-1.5 text-xs text-muted-foreground">
      <span className="relative flex size-2">
        {live ? (
          <span className="absolute inline-flex size-full animate-ping rounded-full bg-status-live opacity-60 motion-reduce:animate-none" />
        ) : null}
        <span
          className={cn(
            'relative inline-flex size-2 rounded-full',
            live ? 'bg-status-live' : 'bg-muted-foreground/50',
          )}
        />
      </span>
      {
        {
          connecting: m.live_board_connecting(),
          live: m.live_board_live(),
          reconnecting: m.live_board_reconnecting(),
          paused: m.live_board_paused(),
        }[connection]
      }
    </span>
  );
}

function ColumnTitle({
  title,
  count,
  countLabel,
}: {
  title: string;
  count: number;
  countLabel?: (input: { count: number }) => string;
}) {
  return (
    <h3 className="flex items-baseline justify-between text-sm font-medium">
      {title}
      <span className="text-xs font-normal text-muted-foreground tabular-nums">
        {countLabel === undefined ? count : countLabel({ count })}
      </span>
    </h3>
  );
}

function Column({
  title,
  count,
  empty,
  children,
}: {
  title: string;
  count: number;
  empty: string;
  children: React.ReactNode[];
}) {
  return (
    <div className="flex min-w-0 flex-col gap-3">
      <ColumnTitle title={title} count={count} />
      <ul className="flex min-h-24 flex-col gap-2">
        <AnimatePresence initial={false} mode="popLayout">
          {children}
        </AnimatePresence>
        {children.length === 0 ? <EmptyNote>{empty}</EmptyNote> : null}
      </ul>
    </div>
  );
}

function EmptyNote({ children }: { children: React.ReactNode }) {
  return (
    <p className="rounded-xl border border-dashed px-3 py-6 text-center text-xs text-muted-foreground">
      {children}
    </p>
  );
}

function WorkerSlots({
  label,
  worker,
  runs,
  nowMs,
}: {
  label: string;
  worker: LiveWorker;
  runs: LiveBoardRun[];
  nowMs: number;
}) {
  const slots = Math.max(worker.slots, runs.length);
  const free = Math.max(slots - runs.length, 0);
  return (
    <div className="flex flex-col gap-2 rounded-xl border bg-card p-3">
      <div className="flex items-center justify-between gap-2 text-xs">
        <span className="truncate font-medium" title={worker.instanceId}>
          {label}
        </span>
        <span className="flex items-center gap-2 text-muted-foreground tabular-nums">
          {worker.draining ? (
            <Badge variant="outline">{m.live_board_draining()}</Badge>
          ) : null}
          {m.live_board_slot_usage({
            used: runs.length,
            total: Math.max(worker.slots, 0),
          })}
        </span>
      </div>
      <ul className="grid gap-2 sm:grid-cols-2">
        <AnimatePresence initial={false} mode="popLayout">
          {runs.map((run) => (
            <RunCard key={run.runId} run={run} nowMs={nowMs} />
          ))}
        </AnimatePresence>
        {Array.from({ length: free }, (_, index) => (
          <li
            // Free slots have no identity; their position is the slot.
            key={`free-${String(index)}`}
            aria-hidden
            className="min-h-16 rounded-lg border border-dashed bg-muted/20"
          />
        ))}
      </ul>
    </div>
  );
}

const STATE_DOT: Record<LiveBoardRun['state'], string> = {
  queued: 'bg-muted-foreground/50',
  held: 'bg-status-warn',
  preparing_box: 'bg-status-warn',
  running: 'bg-status-live',
  waiting_input: 'bg-primary',
  waiting_approval: 'bg-primary',
  waiting: 'bg-primary',
  needs_attention: 'bg-destructive',
  finished: 'bg-muted-foreground/50',
};

function RunCard({ run, nowMs }: { run: LiveBoardRun; nowMs: number }) {
  const reduceMotion = useReducedMotion();
  const since =
    run.state === 'finished' ? undefined : (run.startedAt ?? run.queuedAt);
  const elapsed =
    since === undefined
      ? undefined
      : Math.max(0, Math.floor((nowMs - Date.parse(since)) / 1_000));
  return (
    <motion.li
      layout={!reduceMotion}
      {...(reduceMotion ? {} : { layoutId: run.runId })}
      initial={reduceMotion ? false : { opacity: 0, y: -6, scale: 0.98 }}
      animate={{ opacity: 1, y: 0, scale: 1 }}
      exit={reduceMotion ? { opacity: 0 } : { opacity: 0, scale: 0.96 }}
      transition={{ type: 'spring', stiffness: 420, damping: 36 }}
      className="list-none"
    >
      <Link
        to="/runs/$runId"
        params={{ runId: run.runId }}
        className={cn(
          'flex flex-col gap-1 rounded-lg border bg-card px-3 py-2 text-xs transition-colors hover:border-foreground/20',
          run.state === 'finished' && 'bg-muted/30',
        )}
      >
        <span className="flex items-center gap-1.5">
          <span
            aria-hidden
            className={cn(
              'size-1.5 shrink-0 rounded-full',
              run.state === 'finished'
                ? OUTCOME_DOT[run.outcome ?? 'succeeded']
                : STATE_DOT[run.state],
            )}
          />
          <span className="truncate font-medium">{run.applicationName}</span>
          {elapsed === undefined ? null : (
            <span className="ml-auto text-muted-foreground tabular-nums">
              {formatAgeSeconds(elapsed)}
            </span>
          )}
        </span>
        <span className="truncate font-mono-literal text-[11px] text-muted-foreground">
          {run.model ?? run.profileId ?? run.runId.slice(0, 8)}
        </span>
        <span className="truncate text-muted-foreground">
          {describe(run, nowMs)}
        </span>
      </Link>
    </motion.li>
  );
}

const OUTCOME_DOT = {
  succeeded: 'bg-status-live',
  failed: 'bg-destructive',
  cancelled: 'bg-muted-foreground/50',
} as const;

function describe(run: LiveBoardRun, nowMs: number): string {
  const tokens =
    run.usage === null
      ? ''
      : ` · ${m.live_board_tokens({ tokens: formatTokens(run.usage.inputTokens + run.usage.outputTokens) })}`;
  switch (run.state) {
    case 'queued':
      return m.live_board_state_queued();
    case 'held':
    case 'preparing_box': {
      const reason =
        run.heldReason === null
          ? m.live_board_state_held()
          : heldReasonTitle(run.heldReason);
      const opens = formatCooldownOpensIn(run.heldUntil, nowMs);
      return opens === undefined ? reason : `${reason} · ${opens}`;
    }
    case 'running':
      return `${activityLabel(run.activity)}${tokens}`;
    case 'waiting_input':
      return m.live_board_state_input();
    case 'waiting_approval':
      return m.live_board_state_approval();
    case 'waiting':
      return `${activityLabel(run.activity)}${tokens}`;
    case 'needs_attention':
      return m.live_board_state_attention();
    case 'finished':
      return run.outcome === 'failed'
        ? m.live_board_failed({ code: run.failureCode ?? '' })
        : run.outcome === 'cancelled'
          ? m.live_board_cancelled()
          : `${m.live_board_succeeded()}${tokens}`;
  }
}

function activityLabel(activity: LiveBoardRun['activity']): string {
  if (activity === null) return m.live_board_activity_starting();
  switch (activity.kind) {
    case 'model_call':
      return m.live_board_activity_model();
    case 'tool':
      return m.live_board_activity_tool({ name: activity.name ?? '' });
    case 'subagent':
      return m.live_board_activity_subagent();
    case 'workflow':
      return m.live_board_activity_workflow();
    case 'input':
      return m.live_board_state_input();
    case 'box':
      return m.live_board_activity_box();
  }
}

function ProviderScopes({
  scopes,
  nowMs,
}: {
  scopes: readonly LiveProviderScope[];
  nowMs: number;
}) {
  return (
    <div className="flex flex-col gap-2">
      <ColumnTitle title={m.live_board_providers()} count={scopes.length} />
      <ul className="grid gap-2 sm:grid-cols-2 lg:grid-cols-3">
        {scopes.map((scope) => {
          const limit = scope.maxConcurrent;
          const percent =
            limit === null || limit <= 0
              ? 0
              : Math.min(100, (scope.permitsInUse / limit) * 100);
          const cooling = formatCooldownOpensIn(scope.cooldownUntil, nowMs);
          return (
            <li
              key={scope.id}
              className="flex flex-col gap-1.5 rounded-lg border bg-card px-3 py-2 text-xs"
            >
              <span className="flex items-center justify-between gap-2">
                <span className="truncate font-medium">
                  {scope.credentials.map(({ name }) => name).join(', ') ||
                    scope.id.slice(0, 8)}
                </span>
                <span className="text-muted-foreground tabular-nums">
                  {limit === null
                    ? m.live_board_permits_open({ used: scope.permitsInUse })
                    : m.live_board_permits({
                        used: scope.permitsInUse,
                        total: limit,
                      })}
                </span>
              </span>
              <span className="h-1.5 overflow-hidden rounded-full bg-muted">
                <motion.span
                  className={cn(
                    'block h-full rounded-full',
                    cooling === undefined ? 'bg-status-live' : 'bg-status-warn',
                  )}
                  initial={false}
                  animate={{ width: `${String(percent)}%` }}
                  transition={{ type: 'spring', stiffness: 200, damping: 30 }}
                />
              </span>
              {cooling === undefined ? null : (
                <span className="text-status-warn">
                  {m.live_board_cooling({ when: cooling })}
                </span>
              )}
            </li>
          );
        })}
      </ul>
    </div>
  );
}
