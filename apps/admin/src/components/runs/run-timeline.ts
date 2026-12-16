import { m } from '@/paraglide/messages';
import {
  runStatusSchema,
  type AdminRunDetail,
  type AdminRunEvent,
} from '@sezzlee/patina-contracts/admin';
import { z } from 'zod';
import { failureGuidance, failureEventSchema } from './run-failure';
import { RUN_STATUS_LABEL } from '@/components/run-status-badge';
import { formatNumber, formatElapsedMs, formatTokens } from '@/lib/format';

export type TimelineCategory = 'tool' | 'wait' | 'model' | 'status' | 'output';

export type ToolOutcomeValue =
  'succeeded' | 'failed' | 'rejected' | 'uncertain';

export type TimelineEntry =
  | {
      kind: 'queue_wait';
      id: string;
      at: string;
      endedAt: string | null;
      durationMs: number | null;
      category: 'wait';
      active: boolean;
      events: AdminRunEvent[];
    }
  | {
      kind: 'tool_call';
      id: string;
      seq: number;
      at: string;
      endedAt: string | null;
      durationMs: number | null;
      category: 'tool';
      toolCallId: string;
      name: string;
      input: unknown;
      outcome: ToolOutcomeValue | 'pending';
      output: unknown;
      hasOutput: boolean;
      progressUpdates: Array<{
        seq: number;
        at: string;
        progress: number;
        total: number | null;
        message: string | null;
      }>;
      events: AdminRunEvent[];
    }
  | {
      kind: 'input_wait';
      id: string;
      seq: number;
      at: string;
      endedAt: string | null;
      durationMs: number | null;
      category: 'wait';
      inputId: string;
      toolCallId: string | null;
      source: string | null;
      inputKind: string | null;
      expiresAt: string | null;
      decision: string | null;
      events: AdminRunEvent[];
    }
  | {
      kind: 'text_stream';
      id: string;
      seq: number;
      at: string;
      endedAt: string | null;
      durationMs: number | null;
      category: 'output';
      partId: string;
      text: string;
      deltaCount: number;
      completed: boolean;
      events: AdminRunEvent[];
    }
  | {
      kind: 'event';
      id: string;
      seq: number;
      at: string;
      category: TimelineCategory;
      eventType: string;
      summary: string;
      badgeLabel: string | null;
      badgeTone: 'default' | 'secondary' | 'destructive' | 'outline';
      isWait: boolean;
      citationUrl: string | null;
      citationTitle: string | null;
      events: [AdminRunEvent];
    };

const messageSchema = z.object({
  sequence: z.number().int().positive(),
  step: z.number().int().positive().optional(),
});

const toolRequestedSchema = z.object({
  toolCallId: z.string(),
  name: z.string(),
  input: z.unknown(),
});

const toolCompletedSchema = z.object({
  toolCallId: z.string(),
  outcome: z.enum(['succeeded', 'failed', 'rejected', 'uncertain']),
  output: z.unknown().optional(),
});

const mcpProgressSchema = z.object({
  toolCallId: z.string(),
  progress: z.number(),
  total: z.number().optional(),
  message: z.string().optional(),
});

const runInputRequestedSchema = z.object({
  inputId: z.string(),
  toolCallId: z.string().optional(),
  source: z.string().optional(),
  kind: z.string().optional(),
  expiresAt: z.string().optional(),
});

const runInputResolvedSchema = z.object({
  inputId: z.string(),
  resolution: z.string(),
});

const textPartSchema = z.object({
  partId: z.string(),
  delta: z.string().optional(),
});

const contextCompactedSchema = z.object({
  strategy: z.enum(['cleared', 'summarized', 'dropped']),
  estimatedTokensBefore: z.number(),
  estimatedTokensAfter: z.number(),
});

const statusChangedSchema = z.object({
  status: z.string(),
  failure: z
    .object({
      code: z.string(),
      message: z.string().optional(),
    })
    .optional(),
});

const citationSchema = z.object({
  url: z.string(),
  title: z.string().optional(),
  citedText: z.string().optional(),
});

const usageReportedSchema = z.object({
  profileId: z.string().optional(),
  profileRevision: z.number().optional(),
  usage: z
    .object({
      inputTokens: z.number().nullable().optional(),
      outputTokens: z.number().nullable().optional(),
      observation: z
        .object({
          finality: z.string().optional(),
          type: z.string().optional(),
        })
        .optional(),
    })
    .optional(),
});

const runSucceededSchema = z.object({
  result: z
    .object({
      kind: z.string().optional(),
      text: z.string().optional(),
      citations: z.array(z.unknown()).optional(),
    })
    .optional(),
  contextTrimmed: z
    .object({
      turnsDropped: z.number(),
      toolResultsShortened: z.number(),
    })
    .optional(),
});

const runStartedSchema = z.object({
  profileId: z.string().optional(),
  profileRevision: z.number().optional(),
});

function diffMs(startIso: string, endIso: string): number | null {
  const start = new Date(startIso).getTime();
  const end = new Date(endIso).getTime();
  if (!Number.isFinite(start) || !Number.isFinite(end)) return null;
  return Math.max(0, end - start);
}

export function formatOffsetFromStart(
  eventIso: string,
  originIso: string,
): string {
  const eventMs = new Date(eventIso).getTime();
  const originMs = new Date(originIso).getTime();
  if (!Number.isFinite(eventMs) || !Number.isFinite(originMs)) return '—';
  const delta = eventMs - originMs;
  const sign = delta < 0 ? '-' : '+';
  return `${sign}${formatElapsedMs(Math.abs(delta))}`;
}

function runStatusText(status: string): string {
  const parsed = runStatusSchema.safeParse(status);
  return parsed.success ? RUN_STATUS_LABEL[parsed.data] : status;
}

const eventLabels: Readonly<Partial<Record<string, () => string>>> = {
  'workflow.call.started': m.runs_flow_started,
  'workflow.call.completed': m.runs_flow_done,
  'subagent.started': m.runs_helper_started,
  'subagent.finished': m.runs_helper_done,
  'anomaly.detected': m.runs_anomaly,
  'problem.reported': m.runs_problem,
  'text.completed': m.runs_text_done,
  'tool.completed': m.runs_tool_done,
  'input.resolved': m.runs_answered,
  'mcp.progress': m.runs_progress,
};

function otherEventLabel(type: string) {
  return Object.hasOwn(eventLabels, type)
    ? (eventLabels[type]?.() ?? m.runs_other_event())
    : m.runs_other_event();
}

function summarizeSingleEvent(event: AdminRunEvent): {
  category: TimelineCategory;
  summary: string;
  badgeLabel: string | null;
  badgeTone: 'default' | 'secondary' | 'destructive' | 'outline';
  isWait: boolean;
  citationUrl: string | null;
  citationTitle: string | null;
} {
  switch (event.type) {
    case 'message.queued':
    case 'message.applied': {
      const parsed = messageSchema.safeParse(event.payload);
      const sequence = parsed.data?.sequence;
      const step = parsed.data?.step;
      return {
        category: 'status',
        summary:
          sequence === undefined
            ? m.runs_other_event()
            : event.type === 'message.queued'
              ? m.timeline_message_queued({ sequence })
              : step === undefined
                ? m.runs_other_event()
                : m.timeline_message_applied({ sequence, step }),
        badgeLabel: null,
        badgeTone: 'outline',
        isWait: false,
        citationUrl: null,
        citationTitle: null,
      };
    }
    case 'run.started': {
      const parsed = runStartedSchema.safeParse(event.payload);
      const profileSuffix =
        parsed.success && parsed.data.profileId !== undefined
          ? ` (${parsed.data.profileId}${
              parsed.data.profileRevision === undefined
                ? ''
                : ` r${parsed.data.profileRevision}`
            })`
          : '';
      return {
        category: 'status',
        summary: m.timeline_run_start({ profile: profileSuffix }),
        badgeLabel: m.timeline_started_badge(),
        badgeTone: 'secondary',
        isWait: false,
        citationUrl: null,
        citationTitle: null,
      };
    }

    case 'status.changed': {
      const parsed = statusChangedSchema.safeParse(event.payload);
      if (!parsed.success) {
        return {
          category: 'status',
          summary: m.timeline_status(),
          badgeLabel: null,
          badgeTone: 'outline',
          isWait: false,
          citationUrl: null,
          citationTitle: null,
        };
      }
      const { status, failure } = parsed.data;
      const isCooldown = failure?.code === 'provider_rate_limited';
      const isWait = isCooldown || status === 'queued' || status === 'waiting';

      if (isCooldown) {
        return {
          category: 'wait',
          summary: m.runs_cooldown(),
          badgeLabel: m.timeline_rate(),
          badgeTone: 'destructive',
          isWait: true,
          citationUrl: null,
          citationTitle: null,
        };
      }
      if (status === 'waiting') {
        return {
          category: 'wait',
          summary: m.timeline_external(),
          badgeLabel: m.timeline_wait_mcp(),
          badgeTone: 'secondary',
          isWait: true,
          citationUrl: null,
          citationTitle: null,
        };
      }
      if (status === 'needs_attention') {
        return {
          category: 'status',
          summary: m.timeline_attention(),
          badgeLabel: m.status_decision(),
          badgeTone: 'destructive',
          isWait: false,
          citationUrl: null,
          citationTitle: null,
        };
      }
      return {
        category: 'status',
        summary: m.timeline_status_value({
          status: runStatusText(status),
          failure:
            failure === undefined ? '' : ` · ${failureGuidance(failure.code)}`,
        }),
        badgeLabel: runStatusText(status),
        badgeTone: status === 'queued' ? 'outline' : 'secondary',
        isWait,
        citationUrl: null,
        citationTitle: null,
      };
    }

    case 'context.compacted': {
      const parsed = contextCompactedSchema.safeParse(event.payload);
      const labels = {
        cleared: m.timeline_cleaned(),
        summarized: m.timeline_summarized(),
        dropped: m.timeline_dropped(),
      };
      return {
        category: 'model',
        summary: parsed.success
          ? m.timeline_trimmed_size({
              strategy: labels[parsed.data.strategy],
              before: formatTokens(parsed.data.estimatedTokensBefore),
              after: formatTokens(parsed.data.estimatedTokensAfter),
            })
          : m.timeline_reduced(),
        badgeLabel: m.timeline_context(),
        badgeTone: 'outline',
        isWait: false,
        citationUrl: null,
        citationTitle: null,
      };
    }

    case 'usage.reported': {
      const parsed = usageReportedSchema.safeParse(event.payload);
      if (parsed.success && parsed.data.usage !== undefined) {
        const input = parsed.data.usage.inputTokens ?? null;
        const output = parsed.data.usage.outputTokens ?? null;
        const finality = parsed.data.usage.observation?.finality;
        const suffix =
          finality === 'final'
            ? m.timeline_final()
            : finality === 'interim'
              ? m.timeline_interim()
              : '';
        return {
          category: 'model',
          summary: m.timeline_usage_summary({
            input: formatTokens(input),
            output: formatTokens(output),
            suffix,
          }),
          badgeLabel: m.timeline_usage(),
          badgeTone: 'outline',
          isWait: false,
          citationUrl: null,
          citationTitle: null,
        };
      }
      return {
        category: 'model',
        summary: m.timeline_report(),
        badgeLabel: m.timeline_usage(),
        badgeTone: 'outline',
        isWait: false,
        citationUrl: null,
        citationTitle: null,
      };
    }

    case 'citation': {
      const parsed = citationSchema.safeParse(event.payload);
      if (parsed.success) {
        return {
          category: 'output',
          summary: parsed.data.title
            ? m.timeline_source({ source: parsed.data.title })
            : m.timeline_source({ source: parsed.data.url }),
          badgeLabel: m.timeline_citation(),
          badgeTone: 'outline',
          isWait: false,
          citationUrl: parsed.data.url,
          citationTitle: parsed.data.title ?? null,
        };
      }
      return {
        category: 'output',
        summary: m.timeline_web(),
        badgeLabel: m.timeline_citation(),
        badgeTone: 'outline',
        isWait: false,
        citationUrl: null,
        citationTitle: null,
      };
    }

    case 'run.succeeded': {
      const parsed = runSucceededSchema.safeParse(event.payload);
      const charCount = parsed.success
        ? parsed.data.result?.text?.length
        : undefined;
      const citationsCount = parsed.success
        ? (parsed.data.result?.citations?.length ?? 0)
        : 0;
      const trimmed = parsed.success ? parsed.data.contextTrimmed : undefined;
      const parts: string[] = [m.timeline_success()];
      if (charCount !== undefined) {
        parts.push(m.runs_characters({ count: formatNumber(charCount) }));
      }
      if (citationsCount > 0) {
        parts.push(m.timeline_citations({ count: citationsCount }));
      }
      if (trimmed !== undefined) {
        parts.push(
          m.timeline_trimmed({
            turns: trimmed.turnsDropped,
            tools: trimmed.toolResultsShortened,
          }),
        );
      }
      return {
        category: 'status',
        summary: parts.join(' · '),
        badgeLabel: m.status_succeeded(),
        badgeTone: 'default',
        isWait: false,
        citationUrl: null,
        citationTitle: null,
      };
    }

    case 'run.failed': {
      const parsed = failureEventSchema.safeParse(event.payload);
      return {
        category: 'status',
        summary: parsed.success
          ? failureGuidance(
              parsed.data.failure.code,
              parsed.data.failure.reason,
            )
          : m.timeline_failure(),
        badgeLabel: m.status_failed(),
        badgeTone: 'destructive',
        isWait: false,
        citationUrl: null,
        citationTitle: null,
      };
    }

    case 'run.cancelled':
      return {
        category: 'status',
        summary: m.timeline_canceled(),
        badgeLabel: m.status_cancelled(),
        badgeTone: 'outline',
        isWait: false,
        citationUrl: null,
        citationTitle: null,
      };

    default:
      return {
        category: 'status',
        summary: otherEventLabel(event.type),
        badgeLabel: null,
        badgeTone: 'outline',
        isWait: false,
        citationUrl: null,
        citationTitle: null,
      };
  }
}

export function buildTimelineEntries({
  run,
  events,
}: {
  run: AdminRunDetail;
  events: AdminRunEvent[];
}): TimelineEntry[] {
  const entries: TimelineEntry[] = [];

  const queuedEvent = events.find(
    (event) =>
      event.type === 'status.changed' &&
      typeof event.payload === 'object' &&
      event.payload !== null &&
      'status' in event.payload &&
      event.payload.status === 'queued',
  );
  const firstStartEvent = events.find((event) => event.type === 'run.started');
  const queueEndIso = run.startedAt ?? firstStartEvent?.at ?? run.finishedAt;
  const isCurrentlyQueued = run.status === 'queued';

  if (queueEndIso !== null || isCurrentlyQueued || queuedEvent) {
    const queueDurationMs =
      queueEndIso !== null ? diffMs(run.createdAt, queueEndIso) : null;
    entries.push({
      kind: 'queue_wait',
      id: 'queue-wait',
      at: queuedEvent?.at ?? run.createdAt,
      endedAt: queueEndIso,
      durationMs: queueDurationMs,
      category: 'wait',
      active: isCurrentlyQueued && queueEndIso === null,
      events: queuedEvent === undefined ? [] : [queuedEvent],
    });
  }

  const toolEntries = new Map<
    string,
    Extract<TimelineEntry, { kind: 'tool_call' }>
  >();
  const runInputEntries = new Map<
    string,
    Extract<TimelineEntry, { kind: 'input_wait' }>
  >();
  const activeTextStreams = new Map<
    string,
    Extract<TimelineEntry, { kind: 'text_stream' }>
  >();

  for (const event of events) {
    if (queuedEvent !== undefined && event.seq === queuedEvent.seq) {
      continue;
    }

    if (event.type === 'tool.requested') {
      const parsed = toolRequestedSchema.safeParse(event.payload);
      if (parsed.success) {
        const entry: Extract<TimelineEntry, { kind: 'tool_call' }> = {
          kind: 'tool_call',
          id: `tool-${parsed.data.toolCallId}-${event.seq}`,
          seq: event.seq,
          at: event.at,
          endedAt: null,
          durationMs: null,
          category: 'tool',
          toolCallId: parsed.data.toolCallId,
          name: parsed.data.name,
          input: parsed.data.input,
          outcome: 'pending',
          output: undefined,
          hasOutput: false,
          progressUpdates: [],
          events: [event],
        };
        toolEntries.set(parsed.data.toolCallId, entry);
        entries.push(entry);
        continue;
      }
    }

    if (event.type === 'mcp.progress') {
      const parsed = mcpProgressSchema.safeParse(event.payload);
      if (parsed.success) {
        const existing = toolEntries.get(parsed.data.toolCallId);
        if (existing !== undefined) {
          existing.progressUpdates.push({
            seq: event.seq,
            at: event.at,
            progress: parsed.data.progress,
            total: parsed.data.total ?? null,
            message: parsed.data.message ?? null,
          });
          existing.events.push(event);
          continue;
        }
      }
    }

    if (event.type === 'tool.completed') {
      const parsed = toolCompletedSchema.safeParse(event.payload);
      if (parsed.success) {
        const existing = toolEntries.get(parsed.data.toolCallId);
        const hasOutput =
          typeof event.payload === 'object' &&
          event.payload !== null &&
          'output' in event.payload &&
          event.payload.output !== undefined;
        if (existing !== undefined) {
          existing.outcome = parsed.data.outcome;
          existing.output = parsed.data.output;
          existing.hasOutput = hasOutput;
          existing.endedAt = event.at;
          existing.durationMs = diffMs(existing.at, event.at);
          existing.events.push(event);
          continue;
        }
      }
    }

    if (event.type === 'input.requested') {
      const parsed = runInputRequestedSchema.safeParse(event.payload);
      if (parsed.success) {
        const entry: Extract<TimelineEntry, { kind: 'input_wait' }> = {
          kind: 'input_wait',
          id: `input-${parsed.data.inputId}-${event.seq}`,
          seq: event.seq,
          at: event.at,
          endedAt: null,
          durationMs: null,
          category: 'wait',
          inputId: parsed.data.inputId,
          toolCallId: parsed.data.toolCallId ?? null,
          source: parsed.data.source ?? null,
          inputKind: parsed.data.kind ?? null,
          expiresAt: parsed.data.expiresAt ?? null,
          decision: null,
          events: [event],
        };
        runInputEntries.set(parsed.data.inputId, entry);
        entries.push(entry);
        continue;
      }
    }

    if (event.type === 'input.resolved') {
      const parsed = runInputResolvedSchema.safeParse(event.payload);
      if (parsed.success) {
        const existing = runInputEntries.get(parsed.data.inputId);
        if (existing !== undefined) {
          existing.decision = parsed.data.resolution;
          existing.endedAt = event.at;
          existing.durationMs = diffMs(existing.at, event.at);
          existing.events.push(event);
          continue;
        }
      }
    }

    if (event.type === 'text.started') {
      const parsed = textPartSchema.safeParse(event.payload);
      if (parsed.success) {
        const entry: Extract<TimelineEntry, { kind: 'text_stream' }> = {
          kind: 'text_stream',
          id: `text-${parsed.data.partId}-${event.seq}`,
          seq: event.seq,
          at: event.at,
          endedAt: null,
          durationMs: null,
          category: 'output',
          partId: parsed.data.partId,
          text: '',
          deltaCount: 0,
          completed: false,
          events: [event],
        };
        activeTextStreams.set(parsed.data.partId, entry);
        entries.push(entry);
        continue;
      }
    }

    if (event.type === 'text.delta') {
      const parsed = textPartSchema.safeParse(event.payload);
      if (parsed.success && typeof parsed.data.delta === 'string') {
        let existing = activeTextStreams.get(parsed.data.partId);
        if (existing === undefined) {
          existing = {
            kind: 'text_stream',
            id: `text-${parsed.data.partId}-${event.seq}`,
            seq: event.seq,
            at: event.at,
            endedAt: null,
            durationMs: null,
            category: 'output',
            partId: parsed.data.partId,
            text: '',
            deltaCount: 0,
            completed: false,
            events: [],
          };
          activeTextStreams.set(parsed.data.partId, existing);
          entries.push(existing);
        }
        existing.text += parsed.data.delta;
        existing.deltaCount += 1;
        existing.events.push(event);
        continue;
      }
    }

    if (event.type === 'text.completed') {
      const parsed = textPartSchema.safeParse(event.payload);
      if (parsed.success) {
        const existing = activeTextStreams.get(parsed.data.partId);
        if (existing !== undefined) {
          existing.completed = true;
          existing.endedAt = event.at;
          existing.durationMs = diffMs(existing.at, event.at);
          existing.events.push(event);
          activeTextStreams.delete(parsed.data.partId);
          continue;
        }
      }
    }

    const summary = summarizeSingleEvent(event);
    entries.push({
      kind: 'event',
      id: `event-${event.seq}`,
      seq: event.seq,
      at: event.at,
      category: summary.category,
      eventType: event.type,
      summary: summary.summary,
      badgeLabel: summary.badgeLabel,
      badgeTone: summary.badgeTone,
      isWait: summary.isWait,
      citationUrl: summary.citationUrl,
      citationTitle: summary.citationTitle,
      events: [event],
    });
  }

  return entries;
}
