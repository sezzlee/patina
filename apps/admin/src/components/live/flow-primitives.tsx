import { m } from '@/paraglide/messages';
import type {
  LiveBoardRun,
  LiveProviderScope,
} from '@sezzlee/patina-contracts/admin';
import { motion } from 'motion/react';
import type { ReactNode } from 'react';
import type { RunActivity, ToolGroup } from '@/components/live/flow-graph';
import {
  DOT_RADIUS,
  RUN_RING_RADIUS,
  type Box,
} from '@/components/live/flow-layout';
import { heldReasonTitle } from '@/components/live/live-format';
import { cn } from '@/lib/utils';

export const MOVE_TRANSITION = {
  type: 'tween',
  duration: 0.5,
  ease: [0.22, 1, 0.36, 1],
} as const;

export const LINE_FADE_TRANSITION = {
  type: 'tween',
  duration: 0.4,
  ease: 'easeOut',
} as const;

export const NODE_FADE_TRANSITION = {
  type: 'tween',
  duration: 0.35,
  ease: 'easeOut',
} as const;

export const INSTANT_TRANSITION = {
  duration: 0,
} as const;

export const DIM_NODE_OPACITY = 0.22;
export const IDLE_MODEL_OPACITY = 0.55;
export const DIM_EDGE_OPACITY = 0.12;
export const ACTIVE_EDGE_OPACITY = 0.35;
export const STRUCTURAL_EDGE_OPACITY = 0.85;
export const RESULTS_ROUTE_OPACITY = 0.6;
export const LIT_EDGE_OPACITY = 0.9;

export function AnimatedNode({
  box,
  title,
  tooltip,
  tone,
  opacity = 1,
  reduceMotion,
  className,
  onMouseEnter,
  onMouseLeave,
  children,
}: {
  box: Box;
  title: string;
  tooltip?: string;
  tone?: 'warn' | undefined;
  opacity?: number;
  reduceMotion: boolean;
  className?: string;
  onMouseEnter?: () => void;
  onMouseLeave?: () => void;
  children?: ReactNode;
}) {
  const move = reduceMotion ? INSTANT_TRANSITION : MOVE_TRANSITION;
  const fade = reduceMotion ? INSTANT_TRANSITION : NODE_FADE_TRANSITION;

  return (
    <motion.g
      className={className}
      initial={reduceMotion ? false : { x: box.x, y: box.y, opacity: 0 }}
      animate={{ x: box.x, y: box.y, opacity }}
      exit={{ opacity: 0, transition: fade }}
      transition={{ x: move, y: move, opacity: fade }}
      onMouseEnter={onMouseEnter}
      onMouseLeave={onMouseLeave}
    >
      {tooltip === undefined ? null : <title>{tooltip}</title>}
      <motion.rect
        x={0}
        y={0}
        width={box.w}
        initial={false}
        animate={{ height: box.h }}
        transition={move}
        rx={12}
        className={cn(
          'fill-card',
          tone === 'warn' ? 'stroke-status-warn' : 'stroke-border',
        )}
        strokeDasharray={tone === 'warn' ? '4 3' : undefined}
      />
      <TruncatedText
        x={12}
        y={19}
        width={box.w - 24}
        charWidth={7.2}
        text={title}
        className="fill-foreground text-[12px] font-semibold"
      />
      {children}
    </motion.g>
  );
}

export function TruncatedText({
  x,
  y,
  width,
  charWidth = 6.2,
  text,
  textAnchor,
  className,
}: {
  x: number;
  y: number;
  width: number;
  charWidth?: number;
  text: string;
  textAnchor?: 'start' | 'end';
  className?: string;
}) {
  const max = Math.max(4, Math.floor(width / charWidth));
  const shown = truncate(text, max);
  return (
    <text x={x} y={y} textAnchor={textAnchor} className={className}>
      {shown === text ? null : <title>{text}</title>}
      {shown}
    </text>
  );
}

export function RunDotActivity({
  run,
  activity,
  animate,
}: {
  run: LiveBoardRun;
  activity: RunActivity;
  animate: boolean;
}) {
  const thinking = activity.kind === 'model';
  const waitingForPerson =
    run.state === 'waiting_input' || run.state === 'waiting_approval';
  return (
    <g>
      <circle
        r={RUN_RING_RADIUS}
        className={cn(
          'fill-card',
          run.state === 'needs_attention'
            ? 'stroke-destructive'
            : 'stroke-border',
        )}
      />
      {thinking ? (
        <motion.circle
          r={RUN_RING_RADIUS}
          fill="none"
          className="stroke-primary"
          strokeWidth={2.5}
          strokeLinecap="round"
          strokeDasharray={`${String(RUN_RING_RADIUS * 1.6)} ${String(RUN_RING_RADIUS * 5)}`}
          animate={animate ? { rotate: 360 } : { rotate: 0 }}
          transition={{ duration: 1.2, ease: 'linear', repeat: Infinity }}
        />
      ) : null}
      <motion.circle
        r={DOT_RADIUS + 0.5}
        className={dotClass(run, activity)}
        animate={
          animate && waitingForPerson
            ? { opacity: [1, 0.3, 1] }
            : { opacity: 1 }
        }
        transition={{ duration: 1.6, repeat: Infinity }}
      />
    </g>
  );
}

export function scopeName(scope: LiveProviderScope): string {
  return (
    scope.credentials.map(({ name }) => name).join(', ') || scope.id.slice(0, 8)
  );
}

export function toolGroupLabel(group: ToolGroup): string {
  switch (group) {
    case 'sandbox':
      return m.live_map_sandbox();
    case 'web':
      return m.live_map_web();
    case 'mcp':
      return m.live_map_mcp();
    default: {
      const _exhaustive: never = group;
      return _exhaustive;
    }
  }
}

export function dotClass(run: LiveBoardRun, activity: RunActivity): string {
  switch (run.state) {
    case 'finished':
      switch (run.outcome) {
        case 'succeeded':
          return 'fill-status-live';
        case 'failed':
          return 'fill-destructive';
        case 'cancelled':
        case null:
          return 'fill-muted-foreground';
        default: {
          const _exhaustive: never = run.outcome;
          return _exhaustive;
        }
      }
    case 'held':
    case 'preparing_box':
      return 'fill-status-warn';
    case 'queued':
      return 'fill-muted-foreground';
    case 'needs_attention':
      return 'fill-destructive';
    case 'waiting_input':
    case 'waiting_approval':
    case 'waiting':
      return 'fill-status-info';
    case 'running':
      switch (activity.kind) {
        case 'model':
          return 'fill-primary';
        case 'tool':
        case 'subagent':
        case 'workflow':
          return 'fill-status-live';
        case 'none':
          return 'fill-status-info';
        default: {
          const _exhaustive: never = activity;
          return _exhaustive;
        }
      }
    default: {
      const _exhaustive: never = run.state;
      return _exhaustive;
    }
  }
}

export function stateWord(run: LiveBoardRun, activity: RunActivity): string {
  switch (run.state) {
    case 'queued':
      return m.live_board_state_queued();
    case 'held':
    case 'preparing_box':
      return run.heldReason === null
        ? m.live_board_state_held()
        : heldReasonTitle(run.heldReason);
    case 'running':
      switch (activity.kind) {
        case 'model':
          return m.live_board_activity_model();
        case 'tool':
          return run.activity?.kind === 'box'
            ? m.live_board_activity_box()
            : m.live_board_activity_tool({ name: run.activity?.name ?? '' });
        case 'subagent':
          return m.live_board_activity_subagent();
        case 'workflow':
          return m.live_board_activity_workflow();
        case 'none':
          return run.activity?.kind === 'input'
            ? m.live_board_state_input()
            : m.live_board_activity_starting();
        default: {
          const _exhaustive: never = activity;
          return _exhaustive;
        }
      }
    case 'waiting_input':
      return m.live_board_state_input();
    case 'waiting_approval':
      return m.live_board_state_approval();
    case 'waiting':
      switch (activity.kind) {
        case 'subagent':
          return m.live_board_activity_subagent();
        case 'workflow':
          return m.live_board_activity_workflow();
        case 'tool':
          return run.activity?.kind === 'tool'
            ? m.live_board_activity_tool({ name: run.activity.name ?? '' })
            : m.live_board_activity_box();
        case 'model':
        case 'none':
          return m.live_board_activity_box();
        default: {
          const _exhaustive: never = activity;
          return _exhaustive;
        }
      }
    case 'needs_attention':
      return m.live_board_state_attention();
    case 'finished':
      switch (run.outcome) {
        case 'succeeded':
          return m.live_board_succeeded();
        case 'failed':
          return m.live_board_failed({ code: run.failureCode ?? '' });
        case 'cancelled':
        case null:
          return m.live_board_cancelled();
        default: {
          const _exhaustive: never = run.outcome;
          return _exhaustive;
        }
      }
    default: {
      const _exhaustive: never = run.state;
      return _exhaustive;
    }
  }
}

function truncate(text: string, max: number): string {
  return text.length > max ? `${text.slice(0, max - 1)}…` : text;
}
