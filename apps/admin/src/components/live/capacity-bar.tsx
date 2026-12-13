import { Progress } from '@/components/ui/progress';
import { cn } from '@/lib/utils';
import {
  capacityPercent,
  capacityTone,
  type CapacityTone,
} from './live-format';

const INDICATOR_TONE: Record<CapacityTone, string> = {
  normal: '[&>[data-slot=progress-indicator]]:bg-primary',
  warn: '[&>[data-slot=progress-indicator]]:bg-status-warn',
  full: '[&>[data-slot=progress-indicator]]:bg-destructive',
};

export function CapacityBar({
  used,
  limit,
  atLimit = false,
  label,
  className,
}: {
  used: number;
  limit: number | null;
  atLimit?: boolean;
  label: string;
  className?: string;
}) {
  const tone = capacityTone(used, limit, atLimit);
  const percent = capacityPercent(used, limit);

  return (
    <Progress
      value={percent}
      aria-label={label}
      className={cn(
        'h-1.5 motion-reduce:[&>[data-slot=progress-indicator]]:transition-none',
        INDICATOR_TONE[tone],
        className,
      )}
    />
  );
}
