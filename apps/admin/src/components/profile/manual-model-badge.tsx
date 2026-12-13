import { m } from '@/paraglide/messages';
import { AlertTriangleIcon } from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';

export function ManualModelBadge({
  compact = false,
  interactive = true,
  className,
}: {
  compact?: boolean;
  interactive?: boolean;
  className?: string | undefined;
}) {
  const badgeClass = cn(
    'border-status-warn/40 bg-status-warn/10 font-medium text-status-warn',
    compact && 'h-4.5 px-1.5 text-[10px]',
    interactive && 'cursor-help',
    className,
  );

  return (
    <Tooltip>
      <TooltipTrigger asChild>
        {interactive ? (
          <Badge variant="outline" asChild className={badgeClass}>
            <button type="button">
              <AlertTriangleIcon aria-hidden="true" data-icon="inline-start" />
              {m.profiles_manual_badge()}
            </button>
          </Badge>
        ) : (
          <Badge variant="outline" className={badgeClass}>
            <AlertTriangleIcon aria-hidden="true" data-icon="inline-start" />
            {m.profiles_manual_badge()}
          </Badge>
        )}
      </TooltipTrigger>
      <TooltipContent className="max-w-xs">
        {m.profiles_manual_hint()}
      </TooltipContent>
    </Tooltip>
  );
}
