import { m } from '@/paraglide/messages';
import { ListIcon, WorkflowIcon } from 'lucide-react';
import { useState } from 'react';
import { FlowMap } from '@/components/live/flow-map';
import { ConnectionBadge, QueueBoard } from '@/components/live/queue-board';
import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group';
import { useLiveBoard } from '@/hooks/use-live-board';

type View = 'map' | 'list';

export function LiveView({ onCapacity }: { onCapacity: () => void }) {
  const board = useLiveBoard(onCapacity);
  const [view, setView] = useState<View>('map');

  return (
    <section aria-label={m.live_board_title()} className="flex flex-col gap-4">
      <header className="flex flex-wrap items-center gap-x-3 gap-y-2">
        <h2 className="text-base font-semibold tracking-tight">
          {view === 'map' ? m.live_map_title() : m.live_board_title()}
        </h2>
        <ConnectionBadge connection={board.connection} />
        <ToggleGroup
          type="single"
          variant="outline"
          size="sm"
          value={view}
          onValueChange={(next) => {
            if (next === 'map' || next === 'list') setView(next);
          }}
          className="ml-auto"
        >
          <ToggleGroupItem value="map" aria-label={m.live_map_view_map()}>
            <WorkflowIcon data-icon="inline-start" />
            {m.live_map_view_map()}
          </ToggleGroupItem>
          <ToggleGroupItem value="list" aria-label={m.live_map_view_list()}>
            <ListIcon data-icon="inline-start" />
            {m.live_map_view_list()}
          </ToggleGroupItem>
        </ToggleGroup>
        <p className="w-full text-sm text-muted-foreground">
          {view === 'map' ? m.live_map_help() : m.live_board_help()}
        </p>
      </header>
      {view === 'map' ? (
        <FlowMap board={board} />
      ) : (
        <QueueBoard board={board} />
      )}
    </section>
  );
}
