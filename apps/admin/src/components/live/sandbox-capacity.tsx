import type { AdminLiveSnapshot } from '@sezzlee/patina-contracts/admin';
import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  CardDescription,
} from '@/components/ui/card';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { formatTimestampWithSeconds } from '@/lib/format';
import { m } from '@/paraglide/messages';

export function SandboxCapacity({ snapshot }: { snapshot: AdminLiveSnapshot }) {
  const { boxHosts, boxUsage, boxWaiters } = snapshot;
  return (
    <Card className="min-w-0">
      <CardHeader>
        <CardTitle>{m.live_boxes()}</CardTitle>
        <CardDescription>
          {m.live_box_wait()} · {boxWaiters}
        </CardDescription>
      </CardHeader>
      <CardContent className="grid min-w-0 gap-4">
        {boxHosts.length === 0 ? (
          <p className="text-sm text-muted-foreground">{m.live_no_boxes()}</p>
        ) : (
          <Table>
            <TableHeader>
              <TableRow>
                {[
                  m.live_box_host(),
                  m.live_box_slots(),
                  m.live_box_active(),
                  'CPU (mCPU)',
                  'RAM (MiB)',
                  m.live_warm(),
                  m.live_quarantined(),
                  m.live_box_stopped(),
                  m.live_box_compatible(),
                ].map((title) => (
                  <TableHead key={title}>{title}</TableHead>
                ))}
              </TableRow>
            </TableHeader>
            <TableBody>
              {boxHosts.map(
                ({ sample: h, sampledAt, stale, compatibleWaiters }) => (
                  <TableRow key={h.incarnation} className="tabular-nums">
                    <TableCell>
                      {h.host}
                      <div className="text-xs text-muted-foreground">
                        {formatTimestampWithSeconds(sampledAt)}
                      </div>
                    </TableCell>
                    {stale ? (
                      <TableCell colSpan={8}>
                        {m.live_unknown_capacity()}
                      </TableCell>
                    ) : (
                      <>
                        <TableCell>
                          {h.reservedSlots} / {h.maxSlots}
                        </TableCell>
                        <TableCell>
                          {h.active} / {h.preparing}
                        </TableCell>
                        <TableCell>
                          {h.reservedCpuMillis} / {h.maxCpuMillis}
                        </TableCell>
                        <TableCell>
                          {h.reservedMemoryMib} / {h.maxMemoryMib}
                        </TableCell>
                        <TableCell>
                          {h.warmReady} / {h.warmFilling} / {h.warmTarget}
                        </TableCell>
                        <TableCell>{h.quarantined}</TableCell>
                        <TableCell>
                          {h.stopped} / {h.stoppedLimit}
                        </TableCell>
                        <TableCell>{compatibleWaiters ?? '—'}</TableCell>
                      </>
                    )}
                  </TableRow>
                ),
              )}
            </TableBody>
          </Table>
        )}
        {boxUsage.length > 0 && (
          <details>
            <summary className="cursor-pointer text-sm font-medium">
              {m.live_usage_boxes()}
            </summary>
            <Table>
              <TableHeader>
                <TableRow>
                  {[
                    m.live_box_group(),
                    m.live_box_mode(),
                    m.live_box_total(),
                    m.live_opened(),
                    m.live_box_failures(),
                    m.live_box_files(),
                    m.live_box_trivial(),
                    m.live_box_reuse(),
                    m.live_box_ms(),
                  ].map((title) => (
                    <TableHead key={title}>{title}</TableHead>
                  ))}
                </TableRow>
              </TableHeader>
              <TableBody>
                {boxUsage.map((row) => (
                  <TableRow
                    key={JSON.stringify([
                      row.applicationId,
                      row.profileId,
                      row.profileRevision,
                      row.model,
                      row.outcome,
                      row.workflow,
                    ])}
                    className="tabular-nums"
                  >
                    <TableCell>
                      {row.profileId} · v{row.profileRevision} · {row.model}
                      <div className="text-xs text-muted-foreground">
                        {row.applicationId}
                      </div>
                    </TableCell>
                    <TableCell>
                      {row.sandboxMode} · {row.outcome}
                      <div className="text-xs text-muted-foreground">
                        {row.workflow ? 'Workflow' : m.live_box_run()}
                      </div>
                    </TableCell>
                    <TableCell>{row.started}</TableCell>
                    <TableCell>
                      {row.opened} / {row.eligible}
                    </TableCell>
                    <TableCell>
                      {row.acquisitionFailures} / {row.demanded}
                    </TableCell>
                    <TableCell>
                      {row.withoutBoxWithUploads} /{' '}
                      {row.changedUploadsWithoutBox} / {row.unreadableUploads}
                    </TableCell>
                    <TableCell>
                      {row.trivialOnlyV1} / {row.unused}
                    </TableCell>
                    <TableCell>
                      {row.sessionRestarts} / {row.sessionRequests}
                    </TableCell>
                    <TableCell>
                      {row.waitCount === 0
                        ? '—'
                        : Math.round(row.waitMs / row.waitCount)}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </details>
        )}
      </CardContent>
    </Card>
  );
}
