import type {
  CacheShare,
  CostReport,
  RunCostReport,
} from '@sezzlee/patina-contracts/admin';
import { Link } from '@tanstack/react-router';
import { AlertTriangleIcon } from 'lucide-react';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { formatNumber } from '@/lib/format';
import { m } from '@/paraglide/messages';

function shareLabel({ share, eligibleCalls }: CacheShare) {
  if (share === null)
    return eligibleCalls === 0
      ? m.costs_cache_no_calls()
      : m.costs_cache_unreported();
  return formatNumber(share, { style: 'percent', maximumFractionDigits: 2 });
}

export function CacheShareLine({
  cache,
  afterFirst = false,
}: {
  cache: CacheShare;
  afterFirst?: boolean;
}) {
  const percent = shareLabel(cache);
  return (
    <p className="text-xs text-muted-foreground tabular-nums">
      {afterFirst
        ? m.costs_cache_after_first({ percent })
        : m.costs_cache_full({ percent })}
      {' · '}
      {m.costs_cache_coverage({
        measured: formatNumber(cache.measuredCalls),
        eligible: formatNumber(cache.eligibleCalls),
      })}
    </p>
  );
}

export function LowCacheWarnings({
  report,
  applications,
}: {
  report: CostReport;
  applications: ReadonlyMap<string, string>;
}) {
  if (report.lowCacheRunCount === 0) return null;
  return (
    <Alert>
      <AlertTriangleIcon />
      <AlertTitle>
        {m.costs_cache_low_count({
          count: formatNumber(report.lowCacheRunCount),
        })}
      </AlertTitle>
      <AlertDescription className="flex flex-col gap-1.5">
        <span>
          {m.costs_cache_rule()} {m.costs_cache_scope()}
        </span>
        {report.lowCacheRunCount > report.lowCacheRuns.length ? (
          <span>
            {m.costs_cache_recent({ count: report.lowCacheRuns.length })}
          </span>
        ) : null}
        <ul className="flex flex-wrap gap-x-4 gap-y-1 tabular-nums">
          {report.lowCacheRuns.map(({ runId, applicationId, cacheWarning }) => (
            <li key={runId}>
              <Link to="/runs/$runId" params={{ runId }} hash="cost">
                {applications.get(applicationId) ?? applicationId} ·{' '}
                {runId.slice(-8)} · {shareLabel(cacheWarning)}
              </Link>
            </li>
          ))}
        </ul>
      </AlertDescription>
    </Alert>
  );
}

export function RunCacheSummary({ report }: { report: RunCostReport }) {
  const { cacheWarning, totals } = report;
  const labels = {
    pending: m.costs_cache_pending,
    insufficient: m.costs_cache_insufficient,
    ok: m.costs_cache_ok,
    low: m.costs_cache_low,
  };
  return (
    <div className="flex flex-col items-start gap-1.5 rounded-lg border p-3">
      <Badge
        variant={cacheWarning.status === 'low' ? 'destructive' : 'secondary'}
      >
        {labels[cacheWarning.status]()}
      </Badge>
      <CacheShareLine cache={cacheWarning} />
      <CacheShareLine cache={totals.afterFirstCache} afterFirst />
      <p className="text-xs text-muted-foreground">
        {m.costs_cache_rule()} {m.costs_cache_scope()} {m.costs_cache_growth()}
      </p>
    </div>
  );
}
