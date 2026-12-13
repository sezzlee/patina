-- Acceptance now caps waiting runs; max_active_runs caps executing runs at claim.
ALTER TABLE application
    ADD COLUMN max_queued_runs integer NOT NULL DEFAULT 1000,
    ADD COLUMN max_queued_runs_per_tenant integer,
    ADD CONSTRAINT application_queue_limits_positive
        CHECK (max_queued_runs > 0 AND (max_queued_runs_per_tenant IS NULL OR max_queued_runs_per_tenant > 0));

-- A tenant cap used to bound queued runs too; keep that bound so one tenant cannot fill the queue.
UPDATE application SET max_queued_runs_per_tenant = max_active_runs_per_tenant
WHERE max_active_runs_per_tenant IS NOT NULL;
