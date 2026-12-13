-- `sandbox_start_failed` is not in the /v1 failure codes that existing consumers validate.
UPDATE run SET failure_code = 'internal' WHERE failure_code = 'sandbox_start_failed';

UPDATE run_event
   SET payload = jsonb_set(payload, '{failure,code}', '"internal"')
 WHERE type = 'run.failed' AND payload #>> '{failure,code}' = 'sandbox_start_failed';

-- Files uploaded under `@results` before the root was reserved would stay hidden yet count
-- against the session quota. Move them to `_results` (same length, so the path limit holds),
-- skipping a session that already uses that root.
UPDATE session_file f
   SET path = '_results' || substr(f.path, 9), updated_at = clock_timestamp()
 WHERE (f.path = '@results' OR starts_with(f.path, '@results/'))
   AND NOT EXISTS (
       SELECT FROM session_file o
        WHERE (o.application_id, o.session_id) = (f.application_id, f.session_id)
          AND (o.path = '_results' OR starts_with(o.path, '_results/')));

-- Lets a run load only the newest history that fits its memory bound.
ALTER TABLE session_history_turn ADD COLUMN payload_bytes bigint NOT NULL DEFAULT 0
    CHECK (payload_bytes >= 0);

UPDATE session_history_turn t
   SET payload_bytes = s.bytes
  FROM (SELECT application_id, session_id, run_id, sum(octet_length(item::text)) AS bytes
          FROM session_history_item GROUP BY application_id, session_id, run_id) s
 WHERE (t.application_id, t.session_id, t.run_id) = (s.application_id, s.session_id, s.run_id);
