-- One row per logical call already exists for replay protection. Older workers
-- can keep inserting just the key. Their reports have no occurrence timestamp.
ALTER TABLE run_problem_call
    ADD COLUMN report_id uuid,
    ADD COLUMN reported_at timestamptz,
    ADD COLUMN category text,
    ADD COLUMN message text,
    ADD COLUMN normalized_digest bytea;

CREATE INDEX run_problem_call_time ON run_problem_call (reported_at DESC, report_id DESC)
    WHERE reported_at IS NOT NULL;
