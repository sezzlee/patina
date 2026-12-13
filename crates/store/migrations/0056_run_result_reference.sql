ALTER TABLE run_result ADD COLUMN referenced boolean NOT NULL DEFAULT false;

CREATE INDEX run_result_unreferenced ON run_result (created_at) WHERE NOT referenced;
CREATE INDEX run_result_unreferenced_run ON run_result (application_id, run_id, fence)
    WHERE NOT referenced;
