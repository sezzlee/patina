ALTER TABLE worker_registration ADD COLUMN box_host_sample jsonb,
    ADD COLUMN box_host_sampled_at timestamptz;
ALTER TABLE run
    ADD COLUMN box_eligible boolean,
    ADD COLUMN box_operations integer NOT NULL DEFAULT 0,
    ADD COLUMN box_trivial_v1 integer NOT NULL DEFAULT 0,
    ADD COLUMN box_session_requests integer NOT NULL DEFAULT 0,
    ADD COLUMN box_session_restarts integer NOT NULL DEFAULT 0,
    ADD COLUMN had_uploads boolean,
    ADD COLUMN changed_uploads boolean,
    ADD COLUMN workspace_readable boolean;
