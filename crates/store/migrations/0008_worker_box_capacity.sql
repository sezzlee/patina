ALTER TABLE worker_registration
    ADD COLUMN box_max_run_ms integer,
    ADD CONSTRAINT worker_registration_box_max_run_ms_positive
        CHECK (box_max_run_ms IS NULL OR box_max_run_ms > 0);
