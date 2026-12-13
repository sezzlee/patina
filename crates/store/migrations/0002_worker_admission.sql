ALTER TABLE worker_registration
    ADD COLUMN admission_slots integer,
    ADD COLUMN admission_sampled_at timestamptz,
    ADD CONSTRAINT worker_registration_admission_pair
        CHECK ((admission_slots IS NULL) = (admission_sampled_at IS NULL)),
    ADD CONSTRAINT worker_registration_admission_range
        CHECK (admission_slots BETWEEN 0 AND slots);
