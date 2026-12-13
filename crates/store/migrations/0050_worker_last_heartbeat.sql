ALTER TABLE worker_registration
    ADD COLUMN last_heartbeat_at timestamptz,
    ADD COLUMN box_capacity_available boolean,
    ADD COLUMN box_capacity_sampled_at timestamptz,
    ADD COLUMN box_capacity_expires_at timestamptz;
