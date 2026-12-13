ALTER TABLE run ADD COLUMN box_mutation_in_flight uuid;

ALTER TABLE run
    ADD COLUMN box_preparation_id uuid,
    ADD COLUMN box_preparation_expires_at timestamptz;
