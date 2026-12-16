ALTER TABLE provider_key
    ADD COLUMN checked_at timestamptz,
    ADD COLUMN rejected_at timestamptz,
    ADD COLUMN check_requested_at timestamptz,
    ADD COLUMN keeper_lease uuid,
    ADD COLUMN keeper_until timestamptz,
    ADD CONSTRAINT provider_key_lease_pair CHECK ((keeper_lease IS NULL) = (keeper_until IS NULL));

UPDATE provider_key SET checked_at = verified_at;
