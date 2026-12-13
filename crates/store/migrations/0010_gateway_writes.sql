ALTER TABLE run_approval
    DROP CONSTRAINT run_approval_kind_known,
    ADD CONSTRAINT run_approval_kind_known CHECK (kind IN ('command', 'file_change', 'gateway_tool'));

ALTER TABLE gateway_operation
    ADD COLUMN effect text NOT NULL DEFAULT 'legacy',
    ADD COLUMN state text NOT NULL DEFAULT 'sent',
    ADD COLUMN approval_id uuid UNIQUE REFERENCES run_approval (id) ON DELETE CASCADE,
    ADD COLUMN tool_call_id uuid,
    ADD COLUMN registration_generation bigint,
    ADD COLUMN grant_generation integer,
    ADD COLUMN tool_name text,
    ADD COLUMN arguments_sha256 bytea,
    ADD CONSTRAINT gateway_operation_effect_known CHECK (effect IN ('legacy', 'read', 'write')),
    ADD CONSTRAINT gateway_operation_state_known CHECK (state IN ('pending', 'sent', 'succeeded', 'failed')),
    ADD CONSTRAINT gateway_write_binding CHECK (
        effect <> 'write' OR (approval_id IS NOT NULL AND tool_call_id IS NOT NULL
          AND registration_generation IS NOT NULL AND grant_generation IS NOT NULL
          AND tool_name IS NOT NULL AND arguments_sha256 IS NOT NULL
          AND octet_length(arguments_sha256) = 32)
    );

CREATE INDEX gateway_operation_legacy_sent_idx ON gateway_operation (application_id, run_id, fence)
    WHERE state = 'sent' AND effect = 'legacy';

ALTER TABLE run ADD COLUMN gateway_write_in_flight uuid,
    ADD COLUMN box_start_failures integer NOT NULL DEFAULT 0
    CHECK (box_start_failures BETWEEN 0 AND 3);
