ALTER TABLE workflow_invocation
    ADD COLUMN profile_id text,
    ADD COLUMN profile_revision integer,
    ALTER COLUMN route_id DROP NOT NULL,
    ADD CONSTRAINT workflow_invocation_target CHECK (
        num_nonnulls(route_id, profile_id) = 1
        AND (profile_revision IS NULL OR (profile_id IS NOT NULL AND profile_revision > 0))
    ) NOT VALID;

ALTER TABLE workflow
    ADD COLUMN rust_owned boolean NOT NULL DEFAULT false,
    ADD COLUMN gateway_registration_generation bigint,
    ADD COLUMN gateway_fenced_token text,
    ADD COLUMN gateway_token_digest bytea,
    ADD CONSTRAINT workflow_sealed_grant CHECK (
        NOT rust_owned OR (gateway_token IS NULL AND (
            (gateway_fenced_token IS NULL AND gateway_token_digest IS NULL)
            OR (status = 'running' AND gateway_fenced_token IS NOT NULL
                AND gateway_token_digest IS NOT NULL AND octet_length(gateway_token_digest) = 32
                AND gateway_registration_generation IS NOT NULL
                AND gateway_product_fence IS NOT NULL AND gateway_product_fence > 0
                AND gateway_grant_generation IS NOT NULL AND gateway_grant_generation > 0)
        ))
    ) NOT VALID;
