ALTER TABLE session ALTER COLUMN profile_id DROP NOT NULL, ALTER COLUMN profile_revision DROP NOT NULL,
    ADD COLUMN gateway_target jsonb,
    ADD CONSTRAINT session_execution_target CHECK (
        (gateway_target IS NULL AND profile_id IS NOT NULL AND profile_revision IS NOT NULL)
        OR (gateway_target IS NOT NULL AND workflow_id IS NOT NULL AND profile_id IS NULL AND profile_revision IS NULL)
    ) NOT VALID;
ALTER TABLE workflow_invocation DROP CONSTRAINT workflow_invocation_target,
    ADD CONSTRAINT workflow_invocation_target CHECK (
        (profile_id IS NOT NULL AND (profile_revision IS NULL OR profile_revision > 0))
        OR (profile_id IS NULL AND profile_revision IS NULL AND request #>> '{target,kind}' IS NOT DISTINCT FROM 'tool')
    ) NOT VALID;
-- Model-free steps have no profile for a chat receipt.
CREATE OR REPLACE FUNCTION record_submission_receipt()
RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM submission_receipt
    WHERE application_id = NEW.application_id AND session_id = NEW.session_id
      AND idempotency_key = NEW.idempotency_key
      AND accepted_at <= statement_timestamp() - submission_receipt_retention();

    INSERT INTO submission_receipt (
        application_id, session_id, idempotency_key, run_id, digest_version, digest,
        profile_id, profile_revision, accepted_at
    )
    SELECT NEW.application_id, NEW.session_id, NEW.idempotency_key, NEW.id,
           'limit-aware-v1', NEW.request_digest,
           s.profile_id, s.profile_revision, NEW.created_at
    FROM session s
    WHERE s.application_id = NEW.application_id AND s.id = NEW.session_id
      AND s.deletion_requested_at IS NULL AND s.profile_id IS NOT NULL
    ON CONFLICT (session_id, idempotency_key) DO UPDATE SET
        run_id = EXCLUDED.run_id,
        digest_version = EXCLUDED.digest_version,
        digest = EXCLUDED.digest,
        profile_id = EXCLUDED.profile_id,
        profile_revision = EXCLUDED.profile_revision,
        accepted_at = EXCLUDED.accepted_at,
        key_reused = true;
    RETURN NEW;
END;
$$;
