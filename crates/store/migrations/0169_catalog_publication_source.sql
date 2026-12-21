-- The revision carries the root's scope. Only this link expires with the owner.
CREATE TABLE catalog_publication_source (
    application_id uuid NOT NULL,
    receipt_id uuid NOT NULL,
    root_id uuid NOT NULL,
    plan_id uuid NOT NULL,
    revision bigint NOT NULL,
    PRIMARY KEY (application_id,receipt_id)
);
CREATE INDEX publication_source_revision
    ON catalog_publication_source(application_id,root_id,plan_id,revision);

ALTER TABLE catalog_publication_source
    ADD CONSTRAINT publication_source_receipt FOREIGN KEY (application_id,receipt_id)
        REFERENCES catalog_publication_receipt(application_id,id) ON DELETE CASCADE NOT VALID,
    ADD CONSTRAINT publication_source_revision_fk FOREIGN KEY (application_id,root_id,plan_id,revision)
        REFERENCES execution_plan_revision ON DELETE CASCADE NOT VALID;

CREATE FUNCTION check_publication_source() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM catalog_publication_receipt
        WHERE (application_id,id)=(NEW.application_id,NEW.receipt_id) AND operation='plan_publication'
    ) OR NOT EXISTS (
        SELECT FROM execution_plan
        WHERE (application_id,root_id,id,active_revision)=(NEW.application_id,NEW.root_id,NEW.plan_id,NEW.revision)
          AND state='closed'
    ) THEN
        RAISE EXCEPTION 'invalid publication source' USING ERRCODE='foreign_key_violation';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER check_publication_source BEFORE INSERT ON catalog_publication_source
    FOR EACH ROW EXECUTE FUNCTION check_publication_source();
CREATE TRIGGER immutable_publication_source BEFORE UPDATE OR DELETE ON catalog_publication_source
    FOR EACH ROW EXECUTE FUNCTION protect_plan_history();
