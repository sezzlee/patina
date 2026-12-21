-- The live source link expires with the execution. These equality checks survive
-- without retaining the source identifiers or an execution snapshot.
CREATE TABLE catalog_plan_receipt_access (
    application_id uuid NOT NULL,
    entry_id uuid NOT NULL,
    version integer NOT NULL,
    path_digest text NOT NULL,
    actor_digest text NOT NULL,
    approval_context text NOT NULL,
    PRIMARY KEY (application_id,entry_id,version)
);

ALTER TABLE catalog_plan_receipt_access
    ADD CONSTRAINT plan_access_receipt FOREIGN KEY (application_id,entry_id,version)
        REFERENCES catalog_publication_receipt(application_id,entry_id,version) ON DELETE CASCADE NOT VALID;

CREATE TRIGGER immutable_plan_receipt_access BEFORE UPDATE ON catalog_plan_receipt_access
    FOR EACH ROW EXECUTE FUNCTION immutable_catalog_row();
CREATE TRIGGER retain_plan_receipt_access BEFORE DELETE ON catalog_plan_receipt_access
    FOR EACH ROW EXECUTE FUNCTION retain_catalog_receipt();
