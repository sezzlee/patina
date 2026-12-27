-- Retain the mode even if a pin is missing or the registration has changed.
ALTER TABLE run ADD COLUMN user_catalog_digest text;
CREATE TRIGGER protect_user_catalog_digest BEFORE UPDATE OF user_catalog_digest ON run
    FOR EACH ROW WHEN (OLD.user_catalog_digest IS DISTINCT FROM NEW.user_catalog_digest)
    EXECUTE FUNCTION protect_run_node();
