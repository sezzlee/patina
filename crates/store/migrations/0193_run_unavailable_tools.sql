ALTER TABLE run ADD COLUMN unavailable_tools jsonb;
CREATE TRIGGER protect_unavailable_tools BEFORE UPDATE OF unavailable_tools ON run
    FOR EACH ROW WHEN (OLD.unavailable_tools IS DISTINCT FROM NEW.unavailable_tools)
    EXECUTE FUNCTION protect_run_node();
