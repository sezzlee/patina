-- Also normalize inserts from the previous API until all writers have upgraded.
CREATE FUNCTION normalize_sandbox_mode() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT NEW.settings ? 'sandboxMode' OR (TG_OP = 'UPDATE'
        AND OLD.settings->'sandboxMode' = NEW.settings->'sandboxMode'
        AND NEW.settings->'rustBoxRequired' IS DISTINCT FROM OLD.settings->'rustBoxRequired') THEN
        NEW.settings := NEW.settings || jsonb_build_object('sandboxMode',
            CASE WHEN NEW.settings @> '{"rustBoxRequired":true}' THEN 'always' ELSE 'on_demand' END);
    ELSIF NEW.settings->>'sandboxMode' = 'always' OR NEW.settings ? 'rustBoxRequired' THEN
        NEW.settings := NEW.settings || jsonb_build_object('rustBoxRequired', NEW.settings->>'sandboxMode' = 'always');
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER profile_sandbox_mode BEFORE INSERT OR UPDATE OF settings ON profile_revision
FOR EACH ROW EXECUTE FUNCTION normalize_sandbox_mode();

UPDATE profile_revision SET settings = settings WHERE NOT settings ? 'sandboxMode';
