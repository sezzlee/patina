ALTER TABLE application
    ALTER COLUMN gateway_owns_writes SET DEFAULT true,
    ALTER COLUMN max_native_tools SET DEFAULT 'full';

UPDATE application SET gateway_owns_writes = true WHERE NOT gateway_owns_writes;
UPDATE application SET max_native_tools = 'full' WHERE max_native_tools = 'read-only-shell';

-- Old revisions already have a normalized mode from 0083. Avoid adding
-- a retired setting to new revisions when the mode is always.
CREATE OR REPLACE FUNCTION normalize_sandbox_mode() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT NEW.settings ? 'sandboxMode' THEN
        NEW.settings := NEW.settings || '{"sandboxMode":"on_demand"}'::jsonb;
    END IF;
    RETURN NEW;
END;
$$;
