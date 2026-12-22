-- The previous release neither reads nor writes these columns. The guard stops
-- the migration instead of discarding a resume that was recorded as waiting.
DO $$
BEGIN
    IF EXISTS (SELECT FROM run_resume WHERE waiting_on_credit)
        OR EXISTS (SELECT FROM execution_resume WHERE waiting_on_credit) THEN
        RAISE EXCEPTION 'resume receipts still record a wait for credit'
            USING HINT = 'Export the records you need, clear waiting_on_credit and run the migration again.';
    END IF;
END $$;

CREATE OR REPLACE TRIGGER patina_workflow_grant AFTER INSERT ON execution_resume
FOR EACH ROW WHEN (NOT NEW.waiting_on_usd)
EXECUTE FUNCTION notify_patina_workflow();

ALTER TABLE run_resume DROP COLUMN waiting_on_credit;
ALTER TABLE execution_resume DROP COLUMN waiting_on_credit;
