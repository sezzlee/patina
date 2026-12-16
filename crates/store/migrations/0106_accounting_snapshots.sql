-- Until a submitter explicitly records an uncapped direct workflow, require
-- a funded root before starting metered work (including pre-upgrade rows).
ALTER TABLE workflow ADD COLUMN requires_credit_root boolean NOT NULL DEFAULT true;

ALTER TABLE operator_model_call ADD COLUMN abandoned boolean NOT NULL DEFAULT false;
