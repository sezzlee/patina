ALTER TABLE application VALIDATE CONSTRAINT valid_root_max_usd;
ALTER TABLE execution_root VALIDATE CONSTRAINT valid_max_usd, VALIDATE CONSTRAINT legacy_funding;
