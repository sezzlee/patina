ALTER TABLE application
    ADD COLUMN monthly_budget_usd numeric
        CHECK (monthly_budget_usd IS NULL OR monthly_budget_usd > 0);
