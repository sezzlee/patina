ALTER TABLE operator_model_call ADD COLUMN catalog_prices jsonb;

-- The baseline cost constraint was unnamed. Match it by the finish condition
-- to preserve the independent subscription and nonnegative cost checks.
DO $$
DECLARE
    constraint_name name;
BEGIN
    SELECT conname INTO STRICT constraint_name
    FROM pg_constraint
    WHERE conrelid = 'operator_model_call'::regclass AND contype = 'c'
      AND pg_get_expr(conbin, conrelid) LIKE '%finished_at IS NOT NULL%';
    EXECUTE format('ALTER TABLE operator_model_call DROP CONSTRAINT %I', constraint_name);
END $$;

ALTER TABLE operator_model_call
    ADD CONSTRAINT operator_model_call_price_source_check CHECK (
        catalog_prices IS NULL
        OR (price_revision_id IS NULL AND credential_kind = 'api_key'
            AND jsonb_typeof(catalog_prices) = 'array' AND catalog_prices <> '[]'::jsonb)
    ),
    ADD CONSTRAINT operator_model_call_finished_price_check CHECK (
        cost_usd IS NULL
        OR (finished_at IS NOT NULL AND (price_revision_id IS NOT NULL OR catalog_prices IS NOT NULL))
    );
