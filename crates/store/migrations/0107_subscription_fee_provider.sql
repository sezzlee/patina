-- Snapshot the provider even for fee revisions written by the old API.
-- A deleted account may still have retained subscription call history.
ALTER TABLE operator_subscription_fee ADD COLUMN provider text;

CREATE FUNCTION subscription_cost_provider(source text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT CASE source WHEN 'chatgpt' THEN 'openai' WHEN 'claude' THEN 'anthropic'
                       WHEN 'antigravity' THEN 'gemini' END;
$$;

UPDATE operator_subscription_fee f SET provider = subscription_cost_provider(a.provider)
FROM subscription_account a WHERE a.id = f.account_id;

UPDATE operator_subscription_fee f SET provider = (
    SELECT c.provider FROM operator_model_call c
    WHERE c.credential_kind = 'subscription' AND c.credential_id = f.account_id
    ORDER BY c.started_at DESC LIMIT 1
) WHERE f.provider IS NULL;

CREATE FUNCTION pin_subscription_fee_provider() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    SELECT subscription_cost_provider(provider) INTO NEW.provider
    FROM subscription_account WHERE id = NEW.account_id;
    RETURN NEW;
END;
$$;

CREATE TRIGGER pin_subscription_fee_provider BEFORE INSERT ON operator_subscription_fee
FOR EACH ROW EXECUTE FUNCTION pin_subscription_fee_provider();
