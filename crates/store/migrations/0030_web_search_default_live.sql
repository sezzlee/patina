ALTER TABLE application ALTER COLUMN max_web_search SET DEFAULT 'live';
UPDATE application SET max_web_search = 'live' WHERE max_web_search = 'off';

ALTER TABLE operator_model_call
    ADD COLUMN web_search_requests bigint CHECK (web_search_requests >= 0),
    ADD COLUMN web_search_cost_usd numeric(44, 15) CHECK (web_search_cost_usd >= 0);
