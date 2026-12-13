ALTER TABLE subscription_account
    ADD COLUMN login_kind text,
    ADD COLUMN login_sealed_pending bytea,
    ADD COLUMN login_callback text;

UPDATE subscription_account SET login_kind = 'device_code' WHERE login_url IS NOT NULL;

ALTER TABLE subscription_account
    ADD CONSTRAINT subscription_login_kind_check CHECK (login_kind IN ('device_code', 'paste')),
    ADD CONSTRAINT subscription_login_paste_check CHECK (
        (login_kind IS DISTINCT FROM 'paste' AND login_sealed_pending IS NULL AND login_callback IS NULL)
        OR (login_kind IS NOT DISTINCT FROM 'paste' AND login_sealed_pending IS NOT NULL
            AND login_url IS NOT NULL AND login_expires_at IS NOT NULL AND login_user_code IS NULL
            AND (login_callback IS NULL OR octet_length(login_callback) BETWEEN 1 AND 4096))
    );
