-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS session_profile_id_idx
    ON session (profile_id);
