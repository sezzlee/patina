-- The TypeScript worker's pg-boss queue. Nothing in the Rust service reads it, and the
-- TypeScript rollback window closed on 8 December 2026.
DROP SCHEMA IF EXISTS pgboss CASCADE;
