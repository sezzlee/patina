-- The schema the TypeScript service's 75 Prisma migrations produce (revision 883e0d1,
-- packages/db/prisma/migrations), dumped with pg_dump 18 from a fresh replay. The rows
-- below are the ones those migrations insert, written with their own statements so an
-- empty database ends up as Prisma would leave it.

-- Function bodies are dumped before the tables they read.
SET LOCAL check_function_bodies = false;

--
-- Name: pgboss; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA pgboss;

--
-- Name: job_state; Type: TYPE; Schema: pgboss; Owner: -
--

CREATE TYPE pgboss.job_state AS ENUM (
    'created',
    'retry',
    'active',
    'completed',
    'cancelled',
    'failed'
);

--
-- Name: adapter_kind; Type: TYPE; Schema: public; Owner: -
--

CREATE TYPE public.adapter_kind AS ENUM (
    'agent',
    'model'
);

--
-- Name: run_status; Type: TYPE; Schema: public; Owner: -
--

CREATE TYPE public.run_status AS ENUM (
    'queued',
    'running',
    'waiting_approval',
    'recovering',
    'needs_attention',
    'succeeded',
    'failed',
    'cancelled'
);

--
-- Name: create_queue(text, jsonb); Type: FUNCTION; Schema: pgboss; Owner: -
--

CREATE FUNCTION pgboss.create_queue(queue_name text, options jsonb) RETURNS void
    LANGUAGE plpgsql
    AS $_$
    DECLARE
      tablename varchar := CASE WHEN options->>'partition' = 'true'
                            THEN 'j' || encode(sha224(queue_name::bytea), 'hex')
                            ELSE 'job_common'
                            END;
      queue_created_on timestamptz;
    BEGIN

      WITH q as (
        INSERT INTO pgboss.queue (
          name,
          policy,
          retry_limit,
          retry_delay,
          retry_backoff,
          retry_delay_max,
          expire_seconds,
          retention_seconds,
          deletion_seconds,
          warning_queued,
          dead_letter,
          partition,
          table_name,
          heartbeat_seconds,
          notify,
          created_on,
          updated_on
        )
        VALUES (
          queue_name,
          options->>'policy',
          COALESCE((options->>'retryLimit')::int, 2),
          COALESCE((options->>'retryDelay')::int, 0),
          COALESCE((options->>'retryBackoff')::bool, false),
          (options->>'retryDelayMax')::int,
          COALESCE((options->>'expireInSeconds')::int, 900),
          COALESCE((options->>'retentionSeconds')::int, 1209600),
          COALESCE((options->>'deleteAfterSeconds')::int, 604800),
          COALESCE((options->>'warningQueueSize')::int, 0),
          options->>'deadLetter',
          COALESCE((options->>'partition')::bool, false),
          tablename,
          (options->>'heartbeatSeconds')::int,
          COALESCE((options->>'notify')::bool, false),
          pgboss.job_now(),
          pgboss.job_now()
        )
        ON CONFLICT DO NOTHING
        RETURNING created_on
      )
      SELECT created_on into queue_created_on from q;

      IF queue_created_on IS NULL OR options->>'partition' IS DISTINCT FROM 'true' THEN
        RETURN;
      END IF;

      EXECUTE format('CREATE TABLE pgboss.%I (LIKE pgboss.job INCLUDING DEFAULTS)', tablename);

      EXECUTE pgboss.job_table_format($cmd$ALTER TABLE pgboss.job ADD PRIMARY KEY (name, id)$cmd$, tablename);
      EXECUTE pgboss.job_table_format($cmd$ALTER TABLE pgboss.job ADD CONSTRAINT q_fkey FOREIGN KEY (name) REFERENCES pgboss.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);
      EXECUTE pgboss.job_table_format($cmd$ALTER TABLE pgboss.job ADD CONSTRAINT dlq_fkey FOREIGN KEY (dead_letter) REFERENCES pgboss.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);

      EXECUTE pgboss.job_table_format($cmd$CREATE INDEX job_i11 ON pgboss.job (name, priority DESC, created_on, start_after) WHERE state < 'active' AND NOT blocked$cmd$, tablename);
      EXECUTE pgboss.job_table_format($cmd$CREATE UNIQUE INDEX job_i4 ON pgboss.job (name, singleton_on, COALESCE(singleton_key, '')) WHERE state <> 'cancelled' AND singleton_on IS NOT NULL$cmd$, tablename);
      EXECUTE pgboss.job_table_format($cmd$CREATE INDEX job_i7 ON pgboss.job (name, group_id) WHERE state = 'active' AND group_id IS NOT NULL$cmd$, tablename);
      EXECUTE pgboss.job_table_format($cmd$CREATE INDEX job_i9 ON pgboss.job (name, id) WHERE blocking AND state = 'completed'$cmd$, tablename);
      EXECUTE pgboss.job_table_format($cmd$CREATE INDEX job_i12 ON pgboss.job (source_root_id) WHERE source_root_id IS NOT NULL$cmd$, tablename);
      EXECUTE pgboss.job_table_format($cmd$CREATE UNIQUE INDEX job_i13 ON pgboss.job (name, singleton_key) WHERE state = 'created' AND upsert_by_key$cmd$, tablename);
      EXECUTE pgboss.job_table_format($cmd$CREATE INDEX job_i14 ON pgboss.job (name, state, blocked, start_after) WHERE state IN ('created', 'retry', 'active', 'failed')$cmd$, tablename);
      EXECUTE pgboss.job_table_format($cmd$CREATE INDEX job_i15 ON pgboss.job (name, created_on)$cmd$, tablename);
      EXECUTE pgboss.job_table_format($cmd$CREATE INDEX job_i16 ON pgboss.job (name, completed_on) WHERE completed_on IS NOT NULL$cmd$, tablename);
      EXECUTE pgboss.job_table_format($cmd$CREATE INDEX job_i17 ON pgboss.job (name, singleton_key, created_on) WHERE state < 'active' AND singleton_key IS NOT NULL$cmd$, tablename);

      IF options->>'policy' = 'short' THEN
        EXECUTE pgboss.job_table_format($cmd$CREATE UNIQUE INDEX job_i1 ON pgboss.job (name, COALESCE(singleton_key, '')) WHERE state = 'created' AND policy = 'short'$cmd$, tablename);
      ELSIF options->>'policy' = 'singleton' THEN
        EXECUTE pgboss.job_table_format($cmd$CREATE UNIQUE INDEX job_i2 ON pgboss.job (name, COALESCE(singleton_key, '')) WHERE state = 'active' AND policy = 'singleton'$cmd$, tablename);
      ELSIF options->>'policy' = 'stately' THEN
        EXECUTE pgboss.job_table_format($cmd$CREATE UNIQUE INDEX job_i3 ON pgboss.job (name, state, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'stately'$cmd$, tablename);
      ELSIF options->>'policy' = 'exclusive' THEN
        EXECUTE pgboss.job_table_format($cmd$CREATE UNIQUE INDEX job_i6 ON pgboss.job (name, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'exclusive'$cmd$, tablename);
      ELSIF options->>'policy' = 'key_strict_fifo' THEN
        EXECUTE pgboss.job_table_format($cmd$CREATE UNIQUE INDEX job_i8 ON pgboss.job (name, singleton_key) WHERE state IN ('active', 'retry', 'failed') AND policy = 'key_strict_fifo'$cmd$, tablename);
        EXECUTE pgboss.job_table_format($cmd$CREATE INDEX job_i10 ON pgboss.job (name, singleton_key, state DESC, created_on, id) INCLUDE (start_after) WHERE state < 'active' AND NOT blocked AND policy = 'key_strict_fifo'$cmd$, tablename);
        EXECUTE pgboss.job_table_format($cmd$ALTER TABLE pgboss.job ADD CONSTRAINT job_key_strict_fifo_singleton_key_check CHECK (NOT (policy = 'key_strict_fifo' AND singleton_key IS NULL))$cmd$, tablename);
      END IF;

      EXECUTE format('ALTER TABLE pgboss.%I ADD CONSTRAINT cjc CHECK (name=%L)', tablename, queue_name);
      EXECUTE format('ALTER TABLE pgboss.job ATTACH PARTITION pgboss.%I FOR VALUES IN (%L)', tablename, queue_name);
    END;
    $_$;

--
-- Name: delete_queue(text); Type: FUNCTION; Schema: pgboss; Owner: -
--

CREATE FUNCTION pgboss.delete_queue(queue_name text) RETURNS void
    LANGUAGE plpgsql
    AS $$
    DECLARE
      v_table varchar;
      v_partition bool;
    BEGIN
      
      SELECT table_name, partition
      FROM pgboss.queue
      WHERE name = queue_name
      INTO v_table, v_partition;

      IF v_partition THEN
        EXECUTE format('DROP TABLE IF EXISTS pgboss.%I', v_table);
      ELSE
        EXECUTE format('DELETE FROM pgboss.%I WHERE name = %L', v_table, queue_name);
      END IF;
    
      DELETE FROM pgboss.queue WHERE name = queue_name;
    END;
    $$;

--
-- Name: job_now(); Type: FUNCTION; Schema: pgboss; Owner: -
--

CREATE FUNCTION pgboss.job_now() RETURNS timestamp with time zone
    LANGUAGE sql STABLE
    AS $$
      SELECT pg_catalog.now();
    $$;

--
-- Name: job_table_format(text, text); Type: FUNCTION; Schema: pgboss; Owner: -
--

CREATE FUNCTION pgboss.job_table_format(command text, table_name text) RETURNS text
    LANGUAGE sql IMMUTABLE
    AS $_$
      SELECT format(
        regexp_replace(
          regexp_replace(command, '\.job\y', '.%1$I', 'g'),
          '\yjob_i(\d+)', '%1$s_i\1', 'g'
        ),
        table_name
      );
    $_$;

--
-- Name: job_table_run(text, text, text); Type: FUNCTION; Schema: pgboss; Owner: -
--

CREATE FUNCTION pgboss.job_table_run(command text, tbl_name text DEFAULT NULL::text, queue_name text DEFAULT NULL::text) RETURNS void
    LANGUAGE plpgsql
    AS $$
    DECLARE
      tbl RECORD;
    BEGIN
      IF queue_name IS NOT NULL THEN
        SELECT table_name INTO tbl_name FROM pgboss.queue WHERE name = queue_name;
      END IF;

      IF tbl_name IS NOT NULL THEN
        EXECUTE pgboss.job_table_format(command, tbl_name);
        RETURN;
      END IF;

      EXECUTE pgboss.job_table_format(command, 'job_common');

      FOR tbl IN SELECT table_name FROM pgboss.queue WHERE partition = true
      LOOP
        EXECUTE pgboss.job_table_format(command, tbl.table_name);
      END LOOP;
    END;
    $$;

--
-- Name: job_table_run_async(text, integer, text, text, text); Type: FUNCTION; Schema: pgboss; Owner: -
--

CREATE FUNCTION pgboss.job_table_run_async(command_name text, version integer, command text, tbl_name text DEFAULT NULL::text, queue_name text DEFAULT NULL::text) RETURNS void
    LANGUAGE plpgsql
    AS $$
    BEGIN
      IF queue_name IS NOT NULL THEN
        SELECT table_name INTO tbl_name FROM pgboss.queue WHERE name = queue_name;
      END IF;

      IF tbl_name IS NOT NULL THEN
        INSERT INTO pgboss.bam (name, version, status, queue, table_name, command)
        VALUES (
          command_name,
          version,
          'pending',
          queue_name,
          tbl_name,
          pgboss.job_table_format(command, tbl_name)
        );
        RETURN;
      END IF;

      INSERT INTO pgboss.bam (name, version, status, queue, table_name, command)
      SELECT
        command_name,
        version,
        'pending',
        NULL,
        'job_common',
        pgboss.job_table_format(command, 'job_common')
      UNION ALL
      SELECT
        command_name,
        version,
        'pending',
        queue.name,
        queue.table_name,
        pgboss.job_table_format(command, queue.table_name)
      FROM pgboss.queue
      WHERE partition = true;
    END;
    $$;

--
-- Name: advance_gateway_registration(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.advance_gateway_registration() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF (NEW.tool_gateway_name, NEW.tool_gateway_url) IS DISTINCT FROM (OLD.tool_gateway_name, OLD.tool_gateway_url)
     OR NEW.gateway_registration_generation IS DISTINCT FROM OLD.gateway_registration_generation THEN
    NEW.gateway_registration_generation := OLD.gateway_registration_generation + 1;
  END IF;
  RETURN NEW;
END;
$$;

--
-- Name: apply_credit_entry(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.apply_credit_entry() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
  child credit_reservation;
  parent_id uuid;
  liability_change bigint := NEW.held_delta + NEW.committed_delta;
BEGIN
  -- Ordinary run entries still update their bucket with one statement.
  -- A Work refund also debits the child bucket before restoring the parent hold.
  UPDATE credit_budget b
  SET held = b.held + NEW.held_delta, committed = b.committed + NEW.committed_delta
  FROM credit_reservation r
  WHERE (r.application_id, r.tenant_id, r.run_id) = (NEW.application_id, NEW.tenant_id, NEW.run_id)
    AND (b.application_id, b.tenant_id, b.period_start) = (r.application_id, r.tenant_id, r.period_start)
    AND (r.work_id IS NULL OR liability_change <= 0)
  RETURNING r.work_id INTO parent_id;
  IF FOUND THEN
    IF parent_id IS NOT NULL AND liability_change < 0 THEN
      INSERT INTO work_credit_entry (application_id, work_id, liability_delta, run_id, child_revision)
      VALUES (NEW.application_id, parent_id, liability_change, NEW.run_id, NEW.revision);
    END IF;
    RETURN NEW;
  END IF;

  SELECT r.* INTO child FROM credit_reservation r
  WHERE (r.application_id, r.tenant_id, r.run_id) = (NEW.application_id, NEW.tenant_id, NEW.run_id);
  IF NOT FOUND THEN RETURN NEW; END IF;
  -- A Work charge debits the parent first so the ceiling holds during the transfer.
  INSERT INTO work_credit_entry (application_id, work_id, liability_delta, run_id, child_revision)
  VALUES (NEW.application_id, child.work_id, liability_change, NEW.run_id, NEW.revision);
  UPDATE credit_budget b SET held = b.held + NEW.held_delta, committed = b.committed + NEW.committed_delta
  WHERE (b.application_id, b.tenant_id, b.period_start) = (child.application_id, child.tenant_id, child.period_start);
  RETURN NEW;
END;
$$;

--
-- Name: apply_work_credit_entry(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.apply_work_credit_entry() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
  parent work_credit_reservation;
  held_change bigint;
BEGIN
  SELECT w.* INTO STRICT parent FROM work_credit_reservation w
  WHERE (w.application_id, w.work_id) = (NEW.application_id, NEW.work_id) FOR NO KEY UPDATE;
  IF parent.closed AND (NEW.closes_parent OR NEW.cap_delta <> 0) THEN
    RAISE EXCEPTION 'Work credit reservation already closed' USING ERRCODE = 'check_violation';
  END IF;
  held_change := CASE WHEN parent.closed THEN 0 WHEN NEW.closes_parent THEN parent.liability - parent.cap
                      ELSE NEW.cap_delta - NEW.liability_delta END;
  UPDATE work_credit_reservation w SET cap = w.cap + NEW.cap_delta,
    liability = w.liability + NEW.liability_delta, closed = w.closed OR NEW.closes_parent
  WHERE (w.application_id, w.work_id) = (NEW.application_id, NEW.work_id);
  IF held_change <> 0 THEN
    UPDATE credit_budget b SET held = b.held + held_change
    WHERE (b.application_id, b.tenant_id, b.period_start) =
          (parent.application_id, parent.tenant_id, parent.period_start);
  END IF;
  RETURN NEW;
END;
$$;

--
-- Name: assert_run_gateway_registration(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.assert_run_gateway_registration() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF NEW.gateway_registration_generation IS DISTINCT FROM OLD.gateway_registration_generation THEN
    RAISE EXCEPTION 'The admitted gateway generation is immutable' USING ERRCODE = 'check_violation';
  END IF;
  IF OLD.status = 'queued' AND NEW.status = 'running'
    AND OLD.gateway_registration_generation IS NOT NULL
    AND OLD.gateway_fenced_token IS NULL AND OLD.gateway_token IS NULL
    AND NOT (OLD.work_id IS NOT NULL AND NEW.work_attachment_expires_at IS NOT NULL
      AND current_setting('patina.work_claim', true) IS NOT DISTINCT FROM '1')
  THEN RETURN NULL; END IF;
  IF (
    (OLD.status = 'queued' AND NEW.status = 'running'
      AND (OLD.gateway_registration_generation IS NOT NULL
        OR OLD.gateway_version IS NOT NULL OR OLD.gateway_token IS NOT NULL))
    OR (NEW.status IN ('queued', 'running', 'waiting_approval', 'recovering') AND (
      (NEW.gateway_fenced_token IS NOT NULL AND NEW.gateway_fenced_token IS DISTINCT FROM OLD.gateway_fenced_token)
      OR (NEW.gateway_token IS NOT NULL AND NEW.gateway_token IS DISTINCT FROM OLD.gateway_token)
    ))
  ) AND NOT EXISTS (
    SELECT 1 FROM application a WHERE a.id = OLD.application_id AND a.tool_gateway_url IS NOT NULL
      AND a.gateway_registration_generation = OLD.gateway_registration_generation
  ) THEN RETURN NULL; END IF;
  IF OLD.status = 'queued' AND NEW.status = 'running' AND OLD.gateway_token IS NOT NULL AND EXISTS (
    SELECT 1 FROM session s JOIN dispatch_profile p
      ON (p.profile_id, p.revision) = (s.profile_id, s.profile_revision)
    WHERE s.id = OLD.session_id AND s.application_id = OLD.application_id
  ) THEN RETURN NULL; END IF;
  RETURN NEW;
END;
$$;

--
-- Name: attribute_run_usage(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.attribute_run_usage() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    attribution jsonb;
BEGIN
    SELECT jsonb_build_object('profileId', s.profile_id, 'profileRevision', s.profile_revision)
    INTO STRICT attribution
    FROM run r
    JOIN session s ON s.application_id = r.application_id AND s.id = r.session_id
    WHERE r.application_id = NEW.application_id AND r.id = NEW.run_id;
    NEW.payload := NEW.payload || attribution;
    RETURN NEW;
END;
$$;

--
-- Name: audit_dispatch_auth_rejection(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.audit_dispatch_auth_rejection() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF OLD.auth_expired_at IS NOT NULL AND NEW.auth_expired_at IS DISTINCT FROM OLD.auth_expired_at THEN
    RAISE EXCEPTION 'A rejected credential generation cannot be reauthorized in place';
  END IF;
  IF OLD.auth_expired_at IS NULL AND NEW.auth_expired_at IS NOT NULL THEN
    NEW.refresh_lease := NULL;
    NEW.refresh_until := NULL;
    INSERT INTO dispatch_credential_audit (generation, action, operator)
    VALUES (OLD.generation, 'auth_rejected', 'worker');
  END IF;
  RETURN NEW;
END;
$$;

--
-- Name: bind_attempt_credit_hold(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.bind_attempt_credit_hold() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    UPDATE credit_reservation credit
    SET attempt_id = NEW.id, status = 'executing', revision = credit.revision + 1
    FROM run r
    WHERE (credit.application_id, credit.run_id) = (r.application_id, r.id)
      AND r.id = NEW.run_id AND credit.status = 'reserved'
      AND ((r.status = 'running' AND r.fence = NEW.fence)
           OR (r.status = 'queued' AND r.fence + 1 = NEW.fence));
    RETURN NULL;
END;
$$;

--
-- Name: bind_runner_credential_fingerprint(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.bind_runner_credential_fingerprint() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF TG_OP = 'INSERT' THEN
    SELECT c.fingerprint INTO NEW.credential_fingerprint
    FROM dispatch_credential c WHERE c.generation = NEW.credential_generation FOR SHARE;
  ELSIF (NEW.credential_generation, NEW.credential_fingerprint)
        IS DISTINCT FROM (OLD.credential_generation, OLD.credential_fingerprint) THEN
    RAISE EXCEPTION 'The runner credential binding is immutable' USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END;
$$;

--
-- Name: capture_run_settlement(uuid, uuid, boolean); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.capture_run_settlement(app uuid, target uuid, backfill boolean DEFAULT false) RETURNS void
    LANGUAGE sql
    AS $$
  WITH tracked AS (
    SELECT r, c, COALESCE(c.tenant_id, s.tenant_id) AS tenant_id,
      COALESCE(c.actor_id, s.actor_id) AS actor_id,
      COALESCE(c.session_id, s.id) AS session_id,
      COALESCE(c.work_id, r.work_id) AS work_id,
      a.declared_provider_overshoot,
      CASE WHEN r.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention') THEN r.status::text END AS terminal,
      CASE WHEN r.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention')
        AND (r.input_tokens IS NOT NULL OR r.output_tokens IS NOT NULL OR r.usage_observation IS NOT NULL)
        THEN CASE WHEN r.usage_observation IS NULL THEN '{}'::jsonb
                    ELSE jsonb_build_object('observation', r.usage_observation) END
          || jsonb_build_object('inputTokens', r.input_tokens, 'outputTokens', r.output_tokens) END AS usage,
      CASE WHEN c.status IN ('pending', 'settled', 'unresolved') THEN settlement_credit_evidence(c) END AS evidence,
      CASE WHEN c.status IN ('pending', 'settled', 'unresolved') THEN settlement_usage_key(c) END AS evidence_key
    FROM (VALUES (app, target)) AS subject(application_id, run_id)
    LEFT JOIN run r ON (r.application_id, r.id) = (subject.application_id, subject.run_id)
    LEFT JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
    LEFT JOIN credit_reservation c ON (c.application_id, c.run_id) = (subject.application_id, subject.run_id)
    LEFT JOIN credit_allocation a ON (a.application_id, a.tenant_id, a.revision)
      = (c.application_id, c.tenant_id, c.allocation_revision)
    WHERE (c.run_id IS NULL OR (c.actor_id IS NOT NULL AND COALESCE(c.visible_until > statement_timestamp(), true)))
      AND COALESCE(s.deletion_requested_at, s.route_deletion_requested_at) IS NULL
      AND (COALESCE(c.work_id, r.work_id) IS NULL OR work_payload_visible(app, COALESCE(c.work_id, r.work_id)))
  )
  INSERT INTO settlement_capture (application_id, kind, subject_id, tenant_id, actor_id,
    session_id, work_id, record, usage_key, seed)
  SELECT app, 'run_settlement', target, t.tenant_id, t.actor_id, t.session_id, t.work_id,
    jsonb_build_object('type', 'run_settlement', 'runId', target, 'workId', t.work_id,
      'tenantId', t.tenant_id, 'actorId', t.actor_id, 'terminalStatus', t.terminal,
      'usage', t.usage, 'accountedUsage', t.evidence,
      'accounting', CASE WHEN (t.c).run_id IS NOT NULL THEN jsonb_strip_nulls(jsonb_build_object(
        'runId', target, 'revision', (t.c).revision, 'status', (t.c).status,
        'allocationRevision', (t.c).allocation_revision, 'attemptId', (t.c).attempt_id,
        'held', (t.c).max_charge, 'committed', (t.c).committed, 'reviewAt', settlement_json_date((t.c).review_at),
        'resetsAt', settlement_json_date(((t.c).period_start + interval '1 month') AT TIME ZONE 'UTC'),
        'declaredProviderOvershoot', t.declared_provider_overshoot,
        'observedProviderOvershoot', (t.c).observed_overshoot::text
      )) || jsonb_build_object('attemptId', (t.c).attempt_id) END),
    CASE WHEN t.usage IS NOT NULL OR t.evidence_key IS NOT NULL THEN jsonb_build_array(t.usage, t.evidence_key) END,
    backfill
  FROM tracked t
  WHERE t.actor_id IS NOT NULL AND ((t.c).run_id IS NOT NULL OR t.terminal IS NOT NULL)
  ON CONFLICT (application_id, kind, subject_id, transaction_id) DO UPDATE
    SET record = EXCLUDED.record, usage_key = EXCLUDED.usage_key
$$;

--
-- Name: capture_settlement_transition(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.capture_settlement_transition() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
  app uuid := CASE WHEN TG_OP = 'DELETE' THEN OLD.application_id ELSE NEW.application_id END;
  target_run uuid;
  target_work uuid;
BEGIN
  CASE TG_TABLE_NAME
    WHEN 'run' THEN target_run := NEW.id; target_work := NEW.work_id;
    WHEN 'credit_reservation' THEN target_run := NEW.run_id; target_work := NEW.work_id;
    WHEN 'credit_observation' THEN
      target_run := CASE WHEN TG_OP = 'DELETE' THEN OLD.run_id ELSE NEW.run_id END;
      SELECT c.work_id INTO target_work FROM credit_reservation c
      WHERE (c.application_id, c.run_id) = (app, target_run)
        AND c.status IN ('pending', 'settled', 'unresolved');
      IF NOT FOUND THEN RETURN NULL; END IF;
    ELSE target_work := NEW.work_id;
  END CASE;
  IF target_run IS NOT NULL THEN
    PERFORM capture_run_settlement(app, target_run);
  END IF;
  IF target_work IS NOT NULL THEN
    PERFORM capture_work_accounting(app, target_work);
  END IF;
  RETURN NULL;
END;
$$;

--
-- Name: capture_work_accounting(uuid, uuid, boolean); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.capture_work_accounting(app uuid, target uuid, backfill boolean DEFAULT false) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
  -- Take the same lock in both live and seed captures. Read the aggregate
  -- in a separate statement so it sees the preceding capture's commit.
  PERFORM pg_advisory_xact_lock(hashtextextended('settlement:work:' || app::text || ':' || target::text, 0));
  INSERT INTO settlement_capture (application_id, kind, subject_id, tenant_id, actor_id,
    work_id, record, usage_key, seed)
  SELECT app, 'work_accounting', target, w.tenant_id, w.actor_id, target,
    jsonb_build_object('type', 'work_accounting', 'workId', target,
      'tenantId', w.tenant_id, 'actorId', w.actor_id, 'accounting', jsonb_build_object(
        'allocationRevision', p.allocation_revision, 'periodStart', p.period_start::text,
        'cap', p.cap, 'available', CASE WHEN p.closed THEN 0 ELSE p.cap - p.liability END,
        'childHeld', totals.held, 'committed', totals.committed, 'usageCoverage', CASE WHEN totals.unknown THEN 'unknown' ELSE 'known' END
      )),
    to_jsonb(totals.evidence_key), backfill
  FROM work w JOIN work_credit_reservation p ON (p.application_id, p.work_id) = (w.application_id, w.id)
  CROSS JOIN LATERAL (
    SELECT COALESCE(sum(c.max_charge) FILTER (WHERE c.status IN ('reserved', 'executing', 'pending')), 0) AS held,
      COALESCE(sum(c.committed), 0) AS committed,
      COALESCE(bool_or(c.status IN ('executing', 'pending', 'unresolved')), false) AS unknown,
      md5(string_agg(c.run_id::text || e.key, '' ORDER BY c.run_id)) AS evidence_key
    FROM credit_reservation c
    CROSS JOIN LATERAL (SELECT CASE WHEN c.status IN ('pending', 'settled', 'unresolved')
      THEN settlement_usage_key(c) END AS key) e
    WHERE (c.application_id, c.work_id) = (p.application_id, p.work_id)
  ) totals
  WHERE (w.application_id, w.id) = (app, target) AND work_payload_visible(app, target)
  ON CONFLICT (application_id, kind, subject_id, transaction_id) DO UPDATE
    SET record = EXCLUDED.record, usage_key = EXCLUDED.usage_key;
END;
$$;

--
-- Name: clear_native_placement_candidate(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.clear_native_placement_candidate() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  UPDATE session s SET native_placement_candidate = NULL
  WHERE (s.application_id, s.id) = (NEW.application_id, NEW.session_id)
    AND s.native_placement_candidate IS TRUE;
  RETURN NEW;
END;
$$;

--
-- Name: close_credit_reservations(jsonb); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.close_credit_reservations(targets jsonb) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
    candidate record;
    reservation credit_reservation;
    total record;
BEGIN
    FOR candidate IN
        SELECT c.application_id, c.tenant_id, c.period_start, c.run_id,
               COALESCE(c.work_id = r.work_id AND r.work_dispatch_pending, false) AS pre_dispatch
        FROM jsonb_to_recordset(targets) AS target(application_id uuid, run_id uuid)
        JOIN credit_reservation c ON (c.application_id, c.run_id) = (target.application_id, target.run_id)
        LEFT JOIN run r ON (r.application_id, r.id) = (c.application_id, c.run_id)
        WHERE c.status IN ('reserved', 'executing')
        ORDER BY c.application_id, c.tenant_id, c.period_start, c.run_id
    LOOP
        PERFORM 1 FROM credit_budget b
        WHERE (b.application_id, b.tenant_id, b.period_start) =
              (candidate.application_id, candidate.tenant_id, candidate.period_start) FOR NO KEY UPDATE;
        SELECT c.* INTO reservation FROM credit_reservation c
        WHERE (c.application_id, c.tenant_id, c.run_id) =
              (candidate.application_id, candidate.tenant_id, candidate.run_id) FOR NO KEY UPDATE;
        IF reservation.status = 'reserved' OR (reservation.status = 'executing' AND candidate.pre_dispatch) THEN
            PERFORM settle_credit_reservation(reservation, 'released', 0, 0);
        ELSIF reservation.status = 'executing' THEN
            SELECT * INTO total FROM credit_usage_total(reservation);
            IF total.complete THEN
                PERFORM settle_credit_reservation(reservation, 'settled',
                    least(total.credits, reservation.max_charge)::bigint,
                    greatest(total.credits - reservation.max_charge, 0));
            ELSE
                UPDATE credit_reservation c SET status = 'pending', revision = c.revision + 1,
                    review_at = clock_timestamp() + credit_review_window()
                WHERE (c.application_id, c.tenant_id, c.run_id) =
                      (reservation.application_id, reservation.tenant_id, reservation.run_id);
            END IF;
        END IF;
    END LOOP;
END;
$$;

--
-- Name: close_transitioned_run_credit_holds(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.close_transitioned_run_credit_holds() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    targets jsonb;
BEGIN
    SELECT jsonb_agg(jsonb_build_object('application_id', current_run.application_id, 'run_id', current_run.id))
    INTO targets
    FROM old_runs previous JOIN new_runs current_run USING (application_id, id)
    WHERE previous.status IS DISTINCT FROM current_run.status
      AND current_run.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention');
    IF targets IS NOT NULL THEN
        PERFORM close_credit_reservations(targets);
    END IF;
    RETURN NULL;
END;
$$;

--
-- Name: credit_period_start(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.credit_period_start() RETURNS date
    LANGUAGE sql
    RETURN (date_trunc('month'::text, (clock_timestamp() AT TIME ZONE 'UTC'::text)))::date;

--
-- Name: submission_receipt_retention(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.submission_receipt_retention() RETURNS interval
    LANGUAGE sql IMMUTABLE PARALLEL SAFE
    RETURN ((7)::double precision * '24:00:00'::interval);

--
-- Name: credit_review_window(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.credit_review_window() RETURNS interval
    LANGUAGE sql IMMUTABLE PARALLEL SAFE
    RETURN public.submission_receipt_retention();

--
-- Name: credit_reservation; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.credit_reservation (
    application_id uuid NOT NULL,
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    period_start date NOT NULL,
    allocation_revision bigint NOT NULL,
    session_id uuid,
    actor_id text,
    attempt_id uuid,
    revision bigint DEFAULT 1 NOT NULL,
    max_charge bigint NOT NULL,
    status text DEFAULT 'reserved'::text NOT NULL,
    committed bigint DEFAULT 0 NOT NULL,
    observed_overshoot numeric(50,0) DEFAULT 0 NOT NULL,
    review_at timestamp(3) with time zone,
    visible_until timestamp(3) with time zone,
    work_id uuid,
    CONSTRAINT credit_reservation_check CHECK (((committed >= 0) AND (committed <= max_charge))),
    CONSTRAINT credit_reservation_check1 CHECK (((actor_id IS NULL) = (session_id IS NULL))),
    CONSTRAINT credit_reservation_check2 CHECK (((status = 'pending'::text) = (review_at IS NOT NULL))),
    CONSTRAINT credit_reservation_check3 CHECK ((((status = ANY (ARRAY['reserved'::text, 'released'::text])) AND (attempt_id IS NULL) AND (committed = 0)) OR ((status = ANY (ARRAY['executing'::text, 'pending'::text])) AND (attempt_id IS NOT NULL) AND (committed = 0)) OR ((status = ANY (ARRAY['settled'::text, 'unresolved'::text])) AND (attempt_id IS NOT NULL)))),
    CONSTRAINT credit_reservation_max_charge_check CHECK (((max_charge >= 1) AND (max_charge <= '1000000000000'::bigint))),
    CONSTRAINT credit_reservation_observed_overshoot_check CHECK ((observed_overshoot >= (0)::numeric)),
    CONSTRAINT credit_reservation_revision_check CHECK ((revision > 0))
);

--
-- Name: credit_usage_total(public.credit_reservation); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.credit_usage_total(reservation public.credit_reservation) RETURNS TABLE(credits numeric, complete boolean)
    LANGUAGE sql STABLE
    AS $_$
    WITH observations AS NOT MATERIALIZED (
        SELECT o.* FROM credit_observation o
        WHERE (o.application_id, o.tenant_id, o.run_id) =
              (($1).application_id, ($1).tenant_id, ($1).run_id)
    ), delta_epochs AS (
        SELECT epoch, sum(priced_credits) AS priced_credits,
               count(*) = max(source_sequence) AS contiguous,
               max(source_sequence) FILTER (WHERE complete) = max(source_sequence) AS complete
        FROM observations WHERE basis = 'request_delta' GROUP BY epoch
    ), basis_total AS (
        (SELECT priced_credits, complete FROM observations WHERE basis IN ('thread_cumulative', 'run_cumulative')
         ORDER BY epoch DESC, sequenced DESC, source_sequence DESC LIMIT 1)
        UNION ALL
        SELECT sum(priced_credits), bool_and(contiguous) AND count(*) = max(epoch) + 1
               AND COALESCE((SELECT complete FROM delta_epochs ORDER BY epoch DESC LIMIT 1), false)
        FROM delta_epochs
        HAVING count(*) > 0
    )
    SELECT basis_total.priced_credits + COALESCE(
        (SELECT sum(priced_credits) FROM observations WHERE basis = 'adjustment'), 0
    ), basis_total.complete FROM basis_total;
$_$;

--
-- Name: dispatch_quota; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dispatch_quota (
    scope text NOT NULL,
    max_attempts integer NOT NULL,
    window_ms integer NOT NULL,
    max_concurrent integer NOT NULL,
    cooldown_until timestamp(3) with time zone,
    max_window_tokens bigint,
    CONSTRAINT dispatch_quota_max_attempts_check CHECK ((max_attempts > 0)),
    CONSTRAINT dispatch_quota_max_concurrent_check CHECK ((max_concurrent > 0)),
    CONSTRAINT dispatch_quota_max_window_tokens_check CHECK ((max_window_tokens > 0)),
    CONSTRAINT dispatch_quota_window_ms_check CHECK (((window_ms >= 1) AND (window_ms <= 604800000)))
);

--
-- Name: dispatch_window_available(public.dispatch_quota, integer); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.dispatch_window_available(bucket public.dispatch_quota, request_bound integer) RETURNS boolean
    LANGUAGE sql STABLE
    AS $_$
  SELECT (($1).cooldown_until IS NULL OR ($1).cooldown_until <= statement_timestamp())
    AND NOT EXISTS (
      SELECT 1 FROM dispatch_quota_attempt a WHERE a.scope = ($1).scope
        AND a.started_at > statement_timestamp() - make_interval(secs => ($1).window_ms::float8 / 1000)
      ORDER BY a.started_at DESC OFFSET (($1).max_attempts - 1) LIMIT 1
    )
    AND (request_bound IS NULL OR ($1).max_window_tokens IS NULL OR request_bound + (
      SELECT COALESCE(sum(a.token_bound), 0) FROM dispatch_quota_attempt a WHERE a.scope = ($1).scope
        AND a.started_at > statement_timestamp() - make_interval(secs => ($1).window_ms::float8 / 1000)
    ) <= ($1).max_window_tokens)
    AND (
      SELECT count(*) FROM dispatch_quota_attempt a
      JOIN runner_reservation rr ON rr.attempt_id = a.attempt_id
      WHERE a.scope = ($1).scope AND rr.released_at IS NULL
    ) < ($1).max_concurrent
$_$;

--
-- Name: eligible_route_deployments(uuid, text, text, text, uuid, uuid); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.eligible_route_deployments(app uuid, tenant text, actor text, route text DEFAULT NULL::text, target uuid DEFAULT NULL::uuid, instance uuid DEFAULT NULL::uuid) RETURNS TABLE(route_id text, policy_revision integer, member_position integer, profile_id text, profile_revision integer, adapter text, capabilities jsonb, generation text, native_host text, compatibility jsonb)
    LANGUAGE sql
    AS $$
  SELECT policy.route_id, COALESCE(bound.route_policy_revision, policy.revision),
    member.position, revision.profile_id, revision.revision, revision.adapter,
    revision.capabilities, credential.generation,
    CASE WHEN revision.adapter_kind = 'agent' THEN worker.capacity_host END,
    evidence.compatibility
  FROM route_policy policy
  JOIN route_policy_member member ON
    (member.application_id, member.tenant_id, member.route_id, member.policy_revision) =
    (policy.application_id, policy.tenant_id, policy.route_id, policy.revision)
  JOIN application_profile grant_row ON grant_row.application_id = policy.application_id
    AND grant_row.profile_id = member.profile_id
  JOIN dispatch_profile deployment ON (deployment.profile_id, deployment.revision) =
    (member.profile_id, member.profile_revision)
  JOIN profile_revision revision ON (revision.profile_id, revision.revision) =
    (deployment.profile_id, deployment.revision)
  JOIN worker_registration worker ON (instance IS NULL OR worker.instance_id = instance)
    AND worker.expires_at > clock_timestamp()
    -- Existing reservations identify their worker explicitly and may finish draining.
    AND (instance IS NOT NULL OR NOT worker.draining)
    AND worker.adapters -> revision.adapter -> 'routeBindingVersion' = '1'::jsonb
    AND (revision.adapter_kind <> 'agent'
      OR COALESCE(worker.adapters -> revision.adapter ->> 'nativeStateStore', '') <> '')
  CROSS JOIN LATERAL (
    SELECT jsonb_build_object(
      'transport', deployment.route_transport,
      'endpoint', deployment.qualification ->> 'endpoint',
      'authTransport', deployment.qualification ->> 'authTransport',
      'adapterBuild', deployment.qualification ->> 'adapterBuild',
      'image', deployment.qualification ->> 'image',
      'isolation', deployment.qualification ->> 'isolation',
      'corpusRevision', deployment.qualification ->> 'corpusRevision',
      'dataPolicy', policy.data_policy,
      'nativeStore', CASE WHEN revision.adapter_kind = 'agent'
        THEN worker.adapters -> revision.adapter ->> 'nativeStateStore' END
    ) AS compatibility
  ) evidence
  JOIN dispatch_credential credential ON credential.generation =
    worker.adapters -> revision.adapter -> 'dispatch' ->> 'generation'
    AND credential.account_scope = deployment.account_scope
  LEFT JOIN session bound ON (bound.id, bound.application_id, bound.tenant_id, bound.actor_id)
    = (target, app, tenant, actor)
  LEFT JOIN dispatch_credential prior ON prior.generation = bound.route_credential_generation
  LEFT JOIN native_session_copy c ON (c.application_id, c.session_id, c.id)
    = (bound.application_id, bound.id, bound.native_copy_id)
  WHERE policy.application_id = app AND policy.tenant_id = tenant
    AND (route IS NULL OR policy.route_id = route)
    AND NOT EXISTS (
      SELECT 1 FROM route_policy newer
      WHERE (newer.application_id, newer.tenant_id, newer.route_id) =
            (policy.application_id, policy.tenant_id, policy.route_id)
        AND newer.revision > policy.revision
    )
    AND deployment.route_enabled AND deployment.route_transport = 'api_key'
    AND deployment.route_evidence_ref IS NOT NULL AND deployment.route_eligibility_ref IS NOT NULL
    AND policy.data_policy = ANY(deployment.route_data_policies)
    AND NOT EXISTS (
      SELECT 1 FROM unnest(policy.requires) AS capability(name)
      WHERE revision.capabilities -> capability.name IS DISTINCT FROM 'true'::jsonb
    )
    AND qualified_dispatch_credential(deployment.*, revision.*, credential.*, worker.*)
    AND (target IS NULL OR (
      bound.id IS NOT NULL AND bound.route_deletion_requested_at IS NULL
      AND (bound.route_id, bound.profile_id, bound.profile_revision) =
          (policy.route_id, revision.profile_id, revision.revision)
      AND prior.account_scope = credential.account_scope AND prior.fingerprint = credential.fingerprint
      AND CASE WHEN bound.native_placement_generation IS NULL THEN
        bound.route_compatibility = evidence.compatibility
          AND (revision.adapter_kind <> 'agent' OR bound.route_host = worker.capacity_host)
      ELSE
        revision.adapter = 'codex' AND native_session_open(bound.*)
          AND worker.adapters -> revision.adapter -> 'nativePlacementVersion' = '1'::jsonb
          AND bound.route_compatibility - 'nativeStore' = evidence.compatibility - 'nativeStore'
          AND ((c.host = worker.capacity_host AND c.store = evidence.compatibility ->> 'nativeStore'
                AND c.volume_destroyed_at IS NULL AND c.cleanup_after IS NULL)
            OR (bound.native_bundle_id IS NOT NULL
                AND bound.native_turn_evidence ->> 'checkpointId' = bound.native_bundle_id::text))
      END
    ))
$$;

--
-- Name: enforce_bound_session_source(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.enforce_bound_session_source() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF NEW.reconstructed_from IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM session source
    WHERE source.application_id = NEW.application_id AND source.tenant_id = NEW.tenant_id
      AND source.actor_id = NEW.actor_id AND source.id = NEW.reconstructed_from
      AND source.deletion_requested_at IS NULL AND source.route_deletion_requested_at IS NULL
  ) THEN
    RAISE EXCEPTION 'Reconstruction requires a source within the actor scope'
      USING ERRCODE = 'check_violation';
  END IF;
  IF NEW.route_id IS NULL AND EXISTS (
    SELECT 1 FROM profile_revision p WHERE (p.profile_id, p.revision) =
      (NEW.profile_id, NEW.profile_revision) AND p.adapter = 'openai-responses'
  ) THEN
    RAISE EXCEPTION 'The Responses deployment requires a qualified route binding'
      USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END;
$$;

--
-- Name: enforce_dispatch_revision(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.enforce_dispatch_revision() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF OLD.status = 'queued' AND NEW.status = 'running' AND OLD.dispatch_revision IS NOT NULL
    AND NOT EXISTS (
      SELECT 1 FROM dispatch_scheduler_pool p
      JOIN runner_reservation rr ON (rr.application_id, rr.run_id, rr.fence, rr.scheduler_pool) =
        (p.application_id, p.run_id, NEW.fence, p.pool_scope)
      WHERE (p.application_id, p.run_id, p.revision) = (OLD.application_id, OLD.id, OLD.dispatch_revision)
        -- A timely claim holds the pool lock through reservation and commit.
        AND p.expires_at > transaction_timestamp()
        AND rr.released_at IS NULL AND rr.revoked_at IS NULL
        AND current_setting('patina.dispatch_revision', true) = p.revision::text
    )
  THEN RETURN NULL;
  END IF;
  RETURN NEW;
END;
$$;

--
-- Name: enforce_qualified_reservation(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.enforce_qualified_reservation() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF OLD.status <> 'queued' OR NEW.status <> 'running' THEN
    RETURN NEW;
  END IF;

  IF EXISTS (
    SELECT 1 FROM session s
    JOIN dispatch_profile dispatch
      ON (dispatch.profile_id, dispatch.revision) = (s.profile_id, s.profile_revision)
    JOIN profile_revision pinned_profile
      ON (pinned_profile.profile_id, pinned_profile.revision) = (dispatch.profile_id, dispatch.revision)
    WHERE s.id = OLD.session_id AND s.application_id = OLD.application_id
      AND NOT EXISTS (
        SELECT 1 FROM runner_reservation r
        JOIN dispatch_credential credential ON credential.generation = r.credential_generation
        JOIN worker_registration worker ON worker.instance_id = r.instance_id
        WHERE r.application_id = OLD.application_id AND r.run_id = OLD.id AND r.fence = NEW.fence
          AND r.revoked_at IS NULL AND r.released_at IS NULL AND r.host_id = worker.capacity_host
          AND r.credential_fingerprint = credential.fingerprint
          AND qualified_dispatch_credential(dispatch.*, pinned_profile.*, credential.*, worker.*)
      )
  ) THEN
    RETURN NULL;
  END IF;
  RETURN NEW;
END;
$$;

--
-- Name: enforce_route_binding_on_claim(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.enforce_route_binding_on_claim() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
  bound session;
BEGIN
  IF OLD.status <> 'queued' OR NEW.status <> 'running' THEN
    RETURN NEW;
  END IF;
  SELECT * INTO STRICT bound FROM session s
  WHERE s.application_id = OLD.application_id AND s.id = OLD.session_id;
  IF bound.route_id IS NULL THEN
    IF EXISTS (
      SELECT 1 FROM profile_revision p WHERE (p.profile_id, p.revision) =
        (bound.profile_id, bound.profile_revision) AND p.adapter = 'openai-responses'
    ) THEN
      RETURN NULL;
    END IF;
    RETURN NEW;
  END IF;
  IF NOT EXISTS (
    SELECT 1 FROM runner_reservation r
    CROSS JOIN LATERAL eligible_route_deployments(
      bound.application_id, bound.tenant_id, bound.actor_id, bound.route_id, bound.id, r.instance_id
    ) eligible
    WHERE r.application_id = OLD.application_id AND r.run_id = OLD.id AND r.fence = NEW.fence
      AND r.revoked_at IS NULL AND r.released_at IS NULL
      AND eligible.generation = r.credential_generation
  ) THEN
    RETURN NULL;
  END IF;
  RETURN NEW;
END;
$$;

--
-- Name: enforce_run_dispatch_capacity(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.enforce_run_dispatch_capacity() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF OLD.status = 'queued' AND NEW.status = 'running'
    AND EXISTS (
      SELECT 1 FROM session s JOIN dispatch_profile p
        ON (p.profile_id, p.revision) = (s.profile_id, s.profile_revision)
      WHERE s.id = OLD.session_id AND s.application_id = OLD.application_id
    ) AND NOT EXISTS (
      SELECT 1 FROM runner_reservation r
      WHERE r.run_id = OLD.id AND r.application_id = OLD.application_id
        AND r.fence = NEW.fence AND r.revoked_at IS NULL AND r.released_at IS NULL
    )
  THEN
    -- A legacy worker's UPDATE returns no claimed row.
    RETURN NULL;
  END IF;
  IF OLD.status IN ('running', 'waiting_approval', 'recovering')
    AND (NEW.fence <> OLD.fence OR NEW.status NOT IN ('running', 'waiting_approval', 'recovering'))
  THEN
    UPDATE runner_reservation SET revoked_at = clock_timestamp()
    WHERE run_id = OLD.id AND application_id = OLD.application_id AND fence = OLD.fence
      AND released_at IS NULL AND revoked_at IS NULL;
  END IF;
  RETURN NEW;
END;
$$;

--
-- Name: enforce_run_fenced_gateway_execution(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.enforce_run_fenced_gateway_execution() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF NEW.status = 'running' AND NEW.gateway_claim_binding IS NULL THEN
    RAISE EXCEPTION 'A fenced gateway run requires a compatible worker claim'
      USING ERRCODE = 'check_violation';
  END IF;
  IF NEW.status NOT IN ('queued', 'running', 'waiting_approval', 'recovering') THEN
    NEW.gateway_fenced_token := NULL;
  END IF;
  RETURN NEW;
END;
$$;

--
-- Name: enforce_work_claim(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.enforce_work_claim() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF OLD.work_id IS NULL OR OLD.status <> 'queued' OR NEW.status <> 'running' THEN RETURN NEW; END IF;
  IF current_setting('patina.work_claim', true) IS DISTINCT FROM '1' THEN RETURN NULL; END IF;
  IF NOT EXISTS (
    SELECT 1 FROM work w
    JOIN work_segment s ON (s.application_id, s.work_id, s.number) = (w.application_id, w.id, w.active_segment)
    JOIN work_credit_reservation p ON (p.application_id, p.work_id) = (w.application_id, w.id)
    JOIN credit_reservation c ON (c.application_id, c.work_id, c.run_id) = (w.application_id, w.id, s.run_id)
    JOIN runner_reservation r ON (r.application_id, r.run_id, r.attempt_id) = (c.application_id, c.run_id, c.attempt_id)
    JOIN worker_registration worker ON worker.instance_id = r.instance_id
    JOIN session sess ON (sess.application_id, sess.id) = (w.application_id, s.session_id)
    JOIN profile_revision pr ON (pr.profile_id, pr.revision) = (sess.profile_id, sess.profile_revision)
    WHERE (w.application_id, w.id, s.run_id) = (OLD.application_id, OLD.work_id, OLD.id)
      AND w.status = 'open' AND w.deleting_at IS NULL AND w.deadline_at > clock_timestamp()
      AND r.fence = NEW.fence AND r.released_at IS NULL AND r.revoked_at IS NULL
      AND c.status = 'executing' AND NOT p.closed
      AND NOT EXISTS (SELECT 1 FROM work_tenant_deletion d
        WHERE (d.application_id, d.tenant_id) = (w.application_id, w.tenant_id))
      AND worker.adapters -> pr.adapter -> 'workVersion' = '1'::jsonb
      AND NOT COALESCE((SELECT a.revoked FROM credit_allocation a
        WHERE (a.application_id, a.tenant_id) = (w.application_id, w.tenant_id)
        ORDER BY a.revision DESC LIMIT 1), true)
  ) THEN RETURN NULL; END IF;
  RETURN NEW;
END;
$$;

--
-- Name: enforce_work_session_deletion(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.enforce_work_session_deletion() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF OLD.work_id IS NOT NULL AND OLD.route_deletion_requested_at IS NULL
     AND NEW.route_deletion_requested_at IS NOT NULL
     AND NOT EXISTS (SELECT 1 FROM work w
       WHERE (w.application_id, w.id) = (OLD.application_id, OLD.work_id) AND w.deleting_at IS NOT NULL)
  THEN RETURN NULL; END IF;
  RETURN NEW;
END;
$$;

--
-- Name: expire_credit_reviews(integer); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.expire_credit_reviews(batch_size integer) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
    candidate record;
    reservation credit_reservation;
BEGIN
    FOR candidate IN
        SELECT * FROM (
            SELECT application_id, tenant_id, period_start, run_id FROM credit_reservation
            WHERE status = 'pending' AND review_at <= statement_timestamp()
            ORDER BY review_at, application_id, tenant_id, run_id LIMIT batch_size
        ) due ORDER BY application_id, tenant_id, period_start, run_id
    LOOP
        PERFORM 1 FROM credit_budget
        WHERE (application_id, tenant_id, period_start) =
              (candidate.application_id, candidate.tenant_id, candidate.period_start) FOR NO KEY UPDATE SKIP LOCKED;
        IF NOT FOUND THEN
            CONTINUE;
        END IF;
        SELECT * INTO reservation FROM credit_reservation
        WHERE (application_id, tenant_id, run_id) =
              (candidate.application_id, candidate.tenant_id, candidate.run_id) FOR NO KEY UPDATE;
        IF reservation.status = 'pending' AND reservation.review_at <= statement_timestamp() THEN
            PERFORM settle_credit_reservation(reservation, 'unresolved',
                reservation.max_charge, reservation.observed_overshoot);
        END IF;
    END LOOP;
END;
$$;

--
-- Name: hide_deleted_session_accounting(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.hide_deleted_session_accounting() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    UPDATE credit_reservation
    SET session_id = NULL, actor_id = NULL
    WHERE application_id = NEW.application_id AND session_id = NEW.id;
    RETURN NEW;
END;
$$;

--
-- Name: immutable_work_checkpoint(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.immutable_work_checkpoint() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  RAISE EXCEPTION 'Work checkpoints are immutable' USING ERRCODE = 'check_violation';
END;
$$;

--
-- Name: invalidate_gateway_grants(uuid, bigint); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.invalidate_gateway_grants(app_id uuid, current_generation bigint) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
  WITH stopped AS (
    UPDATE run r SET status = 'failed', gateway_token = NULL, gateway_fenced_token = NULL,
      failure_code = 'tool_gateway_unavailable', failure_message = 'The gateway registration changed.',
      last_event_seq = r.last_event_seq + 1, finished_at = now(), updated_at = now()
    WHERE r.application_id = app_id AND r.status = 'queued'
      AND r.gateway_registration_generation IS DISTINCT FROM current_generation
      AND (r.gateway_token IS NOT NULL OR r.gateway_fenced_token IS NOT NULL
        OR (r.work_id IS NOT NULL AND r.gateway_version IS NOT NULL))
    RETURNING r.id, r.last_event_seq
  )
  INSERT INTO run_event (application_id, run_id, seq, type, payload)
  SELECT app_id, s.id, s.last_event_seq, 'run.failed',
    '{"failure":{"code":"tool_gateway_unavailable","message":"The gateway registration changed."}}'::jsonb
  FROM stopped s;

  UPDATE run r SET gateway_token = NULL, gateway_fenced_token = NULL,
    cancel_requested_at = CASE
      WHEN r.gateway_registration_generation IS NULL OR r.gateway_token IS NOT NULL
      THEN COALESCE(r.cancel_requested_at, now()) ELSE r.cancel_requested_at END
  WHERE r.application_id = app_id AND r.gateway_registration_generation IS DISTINCT FROM current_generation
    AND (r.gateway_token IS NOT NULL OR r.gateway_fenced_token IS NOT NULL);
END;
$$;

--
-- Name: invalidate_rotated_gateway(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.invalidate_rotated_gateway() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  PERFORM invalidate_gateway_grants(NEW.id, NEW.gateway_registration_generation);
  RETURN NEW;
END;
$$;

--
-- Name: mark_bound_session_deletion(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.mark_bound_session_deletion() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  NEW.route_deletion_requested_at := COALESCE(OLD.route_deletion_requested_at, NEW.deletion_requested_at);
  NEW.deletion_requested_at := NULL;
  RETURN NEW;
END;
$$;

--
-- Name: session; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.session (
    id uuid DEFAULT uuidv7() NOT NULL,
    application_id uuid NOT NULL,
    tenant_id text NOT NULL,
    actor_id text NOT NULL,
    profile_id text NOT NULL,
    profile_revision integer NOT NULL,
    created_at timestamp(3) with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    native_state text,
    deletion_requested_at timestamp(3) with time zone,
    submission_receipt_coverage boolean DEFAULT true NOT NULL,
    route_id text,
    route_policy_revision integer,
    route_credential_generation text,
    route_host text,
    route_compatibility jsonb,
    reconstructed_from uuid,
    route_deletion_requested_at timestamp(3) with time zone,
    native_turn_evidence jsonb,
    work_id uuid,
    native_placement_generation integer,
    native_placement_candidate boolean,
    native_copy_id uuid,
    native_bundle_id uuid,
    execution_policy jsonb,
    workflow_id uuid,
    CONSTRAINT session_execution_policy_object CHECK (((execution_policy IS NULL) OR (jsonb_typeof(execution_policy) = 'object'::text))),
    CONSTRAINT session_route_binding_valid CHECK ((((route_id IS NULL) AND (route_policy_revision IS NULL) AND (route_credential_generation IS NULL) AND (route_host IS NULL) AND (route_compatibility IS NULL) AND (reconstructed_from IS NULL) AND (route_deletion_requested_at IS NULL)) OR ((route_id IS NOT NULL) AND (route_policy_revision IS NOT NULL) AND (route_credential_generation IS NOT NULL) AND (route_compatibility IS NOT NULL) AND (jsonb_typeof(route_compatibility) = 'object'::text) AND (deletion_requested_at IS NULL) AND (reconstructed_from IS DISTINCT FROM id))))
);

--
-- Name: may_clean_bound_session(public.session, uuid); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.may_clean_bound_session(bound public.session, instance uuid) RETURNS boolean
    LANGUAGE sql
    AS $$
  SELECT bound.route_deletion_requested_at IS NOT NULL AND CASE
    WHEN bound.native_placement_generation IS NOT NULL THEN
      native_placement_worker(instance)
      AND NOT EXISTS (SELECT 1 FROM native_session_copy c
        WHERE (c.application_id, c.session_id) = (bound.application_id, bound.id))
      AND NOT EXISTS (SELECT 1 FROM native_checkpoint_bundle b
        WHERE (b.application_id, b.session_id) = (bound.application_id, bound.id))
    ELSE EXISTS (
      SELECT 1 FROM worker_registration worker
      JOIN profile_revision revision ON (revision.profile_id, revision.revision) =
        (bound.profile_id, bound.profile_revision)
      WHERE worker.instance_id = instance AND worker.expires_at > clock_timestamp()
        AND worker.adapters -> revision.adapter -> 'routeBindingVersion' = '1'::jsonb
        AND (revision.adapter_kind <> 'agent' OR (
          worker.capacity_host = bound.route_host
          AND worker.adapters -> revision.adapter ->> 'nativeStateStore' = bound.route_compatibility ->> 'nativeStore'
        ))
    ) END
$$;

--
-- Name: native_placement_worker(uuid, text, text); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.native_placement_worker(instance uuid, owner_host text DEFAULT NULL::text, owner_store text DEFAULT NULL::text) RETURNS boolean
    LANGUAGE sql
    AS $$
  SELECT EXISTS (
    SELECT 1 FROM worker_registration worker
    WHERE worker.instance_id = instance AND worker.expires_at > clock_timestamp()
      AND worker.adapters -> 'codex' -> 'nativePlacementVersion' = '1'::jsonb
      AND worker.capacity_host IS NOT NULL
      AND COALESCE(worker.adapters -> 'codex' ->> 'nativeStateStore', '') <> ''
      AND (owner_host IS NULL OR worker.capacity_host = owner_host)
      AND (owner_store IS NULL OR worker.adapters -> 'codex' ->> 'nativeStateStore' = owner_store)
  )
$$;

--
-- Name: runner_reservation; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.runner_reservation (
    attempt_id uuid NOT NULL,
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    fence integer NOT NULL,
    instance_id uuid NOT NULL,
    host_id text NOT NULL,
    slot integer NOT NULL,
    account_scope text NOT NULL,
    credential_generation text NOT NULL,
    created_at timestamp(3) with time zone DEFAULT clock_timestamp() NOT NULL,
    revoked_at timestamp(3) with time zone,
    released_at timestamp(3) with time zone,
    rate_limited boolean DEFAULT false NOT NULL,
    auth_expired boolean DEFAULT false NOT NULL,
    credential_fingerprint bytea,
    native_copy_id uuid,
    scheduler_pool text,
    service_class text,
    CONSTRAINT runner_reservation_fence_check CHECK ((fence > 0)),
    CONSTRAINT runner_reservation_service_class_check CHECK ((service_class = ANY (ARRAY['interactive'::text, 'background'::text]))),
    CONSTRAINT runner_reservation_slot_check CHECK ((slot > 0))
);

--
-- Name: native_runner_owns_copy(public.session, public.runner_reservation); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.native_runner_owns_copy(bound public.session, reservation public.runner_reservation) RETURNS boolean
    LANGUAGE sql
    AS $$
  SELECT bound.native_placement_generation IS NULL OR (
    native_session_open(bound) AND reservation.native_copy_id = bound.native_copy_id AND EXISTS (
      SELECT 1 FROM native_session_copy c
      WHERE (c.application_id, c.session_id, c.id) = (bound.application_id, bound.id, bound.native_copy_id)
        AND c.generation = bound.native_placement_generation AND c.host = reservation.host_id
        AND c.cleanup_after IS NULL AND c.volume_destroyed_at IS NULL
        AND native_placement_worker(reservation.instance_id, c.host, c.store)
        AND NOT EXISTS (SELECT 1 FROM runner_reservation prior
          WHERE prior.native_copy_id = c.id AND prior.attempt_id <> reservation.attempt_id AND prior.released_at IS NULL)
    )
  )
$$;

--
-- Name: native_session_open(public.session); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.native_session_open(bound public.session) RETURNS boolean
    LANGUAGE sql
    AS $$
  SELECT bound.deletion_requested_at IS NULL AND bound.route_deletion_requested_at IS NULL
    AND (bound.work_id IS NULL OR EXISTS (
      SELECT 1 FROM work w
      WHERE (w.application_id, w.id) = (bound.application_id, bound.work_id)
        AND w.deleting_at IS NULL AND w.deadline_at > clock_timestamp()
        AND NOT EXISTS (SELECT 1 FROM work_tenant_deletion d
          WHERE (d.application_id, d.tenant_id) = (bound.application_id, bound.tenant_id))
    ))
$$;

--
-- Name: operate_dispatch_credential(text, text, text, text); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.operate_dispatch_credential(operation text, target text, who text, replacement text DEFAULT NULL::text) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
DECLARE prior dispatch_credential;
BEGIN
  IF operation IS NULL OR operation NOT IN ('rotate', 'revoke', 'reauthorize')
    OR (operation = 'revoke') <> (replacement IS NULL) THEN
    RAISE EXCEPTION 'Invalid credential operation';
  END IF;
  SELECT * INTO prior FROM dispatch_credential WHERE generation = target FOR UPDATE;
  IF NOT FOUND OR prior.revoked_at IS NOT NULL OR NOT prior.enabled
    OR (operation = 'reauthorize' AND prior.auth_expired_at IS NULL) THEN
    RETURN false;
  END IF;
  IF replacement IS NOT NULL THEN
    INSERT INTO dispatch_credential (generation, account_scope, credential_ref, renewable)
    VALUES (replacement, prior.account_scope, prior.credential_ref, prior.renewable);
  END IF;
  UPDATE dispatch_credential SET enabled = false, revoked_at = clock_timestamp(),
    refresh_lease = NULL, refresh_until = NULL WHERE generation = target;
  INSERT INTO dispatch_credential_audit (generation, action, operator)
  VALUES (target, operation, who);
  IF replacement IS NOT NULL THEN
    INSERT INTO dispatch_credential_audit (generation, action, operator)
    VALUES (replacement, operation, who);
  END IF;
  RETURN true;
END;
$$;

--
-- Name: preserve_dispatch_credential_fingerprint(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.preserve_dispatch_credential_fingerprint() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF OLD.fingerprint IS NOT NULL AND NEW.fingerprint IS DISTINCT FROM OLD.fingerprint THEN
    RAISE EXCEPTION 'Changed key material requires a new credential generation'
      USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END;
$$;

--
-- Name: preserve_parked_work_run(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.preserve_parked_work_run() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF OLD.work_id IS NOT NULL AND OLD.status = 'needs_attention'
    AND (NEW.status <> OLD.status OR NEW.cancel_requested_at IS DISTINCT FROM OLD.cancel_requested_at)
  THEN RETURN NULL; END IF;
  IF OLD.work_id IS NOT NULL AND OLD.status = 'queued' AND NEW.status = 'failed'
    AND NEW.failure_code = 'queue_timeout' THEN RETURN NULL; END IF;
  RETURN NEW;
END;
$$;

--
-- Name: preserve_unscanned_submission_receipt(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.preserve_unscanned_submission_receipt() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM submission_receipt_backfill b
        WHERE NOT b.done AND (OLD.created_at, OLD.id) > (b.cursor_created_at, b.cursor_id)
          AND (OLD.created_at, OLD.id) <= (b.upper_created_at, b.upper_id)
    ) THEN
        PERFORM seed_submission_receipt(OLD);
    END IF;
    RETURN NULL;
END;
$$;

--
-- Name: protect_work_event_pins(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.protect_work_event_pins() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM (SELECT DISTINCT e.application_id, e.run_id FROM deleted_work_events e) gone
    JOIN run r ON (r.application_id, r.id) = (gone.application_id, gone.run_id)
    JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
    WHERE r.work_id IS NOT NULL AND work_pin_valid(r.application_id, r.work_id, s.profile_id, s.profile_revision, s.route_id)
  ) THEN
    RAISE EXCEPTION 'Cannot purge an unexpired Work event pin' USING ERRCODE = 'check_violation';
  END IF;
  RETURN NULL;
END;
$$;

--
-- Name: publish_settlement_batch(uuid, integer); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.publish_settlement_batch(app uuid, batch_size integer) RETURNS integer
    LANGUAGE plpgsql
    AS $$
DECLARE
  staged settlement_capture;
  prior settlement_record;
  watermark bigint;
  start_position bigint;
BEGIN
  INSERT INTO settlement_watermark (application_id) VALUES (app) ON CONFLICT DO NOTHING;
  SELECT w.position INTO watermark FROM settlement_watermark w WHERE w.application_id = app
  FOR NO KEY UPDATE OF w SKIP LOCKED;
  IF NOT FOUND THEN RETURN 0; END IF;
  start_position := watermark;
  FOR staged IN SELECT c.* FROM settlement_capture c WHERE c.application_id = app ORDER BY c.id LIMIT batch_size
  LOOP
    DELETE FROM settlement_capture c WHERE c.id = staged.id;
    -- A concurrent deletion can erase an already captured row.
    IF NOT FOUND THEN CONTINUE; END IF;
    IF staged.work_id IS NOT NULL AND NOT work_payload_visible(app, staged.work_id) THEN CONTINUE; END IF;
    SELECT r.* INTO prior FROM settlement_record r
    WHERE (r.application_id, r.kind, r.subject_id) = (app, staged.kind, staged.subject_id)
    ORDER BY r.position DESC LIMIT 1;
    IF FOUND AND staged.kind = 'run_settlement' AND staged.record->>'terminalStatus' IS NULL
      AND prior.record->>'terminalStatus' IS NOT NULL
    THEN
      -- Late evidence can arrive after the run payload rolled over.
      staged.record := staged.record || jsonb_build_object(
        'terminalStatus', prior.record->'terminalStatus', 'usage', prior.record->'usage');
      IF prior.record->>'usage' IS NOT NULL THEN
        staged.usage_key := jsonb_build_array(prior.record->'usage', staged.usage_key->1);
      END IF;
    END IF;
    IF FOUND AND (staged.seed OR (prior.record = staged.record AND prior.usage_key IS NOT DISTINCT FROM staged.usage_key))
    THEN CONTINUE; END IF;
    watermark := watermark + 1;
    INSERT INTO settlement_record (application_id, position, kind, subject_id, tenant_id, actor_id,
      session_id, work_id, record, usage_key, usage_sequence, accounting_revision)
    VALUES (app, watermark, staged.kind, staged.subject_id, staged.tenant_id, staged.actor_id,
      staged.session_id, staged.work_id, staged.record, staged.usage_key,
      COALESCE(prior.usage_sequence, 0) + (prior.usage_key IS DISTINCT FROM staged.usage_key)::int,
      CASE WHEN staged.kind = 'run_settlement' THEN (staged.record #>> '{accounting,revision}')::bigint
        ELSE COALESCE(prior.accounting_revision, 0) + (prior.record -> 'accounting' IS DISTINCT FROM staged.record -> 'accounting')::int END);
  END LOOP;
  IF watermark > start_position THEN
    UPDATE settlement_watermark w SET position = watermark WHERE w.application_id = app;
  END IF;
  RETURN (watermark - start_position)::int;
END;
$$;

--
-- Name: dispatch_credential; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dispatch_credential (
    generation text NOT NULL,
    account_scope text NOT NULL,
    credential_ref text NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    auth_expired_at timestamp(3) with time zone,
    verified_at timestamp(3) with time zone,
    verified_until timestamp(3) with time zone,
    fingerprint bytea,
    renewable boolean DEFAULT false NOT NULL,
    revoked_at timestamp(3) with time zone,
    refresh_lease uuid,
    refresh_until timestamp(3) with time zone,
    CONSTRAINT dispatch_credential_verification_valid CHECK ((((verified_at IS NULL) = (verified_until IS NULL)) AND ((verified_at IS NULL) = (fingerprint IS NULL)) AND ((verified_until IS NULL) OR (verified_until > verified_at)) AND ((fingerprint IS NULL) OR (octet_length(fingerprint) = 32)) AND ((refresh_lease IS NULL) = (refresh_until IS NULL)) AND ((refresh_lease IS NULL) OR renewable) AND ((revoked_at IS NULL) OR (NOT enabled))))
);

--
-- Name: dispatch_profile; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dispatch_profile (
    profile_id text NOT NULL,
    revision integer NOT NULL,
    pool_scope text NOT NULL,
    account_scope text NOT NULL,
    model_scope text NOT NULL,
    qualification jsonb,
    qualification_until timestamp(3) with time zone,
    route_enabled boolean DEFAULT false NOT NULL,
    route_transport text,
    route_data_policies text[] DEFAULT '{}'::text[] NOT NULL,
    route_evidence_ref text,
    route_eligibility_ref text,
    qualified_request_tokens integer,
    CONSTRAINT dispatch_profile_check CHECK (((pool_scope <> account_scope) AND (pool_scope <> model_scope) AND (account_scope <> model_scope))),
    CONSTRAINT dispatch_profile_qualification_valid CHECK ((((qualification IS NULL) = (qualification_until IS NULL)) AND ((qualification IS NULL) OR ((jsonb_typeof(qualification) = 'object'::text) AND (qualification ?& ARRAY['kind'::text, 'model'::text, 'endpoint'::text, 'authTransport'::text, 'adapterBuild'::text, 'image'::text, 'isolation'::text, 'corpusRevision'::text, 'observedAt'::text]))))),
    CONSTRAINT dispatch_profile_qualified_request_tokens_check CHECK ((qualified_request_tokens > 0)),
    CONSTRAINT dispatch_profile_route_valid CHECK ((((route_transport IS NULL) OR (route_transport = ANY (ARRAY['api_key'::text, 'subscription'::text]))) AND ((NOT route_enabled) OR ((NOT (route_transport IS DISTINCT FROM 'api_key'::text)) AND (route_evidence_ref IS NOT NULL) AND (route_eligibility_ref IS NOT NULL) AND (cardinality(route_data_policies) > 0)))))
);

--
-- Name: profile_revision; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.profile_revision (
    profile_id text NOT NULL,
    revision integer NOT NULL,
    adapter_kind public.adapter_kind NOT NULL,
    adapter text NOT NULL,
    capabilities jsonb NOT NULL,
    settings jsonb DEFAULT '{}'::jsonb NOT NULL,
    credential_ref text,
    deadline_ms integer NOT NULL,
    max_output_tokens integer NOT NULL,
    created_at timestamp(3) with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    allowed_models text[] DEFAULT ARRAY[]::text[] NOT NULL,
    CONSTRAINT profile_revision_limits_positive CHECK (((deadline_ms > 0) AND (max_output_tokens > 0))),
    CONSTRAINT profile_revision_positive CHECK ((revision > 0))
);

--
-- Name: worker_registration; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.worker_registration (
    id uuid DEFAULT uuidv7() NOT NULL,
    instance_id uuid NOT NULL,
    adapters jsonb NOT NULL,
    registered_at timestamp(3) with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    expires_at timestamp(3) with time zone NOT NULL,
    capacity_host text,
    draining boolean DEFAULT false NOT NULL,
    slots integer DEFAULT 1 NOT NULL,
    worker_id text,
    CONSTRAINT worker_registration_adapters_object CHECK ((jsonb_typeof(adapters) = 'object'::text)),
    CONSTRAINT worker_registration_expiry_order CHECK ((expires_at >= registered_at)),
    CONSTRAINT worker_registration_slots_positive CHECK ((slots > 0))
);

--
-- Name: qualified_codex_dispatch_credential(public.dispatch_profile, public.profile_revision, public.dispatch_credential, public.worker_registration); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.qualified_codex_dispatch_credential(p public.dispatch_profile, revision public.profile_revision, c public.dispatch_credential, worker public.worker_registration) RETURNS boolean
    LANGUAGE sql
    AS $$
  SELECT COALESCE(
    c.account_scope = p.account_scope
    AND c.credential_ref = revision.credential_ref
    AND c.enabled AND c.revoked_at IS NULL AND c.auth_expired_at IS NULL
    AND c.verified_at <= clock_timestamp()
    AND c.verified_until > clock_timestamp()
    AND worker.expires_at > clock_timestamp()
    AND worker.capacity_host IS NOT NULL
    AND EXISTS (SELECT 1 FROM runner_host WHERE id = worker.capacity_host)
    AND revision.adapter = 'codex'
    AND revision.adapter_kind = 'agent'
    AND valid_codex_profile_settings(revision.settings)
    AND COALESCE(revision.settings #>> '{toolPolicy,native}', revision.settings ->> 'tools', 'none') = 'none'
    AND worker.adapters #> '{codex,credentialResolved}' = 'true'::jsonb
    AND worker.adapters #>> '{codex,dispatch,generation}' = c.generation
    AND worker.adapters #>> '{codex,dispatch,credentialRef}' = c.credential_ref
    AND worker.adapters #>> '{codex,dispatch,fingerprint}' = encode(c.fingerprint, 'hex')
    AND p.qualification_until > clock_timestamp()
    AND p.qualification ->> 'kind' = 'live'
    AND p.qualification ->> 'model' = revision.settings ->> 'model'
    AND p.qualification ->> 'endpoint' = 'https://api.openai.com/v1'
    AND p.qualification ->> 'authTransport' = 'api-key-header'
    AND p.qualification ->> 'isolation' = 'posix-process-group/native-none'
    AND p.qualification ->> 'adapterBuild' = worker.adapters #>> '{codex,dispatch,adapterBuild}'
    AND p.qualification ->> 'image' = worker.adapters #>> '{codex,dispatch,image}'
    AND p.qualification ->> 'corpusRevision' = worker.adapters #>> '{codex,dispatch,corpusRevision}'
    , false)
$$;

--
-- Name: qualified_dispatch_credential(public.dispatch_profile, public.profile_revision, public.dispatch_credential, public.worker_registration); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.qualified_dispatch_credential(p public.dispatch_profile, revision public.profile_revision, c public.dispatch_credential, worker public.worker_registration) RETURNS boolean
    LANGUAGE sql
    AS $$
  SELECT CASE WHEN p.route_transport = 'subscription' THEN false ELSE CASE revision.adapter
    WHEN 'openai-responses' THEN qualified_openai_responses_credential(p, revision, c, worker)
    ELSE qualified_codex_dispatch_credential(p, revision, c, worker)
  END END
$$;

--
-- Name: qualified_openai_responses_credential(public.dispatch_profile, public.profile_revision, public.dispatch_credential, public.worker_registration); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.qualified_openai_responses_credential(p public.dispatch_profile, revision public.profile_revision, c public.dispatch_credential, worker public.worker_registration) RETURNS boolean
    LANGUAGE sql
    AS $_$
  SELECT COALESCE(
    revision.adapter = 'openai-responses'
    AND revision.adapter_kind = 'model'
    AND revision.settings ->> 'model' ~ '^[a-z0-9][a-z0-9.-]+-[0-9]{4}-[0-9]{2}-[0-9]{2}$'
    AND revision.credential_ref IS NOT NULL
    AND p.route_transport = 'api_key'
    AND c.account_scope = p.account_scope
    AND c.credential_ref = revision.credential_ref
    AND c.enabled AND c.revoked_at IS NULL AND c.auth_expired_at IS NULL
    AND c.verified_at <= clock_timestamp() AND c.verified_until > clock_timestamp()
    AND worker.expires_at > clock_timestamp()
    AND EXISTS (SELECT 1 FROM runner_host WHERE id = worker.capacity_host)
    AND worker.adapters #> '{openai-responses,credentialResolved}' = 'true'::jsonb
    AND worker.adapters #>> '{openai-responses,dispatch,generation}' = c.generation
    AND worker.adapters #>> '{openai-responses,dispatch,credentialRef}' = c.credential_ref
    AND worker.adapters #>> '{openai-responses,dispatch,fingerprint}' = encode(c.fingerprint, 'hex')
    AND p.qualification_until > clock_timestamp()
    AND p.qualification ->> 'kind' = 'live'
    AND p.qualification ->> 'model' = revision.settings ->> 'model'
    AND p.qualification ->> 'endpoint' = 'https://api.openai.com/v1/responses'
    AND p.qualification ->> 'authTransport' = 'api-key-header'
    AND p.qualification ->> 'isolation' = 'stateless/no-tools'
    AND p.qualification ->> 'corpusRevision' = 'openai-responses-api-key/v1'
    AND p.qualification ->> 'adapterBuild' = worker.adapters #>> '{openai-responses,dispatch,adapterBuild}'
    AND p.qualification ->> 'image' = worker.adapters #>> '{openai-responses,dispatch,image}'
  , false)
$_$;

--
-- Name: record_credit_usage(uuid, text, uuid, uuid, bigint, text, bigint, bigint, boolean, bigint, bigint, boolean, boolean); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.record_credit_usage(app uuid, tenant text, target_run uuid, target_attempt uuid, expected_revision bigint, report_basis text, report_epoch bigint, source_seq bigint, has_source_seq boolean, input_tokens bigint, output_tokens bigint, report_complete boolean, reconcile boolean) RETURNS text
    LANGUAGE plpgsql
    AS $$
DECLARE
    reservation credit_reservation;
    budget credit_budget;
    policy credit_allocation;
    parent work_credit_reservation;
    prior credit_observation;
    latest credit_observation;
    priced numeric;
    total record;
    charge bigint;
    correction bigint;
    overshoot numeric;
    stale_cumulative boolean := false;
BEGIN
    SELECT r.* INTO reservation FROM credit_reservation r
    WHERE r.application_id = app AND r.run_id = target_run AND (tenant IS NULL OR r.tenant_id = tenant);
    IF NOT FOUND THEN
        RETURN CASE WHEN reconcile THEN 'not_found' ELSE 'legacy' END;
    END IF;

    SELECT b.* INTO budget FROM credit_budget b
    WHERE (b.application_id, b.tenant_id, b.period_start) = (app, reservation.tenant_id, reservation.period_start)
    FOR NO KEY UPDATE;
    SELECT r.* INTO reservation FROM credit_reservation r
    WHERE (r.application_id, r.tenant_id, r.run_id) = (app, budget.tenant_id, target_run)
    FOR NO KEY UPDATE;

    IF reconcile THEN
        IF reservation.session_id IS NULL OR reservation.attempt_id IS DISTINCT FROM target_attempt
           OR reservation.visible_until <= clock_timestamp()
           OR (reservation.work_id IS NOT NULL AND NOT work_payload_visible(app, reservation.work_id)) THEN
            RETURN 'not_found';
        END IF;
        IF reservation.allocation_revision <> expected_revision
           OR reservation.status NOT IN ('pending', 'settled', 'unresolved') THEN
            RETURN 'conflict';
        END IF;
    ELSIF reservation.status <> 'executing' THEN
        RETURN 'conflict';
    END IF;

    IF report_basis = 'request_delta' AND source_seq = 0 THEN
        RETURN 'conflict';
    END IF;

    IF reconcile AND reservation.status = 'pending' AND reservation.review_at <= clock_timestamp() THEN
        PERFORM settle_credit_reservation(reservation, 'unresolved',
            reservation.max_charge, reservation.observed_overshoot);
        SELECT r.* INTO reservation FROM credit_reservation r
        WHERE (r.application_id, r.tenant_id, r.run_id) = (app, budget.tenant_id, target_run);
    END IF;

    SELECT a.* INTO policy FROM credit_allocation a
    WHERE (a.application_id, a.tenant_id, a.revision) = (app, reservation.tenant_id, reservation.allocation_revision);
    priced := COALESCE(input_tokens, 0)::numeric * policy.input_token_rate
            + COALESCE(output_tokens, 0)::numeric * policy.output_token_rate;

    SELECT o.* INTO prior FROM credit_observation o
    WHERE (o.application_id, o.tenant_id, o.run_id) = (app, reservation.tenant_id, target_run)
      AND o.basis = report_basis AND o.epoch = report_epoch AND o.sequenced = has_source_seq AND o.source_sequence = source_seq;
    IF FOUND THEN
        IF prior.input_tokens IS NOT DISTINCT FROM record_credit_usage.input_tokens
           AND prior.output_tokens IS NOT DISTINCT FROM record_credit_usage.output_tokens
           AND prior.complete = report_complete THEN
            RETURN 'replayed';
        END IF;
        IF prior.complete OR report_complete IS DISTINCT FROM true THEN
            RETURN 'conflict';
        END IF;
    END IF;
    SELECT o.* INTO latest FROM credit_observation o
    WHERE (o.application_id, o.tenant_id, o.run_id) = (app, reservation.tenant_id, target_run)
      AND o.basis <> 'adjustment'
    ORDER BY o.basis, o.epoch DESC, o.sequenced DESC, o.source_sequence DESC LIMIT 1;
    IF report_basis = 'adjustment' THEN
        IF NOT FOUND OR NOT reconcile THEN
            RETURN 'conflict';
        END IF;
    ELSIF FOUND THEN
        IF latest.basis <> report_basis THEN
            RETURN 'conflict';
        END IF;
        stale_cumulative := report_basis <> 'request_delta' AND
           (report_epoch, has_source_seq, source_seq) < (latest.epoch, latest.sequenced, latest.source_sequence);
    END IF;

    INSERT INTO credit_observation (
        application_id, tenant_id, run_id, basis, epoch, sequenced, source_sequence,
        input_tokens, output_tokens, priced_credits, complete
    ) VALUES (app, reservation.tenant_id, target_run, report_basis, report_epoch, has_source_seq,
              source_seq, input_tokens, output_tokens, priced, report_complete)
    ON CONFLICT (application_id, tenant_id, run_id, basis, epoch, sequenced, source_sequence)
    DO UPDATE SET input_tokens = EXCLUDED.input_tokens, output_tokens = EXCLUDED.output_tokens,
        priced_credits = EXCLUDED.priced_credits, complete = EXCLUDED.complete;
    IF stale_cumulative THEN
        RETURN 'replayed';
    END IF;
    SELECT * INTO total FROM credit_usage_total(reservation);
    charge := greatest(least(total.credits, reservation.max_charge), 0)::bigint;
    overshoot := greatest(total.credits - reservation.max_charge, 0);
    correction := charge - reservation.committed;

    IF reservation.work_id IS NOT NULL THEN
        SELECT p.* INTO STRICT parent FROM work_credit_reservation p
        WHERE (p.application_id, p.work_id) = (app, reservation.work_id);
    END IF;
    IF total.credits < 0 OR (total.complete AND reservation.status IN ('settled', 'unresolved')
       AND ((parent.work_id IS NOT NULL AND parent.liability + correction > parent.cap)
         OR ((parent.work_id IS NULL OR parent.closed) AND budget.committed + budget.held + correction > budget.ceiling))) THEN
        IF prior.run_id IS NULL THEN
            DELETE FROM credit_observation o
            WHERE (o.application_id, o.tenant_id, o.run_id, o.basis, o.epoch, o.sequenced, o.source_sequence) =
                  (app, reservation.tenant_id, target_run, report_basis, report_epoch, has_source_seq, source_seq);
        ELSE
            UPDATE credit_observation o SET input_tokens = prior.input_tokens,
                output_tokens = prior.output_tokens, priced_credits = prior.priced_credits, complete = prior.complete
            WHERE (o.application_id, o.tenant_id, o.run_id, o.basis, o.epoch, o.sequenced, o.source_sequence) =
                  (app, reservation.tenant_id, target_run, report_basis, report_epoch, has_source_seq, source_seq);
        END IF;
        RETURN 'conflict';
    END IF;
    IF reservation.status IN ('settled', 'unresolved') AND NOT total.complete THEN
        RETURN 'applied';
    END IF;
    IF total.complete AND reservation.status IN ('pending', 'settled', 'unresolved') THEN
        PERFORM settle_credit_reservation(reservation, 'settled', charge, overshoot);
    ELSIF reservation.observed_overshoot <> overshoot THEN
        UPDATE credit_reservation r SET observed_overshoot = overshoot, revision = r.revision + 1
        WHERE (r.application_id, r.tenant_id, r.run_id) = (app, reservation.tenant_id, target_run);
    END IF;
    RETURN 'applied';
END;
$$;

--
-- Name: record_removed_resource(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.record_removed_resource() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF TG_TABLE_NAME = 'session' THEN
    IF COALESCE(OLD.deletion_requested_at, OLD.route_deletion_requested_at) IS NULL THEN RETURN NULL; END IF;
    DELETE FROM settlement_capture c WHERE (c.application_id, c.session_id) = (OLD.application_id, OLD.id);
    DELETE FROM settlement_record r WHERE (r.application_id, r.session_id) = (OLD.application_id, OLD.id);
  ELSE
    IF OLD.deleting_at IS NULL THEN RETURN NULL; END IF;
    DELETE FROM settlement_capture c WHERE (c.application_id, c.work_id) = (OLD.application_id, OLD.id);
    DELETE FROM settlement_record r WHERE (r.application_id, r.work_id) = (OLD.application_id, OLD.id);
  END IF;
  INSERT INTO maintenance_receipt (application_id, tenant_id, actor_id, kind, subject_id)
  VALUES (OLD.application_id, OLD.tenant_id, OLD.actor_id, TG_TABLE_NAME, OLD.id)
  ON CONFLICT DO NOTHING;
  RETURN NULL;
END;
$$;

--
-- Name: record_submission_receipt(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.record_submission_receipt() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    DELETE FROM submission_receipt
    WHERE application_id = NEW.application_id AND session_id = NEW.session_id
      AND idempotency_key = NEW.idempotency_key
      AND accepted_at <= statement_timestamp() - submission_receipt_retention();

    INSERT INTO submission_receipt (
        application_id, session_id, idempotency_key, run_id, digest_version, digest,
        profile_id, profile_revision, accepted_at
    )
    SELECT NEW.application_id, NEW.session_id, NEW.idempotency_key, NEW.id,
           CASE WHEN NEW.limit_aware_digest IS NULL THEN 'legacy-v1' ELSE 'limit-aware-v1' END,
           COALESCE(NEW.limit_aware_digest, NEW.request_digest),
           s.profile_id, s.profile_revision, NEW.created_at
    FROM session s
    WHERE s.application_id = NEW.application_id AND s.id = NEW.session_id
      AND s.deletion_requested_at IS NULL
    -- A submit without receipt protection can reuse a key after run retention.
    -- Retain the ambiguity for a full window after the latest acceptance.
    ON CONFLICT (session_id, idempotency_key) DO UPDATE SET
        run_id = EXCLUDED.run_id,
        digest_version = EXCLUDED.digest_version,
        digest = EXCLUDED.digest,
        profile_id = EXCLUDED.profile_id,
        profile_revision = EXCLUDED.profile_revision,
        accepted_at = EXCLUDED.accepted_at,
        key_reused = true;
    RETURN NEW;
END;
$$;

--
-- Name: reject_native_bundle_update(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.reject_native_bundle_update() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  RAISE EXCEPTION 'Native checkpoint bundles are immutable' USING ERRCODE = 'check_violation';
END;
$$;

--
-- Name: reject_route_policy_mutation(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.reject_route_policy_mutation() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  RAISE EXCEPTION 'Publish a new route policy revision' USING ERRCODE = 'check_violation';
END;
$$;

--
-- Name: reject_run_for_deleting_session(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.reject_run_for_deleting_session() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
  bound session;
BEGIN
  SELECT s.* INTO bound FROM session s
  WHERE (s.application_id, s.id) = (NEW.application_id, NEW.session_id) FOR SHARE;
  -- Let the composite FK reject missing or cross-application sessions.
  IF NOT FOUND THEN RETURN NEW; END IF;
  IF bound.work_id IS DISTINCT FROM NEW.work_id THEN RETURN NULL; END IF;
  IF COALESCE(bound.deletion_requested_at, bound.route_deletion_requested_at) IS NOT NULL THEN
    RAISE EXCEPTION 'The session is pending deletion.'
      USING ERRCODE = 'check_violation', CONSTRAINT = 'run_session_pending_deletion';
  END IF;
  IF bound.route_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM eligible_route_deployments(
      bound.application_id, bound.tenant_id, bound.actor_id, bound.route_id, bound.id
    )
  ) THEN
    RETURN NULL;
  END IF;
  RETURN NEW;
END;
$$;

--
-- Name: remove_session_submission_receipts(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.remove_session_submission_receipts() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    DELETE FROM submission_receipt
    WHERE application_id = NEW.application_id AND session_id = NEW.id;
    RETURN NEW;
END;
$$;

--
-- Name: require_bound_cleanup_worker(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.require_bound_cleanup_worker() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF OLD.route_id IS NOT NULL AND NOT may_clean_bound_session(
    OLD, NULLIF(current_setting('patina.route_cleanup_worker', true), '')::uuid
  ) THEN
    RAISE EXCEPTION 'Compatible session cleanup worker required' USING ERRCODE = 'check_violation';
  END IF;
  RETURN OLD;
END;
$$;

--
-- Name: require_run_credit_hold(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.require_run_credit_hold() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM session s JOIN credit_allocation a USING (application_id, tenant_id)
        WHERE s.application_id = NEW.application_id AND s.id = NEW.session_id
          AND NOT EXISTS (
              SELECT 1 FROM credit_entry e
              WHERE (e.application_id, e.tenant_id, e.run_id) = (a.application_id, a.tenant_id, NEW.id)
                AND e.kind = 'reserve' AND e.revision = 1
          )
    ) THEN
        RAISE EXCEPTION 'An allocated workspace requires a credit hold'
            USING ERRCODE = 'check_violation', CONSTRAINT = 'run_requires_credit_hold';
    END IF;
    RETURN NULL;
END;
$$;

--
-- Name: require_work_child_evidence(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.require_work_child_evidence() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM work w
    JOIN work_segment s ON (s.application_id, s.work_id) = (w.application_id, w.id)
    JOIN work_credit_reservation p ON (p.application_id, p.work_id) = (w.application_id, w.id)
    JOIN credit_reservation c ON (c.application_id, c.work_id, c.run_id) = (w.application_id, w.id, s.run_id)
    JOIN session sess ON (sess.application_id, sess.id) = (w.application_id, s.session_id)
    WHERE (s.application_id, s.work_id, s.run_id, s.session_id) = (NEW.application_id, NEW.work_id, NEW.id, NEW.session_id)
      AND (sess.tenant_id, sess.actor_id, sess.work_id) = (w.tenant_id, w.actor_id, w.id)
      AND (c.tenant_id, c.period_start, c.allocation_revision, c.max_charge) =
          (p.tenant_id, p.period_start, p.allocation_revision, p.max_charge)
      AND EXISTS (SELECT 1 FROM work_credit_entry e
        WHERE (e.application_id, e.work_id, e.run_id, e.child_revision) = (c.application_id, c.work_id, c.run_id, 1))
  ) THEN
    RAISE EXCEPTION 'A Work child requires segment and parent-funded credit evidence' USING ERRCODE = 'check_violation';
  END IF;
  RETURN NULL;
END;
$$;

--
-- Name: schedule_native_copy_deletion(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.schedule_native_copy_deletion() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  UPDATE native_session_copy c SET cleanup_after = LEAST(c.cleanup_after, clock_timestamp())
  WHERE (c.application_id, c.session_id) = (NEW.application_id, NEW.id);
  RETURN NEW;
END;
$$;

--
-- Name: scheduler_class_available(text, text); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.scheduler_class_available(pool text, target_class text) RETURNS boolean
    LANGUAGE sql STABLE
    AS $_$
  SELECT capacity > 0 AND active.total < capacity
    AND ($2 = 'interactive' OR capacity = 1 OR active.background < capacity - 1)
  FROM scheduler_pool_capacity($1) AS qualified(capacity)
  CROSS JOIN LATERAL (
    SELECT count(*) AS total, count(*) FILTER (WHERE rr.service_class IS DISTINCT FROM 'interactive') AS background
    FROM dispatch_quota_attempt a JOIN runner_reservation rr ON rr.attempt_id = a.attempt_id
    WHERE a.scope = $1 AND rr.released_at IS NULL
  ) active
$_$;

--
-- Name: scheduler_host_available(text, integer, text); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.scheduler_host_available(host text, slots integer, target_class text) RETURNS boolean
    LANGUAGE sql STABLE
    AS $_$
  SELECT count(*) < $2 AND ($3 = 'interactive' OR $2 = 1
    OR count(*) FILTER (WHERE rr.service_class IS DISTINCT FROM 'interactive') < $2 - 1)
  FROM runner_reservation rr WHERE rr.host_id = $1 AND rr.released_at IS NULL
$_$;

--
-- Name: scheduler_pool_capacity(text); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.scheduler_pool_capacity(pool text) RETURNS integer
    LANGUAGE sql STABLE
    AS $_$
  WITH qualified AS MATERIALIZED (
    SELECT h.id, h.slots, d.account_scope, d.model_scope FROM worker_registration w
    JOIN runner_host h ON h.id = w.capacity_host
    JOIN dispatch_profile d ON d.pool_scope = $1 AND d.route_enabled
    JOIN profile_revision pr ON (pr.profile_id, pr.revision) = (d.profile_id, d.revision)
    JOIN dispatch_credential c ON c.generation = w.adapters -> pr.adapter -> 'dispatch' ->> 'generation'
    WHERE NOT w.draining AND w.adapters -> pr.adapter -> 'schedulerVersion' = '1'::jsonb
      AND qualified_dispatch_credential(d.*, pr.*, c.*, w.*)
  )
  SELECT LEAST(q.max_concurrent,
    COALESCE((SELECT sum(h.slots) FROM (SELECT DISTINCT k.id, k.slots FROM qualified k) h), 0),
    COALESCE((SELECT sum(a.max_concurrent) FROM dispatch_quota a WHERE a.scope IN (SELECT k.account_scope FROM qualified k)), 0),
    COALESCE((SELECT sum(m.max_concurrent) FROM dispatch_quota m WHERE m.scope IN (SELECT k.model_scope FROM qualified k)), 0)
  )::int FROM dispatch_quota q WHERE q.scope = $1
$_$;

--
-- Name: seed_run_settlement(uuid, uuid); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.seed_run_settlement(app uuid, target uuid) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
  owner_work uuid;
  owner_session uuid;
BEGIN
  SELECT COALESCE(c.work_id, r.work_id), COALESCE(c.session_id, r.session_id)
  INTO owner_work, owner_session
  FROM (VALUES (app, target)) AS subject(application_id, run_id)
  LEFT JOIN run r ON (r.application_id, r.id) = (subject.application_id, subject.run_id)
  LEFT JOIN credit_reservation c ON (c.application_id, c.run_id) = (subject.application_id, subject.run_id);
  IF owner_session IS NULL THEN RETURN; END IF;

  IF owner_work IS NOT NULL THEN
    PERFORM 1 FROM work w WHERE (w.application_id, w.id) = (app, owner_work) FOR SHARE OF w;
    IF NOT FOUND THEN RETURN; END IF;
  END IF;
  PERFORM 1 FROM session s WHERE (s.application_id, s.id) = (app, owner_session) FOR SHARE OF s;
  IF NOT FOUND THEN RETURN; END IF;
  PERFORM capture_run_settlement(app, target, true);
END;
$$;

--
-- Name: run; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.run (
    id uuid DEFAULT uuidv7() NOT NULL,
    application_id uuid NOT NULL,
    session_id uuid NOT NULL,
    status public.run_status DEFAULT 'queued'::public.run_status NOT NULL,
    idempotency_key text NOT NULL,
    request_digest bytea NOT NULL,
    input jsonb NOT NULL,
    deadline_ms integer NOT NULL,
    max_output_tokens integer NOT NULL,
    result jsonb,
    failure_code text,
    failure_message text,
    attention text,
    input_tokens integer,
    output_tokens integer,
    fence integer DEFAULT 0 NOT NULL,
    lease_owner text,
    lease_expires_at timestamp(3) with time zone,
    last_event_seq integer DEFAULT 0 NOT NULL,
    cancel_requested_at timestamp(3) with time zone,
    created_at timestamp(3) with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    updated_at timestamp(3) with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    finished_at timestamp(3) with time zone,
    events_purged_at timestamp(3) with time zone,
    attention_at timestamp(3) with time zone,
    gateway_token text,
    instructions jsonb,
    output_schema jsonb,
    usage_observation jsonb,
    limit_aware_digest bytea,
    gateway_version integer,
    gateway_product_fence integer,
    gateway_grant_generation integer,
    gateway_fenced_token text,
    gateway_claim_binding jsonb,
    capacity_reason text,
    capacity_retry_at timestamp(3) with time zone,
    capacity_deferrals integer DEFAULT 0 NOT NULL,
    gateway_registration_generation bigint,
    work_id uuid,
    work_attachment_expires_at timestamp(3) with time zone,
    work_dispatch_pending boolean DEFAULT false NOT NULL,
    dispatch_revision bigint,
    dispatch_expirations integer DEFAULT 0 NOT NULL,
    workflow_id uuid,
    model text,
    weight smallint DEFAULT 1 NOT NULL,
    CONSTRAINT run_attention_fields_together CHECK (((attention IS NULL) = (attention_at IS NULL))),
    CONSTRAINT run_attention_matches_status CHECK (((status = 'needs_attention'::public.run_status) = (attention IS NOT NULL))),
    CONSTRAINT run_capacity_wait_valid CHECK ((((capacity_reason IS NULL) = (capacity_retry_at IS NULL)) AND (capacity_reason = ANY (ARRAY['provider_capacity'::text, 'provider_cooldown'::text, 'provider_auth_required'::text, 'runner_capacity'::text])) AND (capacity_deferrals >= 0))),
    CONSTRAINT run_counters_not_negative CHECK (((fence >= 0) AND (last_event_seq >= 0))),
    CONSTRAINT run_failure_matches_status CHECK ((((status = 'failed'::public.run_status) = (failure_code IS NOT NULL)) AND ((failure_code IS NULL) = (failure_message IS NULL)))),
    CONSTRAINT run_fenced_gateway_claim_binding_required CHECK (((gateway_version IS NULL) OR (status <> 'running'::public.run_status) OR (gateway_claim_binding IS NOT NULL))),
    CONSTRAINT run_fenced_gateway_token_only_while_executing CHECK (((gateway_fenced_token IS NULL) OR (status = ANY (ARRAY['queued'::public.run_status, 'running'::public.run_status, 'waiting_approval'::public.run_status, 'recovering'::public.run_status])))),
    CONSTRAINT run_finished_matches_status CHECK (((status = ANY (ARRAY['succeeded'::public.run_status, 'failed'::public.run_status, 'cancelled'::public.run_status])) = (finished_at IS NOT NULL))),
    CONSTRAINT run_gateway_descriptor_valid CHECK ((((gateway_version IS NULL) AND (gateway_product_fence IS NULL) AND (gateway_grant_generation IS NULL) AND (gateway_fenced_token IS NULL) AND (gateway_claim_binding IS NULL)) OR ((gateway_version IS NOT NULL) AND (gateway_version = 1) AND (gateway_product_fence IS NOT NULL) AND (gateway_product_fence > 0) AND (gateway_grant_generation IS NOT NULL) AND (gateway_grant_generation > 0) AND (gateway_token IS NULL)))),
    CONSTRAINT run_gateway_registration_positive CHECK ((gateway_registration_generation > 0)),
    CONSTRAINT run_gateway_token_only_while_executing CHECK (((gateway_token IS NULL) OR (status = ANY (ARRAY['queued'::public.run_status, 'running'::public.run_status, 'waiting_approval'::public.run_status, 'recovering'::public.run_status])))),
    CONSTRAINT run_lease_fields_together CHECK (((lease_owner IS NULL) = (lease_expires_at IS NULL))),
    CONSTRAINT run_lease_matches_status CHECK (((status = ANY (ARRAY['running'::public.run_status, 'waiting_approval'::public.run_status, 'recovering'::public.run_status])) = (lease_owner IS NOT NULL))),
    CONSTRAINT run_limits_positive CHECK (((deadline_ms > 0) AND (max_output_tokens > 0))),
    CONSTRAINT run_purged_only_when_finished CHECK (((events_purged_at IS NULL) OR (finished_at IS NOT NULL))),
    CONSTRAINT run_result_matches_status CHECK (((status = 'succeeded'::public.run_status) = (result IS NOT NULL))),
    CONSTRAINT run_weight_range CHECK (((weight >= 1) AND (weight <= 4)))
);

--
-- Name: seed_submission_receipt(public.run); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.seed_submission_receipt(source public.run) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF source.created_at <= statement_timestamp() - submission_receipt_retention() THEN RETURN; END IF;

    -- A deletion marker either precedes this read or waits and removes the receipt.
    INSERT INTO submission_receipt AS receipt (
        application_id, session_id, idempotency_key, run_id, digest_version, digest,
        profile_id, profile_revision, accepted_at
    )
    SELECT source.application_id, source.session_id, source.idempotency_key, source.id,
           CASE WHEN source.limit_aware_digest IS NULL THEN 'legacy-v1' ELSE 'limit-aware-v1' END,
           COALESCE(source.limit_aware_digest, source.request_digest),
           s.profile_id, s.profile_revision, source.created_at
    FROM session s
    WHERE (s.application_id, s.id) = (source.application_id, source.session_id)
      AND NOT s.submission_receipt_coverage AND s.deletion_requested_at IS NULL
    FOR SHARE OF s
    ON CONFLICT (session_id, idempotency_key) DO UPDATE SET key_reused = true
    WHERE receipt.run_id <> EXCLUDED.run_id AND NOT receipt.key_reused;
END;
$$;

--
-- Name: seed_work_accounting(uuid, uuid); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.seed_work_accounting(app uuid, target uuid) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
  PERFORM 1 FROM work w WHERE (w.application_id, w.id) = (app, target) FOR SHARE OF w;
  IF FOUND THEN
    PERFORM capture_work_accounting(app, target, true);
  END IF;
END;
$$;

--
-- Name: settle_credit_reservation(public.credit_reservation, text, bigint, numeric); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.settle_credit_reservation(reservation public.credit_reservation, next_status text, charge bigint, overshoot numeric) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
    next_revision bigint := reservation.revision + 1;
    hold_change bigint := 0;
    entry_kind text := next_status;
BEGIN
    IF reservation.status IN ('reserved', 'executing', 'pending') THEN
        hold_change := -reservation.max_charge;
        entry_kind := CASE next_status WHEN 'settled' THEN 'settle' WHEN 'released' THEN 'release'
                      ELSE 'unresolved' END;
    ELSE
        entry_kind := 'adjustment';
    END IF;

    -- Released holds require a null attempt_id. The attempt and runner slot
    -- retain their own identity for fencing and physical cleanup.
    UPDATE credit_reservation c
    SET status = next_status, committed = charge, observed_overshoot = overshoot,
        attempt_id = CASE WHEN next_status = 'released' AND c.work_id IS NOT NULL
                          THEN NULL ELSE c.attempt_id END,
        revision = next_revision, review_at = NULL,
        visible_until = COALESCE(c.visible_until, clock_timestamp() + credit_review_window())
    WHERE (c.application_id, c.tenant_id, c.run_id) =
          (reservation.application_id, reservation.tenant_id, reservation.run_id);

    INSERT INTO credit_entry (application_id, tenant_id, run_id, revision, kind, held_delta, committed_delta)
    VALUES (reservation.application_id, reservation.tenant_id, reservation.run_id, next_revision,
            entry_kind, hold_change, charge - reservation.committed);
END;
$$;

--
-- Name: settlement_credit_evidence(public.credit_reservation); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.settlement_credit_evidence(reservation public.credit_reservation) RETURNS jsonb
    LANGUAGE sql STABLE STRICT
    AS $$
  SELECT jsonb_build_object('coverage', CASE WHEN t.complete THEN 'complete' ELSE 'incomplete' END,
    'pricedCredits', t.credits::text)
  FROM credit_usage_total(reservation) t
$$;

--
-- Name: settlement_json_date(timestamp with time zone); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.settlement_json_date(at_time timestamp with time zone) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
    AS $$
  SELECT to_char(at_time AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')
$$;

--
-- Name: settlement_usage_key(public.credit_reservation); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.settlement_usage_key(reservation public.credit_reservation) RETURNS text
    LANGUAGE sql STABLE STRICT
    AS $_$
  SELECT md5(string_agg(md5(to_jsonb(o)::text), '' ORDER BY o.basis, o.epoch, o.sequenced, o.source_sequence))
  FROM credit_observation o
  WHERE (o.application_id, o.tenant_id, o.run_id) = (($1).application_id, ($1).tenant_id, ($1).run_id)
$_$;

--
-- Name: stamp_run_gateway_registration(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.stamp_run_gateway_registration() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE current_generation bigint;
BEGIN
  IF NEW.gateway_token IS NULL AND NEW.gateway_version IS NULL THEN
    NEW.gateway_registration_generation := NULL;
    RETURN NEW;
  END IF;
  SELECT a.gateway_registration_generation INTO current_generation
  FROM application a WHERE a.id = NEW.application_id AND a.tool_gateway_url IS NOT NULL
  FOR SHARE;
  IF current_generation IS NULL OR (NEW.gateway_registration_generation IS NOT NULL
      AND NEW.gateway_registration_generation <> current_generation) THEN
    RAISE EXCEPTION 'The gateway registration is unavailable' USING ERRCODE = 'check_violation';
  END IF;
  IF NEW.gateway_token IS NOT NULL AND EXISTS (
    SELECT 1 FROM session s JOIN dispatch_profile p
      ON (p.profile_id, p.revision) = (s.profile_id, s.profile_revision)
    WHERE s.id = NEW.session_id AND s.application_id = NEW.application_id
  ) THEN
    RAISE EXCEPTION 'This profile requires a fenced gateway grant' USING ERRCODE = 'check_violation';
  END IF;
  NEW.gateway_registration_generation := current_generation;
  RETURN NEW;
END;
$$;

--
-- Name: valid_codex_profile_settings(jsonb); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.valid_codex_profile_settings(settings jsonb) RETURNS boolean
    LANGUAGE sql IMMUTABLE
    AS $$
  SELECT COALESCE(
    jsonb_typeof(settings) = 'object'
    AND jsonb_typeof(settings -> 'model') = 'string' AND settings ->> 'model' <> ''
    AND (NOT settings ? 'effort' OR (
      jsonb_typeof(settings -> 'effort') = 'string' AND settings ->> 'effort' <> ''))
    AND (NOT settings ? 'identity' OR (
      jsonb_typeof(settings -> 'identity') = 'string'
      AND length(settings ->> 'identity')
        + regexp_count((settings ->> 'identity') COLLATE "C", U&'[\+010000-\+10FFFF]') <= 16000
      AND btrim(settings ->> 'identity',
        U&'\0009\000A\000B\000C\000D\0020\00A0\1680\2000\2001\2002\2003\2004\2005\2006\2007\2008\2009\200A\2028\2029\202F\205F\3000\FEFF') <> ''))
    AND (NOT settings ? 'tools' OR settings ->> 'tools' IN ('none', 'read-only-shell'))
    AND CASE
      WHEN NOT settings ? 'gatewayToolTimeoutSeconds' THEN true
      WHEN jsonb_typeof(settings -> 'gatewayToolTimeoutSeconds') = 'number' THEN CASE
        WHEN (settings ->> 'gatewayToolTimeoutSeconds')::numeric BETWEEN 0.5 AND 3601 THEN
          (settings ->> 'gatewayToolTimeoutSeconds')::double precision BETWEEN 1 AND 3600
          AND (settings ->> 'gatewayToolTimeoutSeconds')::double precision =
            trunc((settings ->> 'gatewayToolTimeoutSeconds')::double precision)
        ELSE false
      END
      ELSE false
    END
    AND (NOT settings ? 'toolPolicy' OR CASE
      WHEN jsonb_typeof(settings -> 'toolPolicy') = 'object' THEN
        (settings -> 'toolPolicy') - ARRAY['native', 'gateway'] = '{}'::jsonb
        AND settings #>> '{toolPolicy,native}' IN ('none', 'read-only-shell')
        AND CASE
          WHEN jsonb_typeof(settings #> '{toolPolicy,gateway}') = 'object' THEN
            CASE settings #>> '{toolPolicy,gateway,mode}'
              WHEN 'all' THEN (settings #> '{toolPolicy,gateway}') - 'mode' = '{}'::jsonb
              WHEN 'allowlist' THEN CASE
                WHEN jsonb_typeof(settings #> '{toolPolicy,gateway,tools}') = 'array' THEN
                  (settings #> '{toolPolicy,gateway}') - ARRAY['mode', 'tools'] = '{}'::jsonb
                  AND NOT EXISTS (
                    SELECT 1 FROM jsonb_array_elements(settings #> '{toolPolicy,gateway,tools}') AS tool(value)
                    WHERE jsonb_typeof(tool.value) <> 'string' OR tool.value = '""'::jsonb
                  )
                ELSE false
              END
              ELSE false
            END
          ELSE false
        END
      ELSE false
    END)
    , false)
$$;

--
-- Name: verify_dispatch_credential(text, text, bytea, timestamp with time zone); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.verify_dispatch_credential(target text, who text, proof bytea, valid_until timestamp with time zone) RETURNS boolean
    LANGUAGE sql
    AS $$
  WITH verified AS (
    UPDATE dispatch_credential
    SET verified_at = clock_timestamp(), verified_until = valid_until, fingerprint = proof
    WHERE generation = target AND enabled AND revoked_at IS NULL AND auth_expired_at IS NULL
      AND valid_until > clock_timestamp() AND octet_length(proof) = 32
      AND proof IS NOT NULL AND (fingerprint IS NULL OR fingerprint = proof)
      AND (refresh_until IS NULL OR refresh_until <= clock_timestamp())
    RETURNING generation
  ), audited AS (
    INSERT INTO dispatch_credential_audit (generation, action, operator)
    SELECT generation, 'verify', who FROM verified RETURNING id
  )
  SELECT EXISTS (SELECT 1 FROM audited)
$$;

--
-- Name: work_dispatch_allowed(uuid, uuid); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.work_dispatch_allowed(app uuid, target uuid) RETURNS boolean
    LANGUAGE sql
    AS $$
  SELECT EXISTS (
    SELECT 1 FROM work w
    WHERE (w.application_id, w.id) = (app, target)
      AND w.status = 'open' AND w.deleting_at IS NULL AND w.deadline_at > clock_timestamp()
      AND NOT EXISTS (SELECT 1 FROM work_tenant_deletion d
        WHERE (d.application_id, d.tenant_id) = (w.application_id, w.tenant_id))
      AND NOT COALESCE((SELECT a.revoked FROM credit_allocation a
        WHERE (a.application_id, a.tenant_id) = (w.application_id, w.tenant_id)
        ORDER BY a.revision DESC LIMIT 1), true)
  )
$$;

--
-- Name: work_payload_visible(uuid, uuid); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.work_payload_visible(app uuid, target uuid) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
  SELECT EXISTS (
    SELECT 1 FROM work w
    WHERE (w.application_id, w.id) = (app, target)
      AND w.deleting_at IS NULL AND w.expires_at > statement_timestamp()
      AND NOT EXISTS (SELECT 1 FROM work_tenant_deletion d
        WHERE (d.application_id, d.tenant_id) = (w.application_id, w.tenant_id))
  )
$$;

--
-- Name: work_pin_valid(uuid, uuid, text, integer, text); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.work_pin_valid(app uuid, target uuid, profile text, rev integer, route text) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
  SELECT work_payload_visible(app, target)
    AND EXISTS (SELECT 1 FROM dispatch_profile p JOIN application_profile grant_row
      ON grant_row.profile_id = p.profile_id AND grant_row.application_id = app
      WHERE (p.profile_id, p.revision) = (profile, rev) AND p.route_enabled)
    AND EXISTS (SELECT 1 FROM work w
      JOIN route_policy_member m ON (m.application_id, m.tenant_id) = (w.application_id, w.tenant_id)
      WHERE (w.application_id, w.id) = (app, target)
        AND (m.route_id, m.profile_id, m.profile_revision) = (route, profile, rev)
        AND m.policy_revision = (SELECT max(p.revision) FROM route_policy p
          WHERE (p.application_id, p.tenant_id, p.route_id) = (m.application_id, m.tenant_id, m.route_id)))
    AND NOT COALESCE((SELECT a.revoked FROM credit_allocation a JOIN work w
      ON (a.application_id, a.tenant_id) = (w.application_id, w.tenant_id)
      WHERE (w.application_id, w.id) = (app, target)
      ORDER BY a.revision DESC LIMIT 1), true)
$$;

--
-- Name: bam; Type: TABLE; Schema: pgboss; Owner: -
--

CREATE TABLE pgboss.bam (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    name text NOT NULL,
    version integer NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    queue text,
    table_name text NOT NULL,
    command text NOT NULL,
    error text,
    created_on timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    started_on timestamp with time zone,
    completed_on timestamp with time zone
);

--
-- Name: instance; Type: TABLE; Schema: pgboss; Owner: -
--

CREATE TABLE pgboss.instance (
    id uuid NOT NULL,
    name text,
    host text NOT NULL,
    pid integer NOT NULL,
    version text NOT NULL,
    node_version text NOT NULL,
    application_name text,
    heartbeat_seconds integer NOT NULL,
    supervise boolean NOT NULL,
    schedule boolean NOT NULL,
    migrate boolean NOT NULL,
    persist_queue_stats boolean NOT NULL,
    persist_warnings boolean NOT NULL,
    pool_max integer,
    pool_total integer,
    pool_idle integer,
    pool_waiting integer,
    workers jsonb DEFAULT '[]'::jsonb NOT NULL,
    metrics jsonb,
    config jsonb DEFAULT '{}'::jsonb NOT NULL,
    crash_restarts integer DEFAULT 0 NOT NULL,
    crash_restarts_since timestamp with time zone,
    started_on timestamp with time zone DEFAULT now() NOT NULL,
    heartbeat_on timestamp with time zone DEFAULT now() NOT NULL,
    stopped_on timestamp with time zone
);

--
-- Name: job; Type: TABLE; Schema: pgboss; Owner: -
--

CREATE TABLE pgboss.job (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    name text NOT NULL,
    priority integer DEFAULT 0 NOT NULL,
    data jsonb,
    state pgboss.job_state DEFAULT 'created'::pgboss.job_state NOT NULL,
    retry_limit integer DEFAULT 2 NOT NULL,
    retry_count integer DEFAULT 0 NOT NULL,
    retry_delay integer DEFAULT 0 NOT NULL,
    retry_backoff boolean DEFAULT false NOT NULL,
    retry_delay_max integer,
    expire_seconds integer DEFAULT 900 NOT NULL,
    deletion_seconds integer DEFAULT 604800 NOT NULL,
    singleton_key text,
    singleton_on timestamp without time zone,
    group_id text,
    group_tier text,
    start_after timestamp with time zone DEFAULT now() NOT NULL,
    created_on timestamp with time zone DEFAULT now() NOT NULL,
    started_on timestamp with time zone,
    completed_on timestamp with time zone,
    keep_until timestamp with time zone DEFAULT (now() + '336:00:00'::interval) NOT NULL,
    output jsonb,
    dead_letter text,
    policy text,
    heartbeat_on timestamp with time zone,
    heartbeat_seconds integer,
    blocked boolean DEFAULT false NOT NULL,
    blocking boolean DEFAULT false NOT NULL,
    pending_dependencies integer DEFAULT 0 NOT NULL,
    source_name text,
    source_id uuid,
    source_created_on timestamp with time zone,
    source_retry_count integer,
    source_output jsonb,
    source_root_id uuid,
    trace_context jsonb,
    upsert_by_key boolean
)
PARTITION BY LIST (name);

--
-- Name: job_common; Type: TABLE; Schema: pgboss; Owner: -
--

CREATE TABLE pgboss.job_common (
    id uuid DEFAULT gen_random_uuid() CONSTRAINT job_id_not_null NOT NULL,
    name text CONSTRAINT job_name_not_null NOT NULL,
    priority integer DEFAULT 0 CONSTRAINT job_priority_not_null NOT NULL,
    data jsonb,
    state pgboss.job_state DEFAULT 'created'::pgboss.job_state CONSTRAINT job_state_not_null NOT NULL,
    retry_limit integer DEFAULT 2 CONSTRAINT job_retry_limit_not_null NOT NULL,
    retry_count integer DEFAULT 0 CONSTRAINT job_retry_count_not_null NOT NULL,
    retry_delay integer DEFAULT 0 CONSTRAINT job_retry_delay_not_null NOT NULL,
    retry_backoff boolean DEFAULT false CONSTRAINT job_retry_backoff_not_null NOT NULL,
    retry_delay_max integer,
    expire_seconds integer DEFAULT 900 CONSTRAINT job_expire_seconds_not_null NOT NULL,
    deletion_seconds integer DEFAULT 604800 CONSTRAINT job_deletion_seconds_not_null NOT NULL,
    singleton_key text,
    singleton_on timestamp without time zone,
    group_id text,
    group_tier text,
    start_after timestamp with time zone DEFAULT now() CONSTRAINT job_start_after_not_null NOT NULL,
    created_on timestamp with time zone DEFAULT now() CONSTRAINT job_created_on_not_null NOT NULL,
    started_on timestamp with time zone,
    completed_on timestamp with time zone,
    keep_until timestamp with time zone DEFAULT (now() + '336:00:00'::interval) CONSTRAINT job_keep_until_not_null NOT NULL,
    output jsonb,
    dead_letter text,
    policy text,
    heartbeat_on timestamp with time zone,
    heartbeat_seconds integer,
    blocked boolean DEFAULT false CONSTRAINT job_blocked_not_null NOT NULL,
    blocking boolean DEFAULT false CONSTRAINT job_blocking_not_null NOT NULL,
    pending_dependencies integer DEFAULT 0 CONSTRAINT job_pending_dependencies_not_null NOT NULL,
    source_name text,
    source_id uuid,
    source_created_on timestamp with time zone,
    source_retry_count integer,
    source_output jsonb,
    source_root_id uuid,
    trace_context jsonb,
    upsert_by_key boolean,
    CONSTRAINT job_key_strict_fifo_singleton_key_check CHECK ((NOT ((policy = 'key_strict_fifo'::text) AND (singleton_key IS NULL))))
);

--
-- Name: job_dependency; Type: TABLE; Schema: pgboss; Owner: -
--

CREATE TABLE pgboss.job_dependency (
    child_name text NOT NULL,
    child_id uuid NOT NULL,
    parent_name text NOT NULL,
    parent_id uuid NOT NULL
);

--
-- Name: queue; Type: TABLE; Schema: pgboss; Owner: -
--

CREATE TABLE pgboss.queue (
    name text NOT NULL,
    policy text NOT NULL,
    retry_limit integer NOT NULL,
    retry_delay integer NOT NULL,
    retry_backoff boolean NOT NULL,
    retry_delay_max integer,
    expire_seconds integer NOT NULL,
    retention_seconds integer NOT NULL,
    deletion_seconds integer NOT NULL,
    dead_letter text,
    partition boolean NOT NULL,
    table_name text NOT NULL,
    deferred_count integer DEFAULT 0 NOT NULL,
    blocked_count integer DEFAULT 0 NOT NULL,
    queued_count integer DEFAULT 0 NOT NULL,
    ready_count integer DEFAULT 0 NOT NULL,
    warning_queued integer DEFAULT 0 NOT NULL,
    active_count integer DEFAULT 0 NOT NULL,
    failed_count integer DEFAULT 0 NOT NULL,
    total_count integer DEFAULT 0 NOT NULL,
    retained_count integer,
    retained_on timestamp with time zone,
    created_delta integer DEFAULT 0 NOT NULL,
    completed_delta integer DEFAULT 0 NOT NULL,
    failed_delta integer DEFAULT 0 NOT NULL,
    delta_on timestamp with time zone,
    delta_seconds integer,
    wait_bins integer[],
    run_bins integer[],
    ready_oldest_seconds integer,
    ready_history integer[] DEFAULT '{}'::integer[] NOT NULL,
    heartbeat_seconds integer,
    notify boolean DEFAULT false NOT NULL,
    singletons_active text[],
    monitor_claim_on timestamp with time zone,
    monitor_on timestamp with time zone,
    maintain_on timestamp with time zone,
    created_on timestamp with time zone DEFAULT now() NOT NULL,
    updated_on timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT queue_check CHECK ((dead_letter IS DISTINCT FROM name))
);

--
-- Name: queue_stats; Type: TABLE; Schema: pgboss; Owner: -
--

CREATE TABLE pgboss.queue_stats (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    name text NOT NULL,
    deferred_count integer DEFAULT 0 NOT NULL,
    queued_count integer DEFAULT 0 NOT NULL,
    ready_count integer DEFAULT 0 NOT NULL,
    active_count integer DEFAULT 0 NOT NULL,
    failed_count integer DEFAULT 0 NOT NULL,
    total_count integer DEFAULT 0 NOT NULL,
    created_delta integer,
    completed_delta integer,
    failed_delta integer,
    delta_seconds integer,
    delta_on timestamp with time zone,
    wait_bins integer[],
    run_bins integer[],
    ready_oldest_seconds integer,
    captured_on timestamp with time zone DEFAULT now() NOT NULL
)
PARTITION BY RANGE (captured_on);

--
-- Name: queue_stats_20261205; Type: TABLE; Schema: pgboss; Owner: -
--

CREATE TABLE pgboss.queue_stats_20261205 (
    id uuid DEFAULT gen_random_uuid() CONSTRAINT queue_stats_id_not_null NOT NULL,
    name text CONSTRAINT queue_stats_name_not_null NOT NULL,
    deferred_count integer DEFAULT 0 CONSTRAINT queue_stats_deferred_count_not_null NOT NULL,
    queued_count integer DEFAULT 0 CONSTRAINT queue_stats_queued_count_not_null NOT NULL,
    ready_count integer DEFAULT 0 CONSTRAINT queue_stats_ready_count_not_null NOT NULL,
    active_count integer DEFAULT 0 CONSTRAINT queue_stats_active_count_not_null NOT NULL,
    failed_count integer DEFAULT 0 CONSTRAINT queue_stats_failed_count_not_null NOT NULL,
    total_count integer DEFAULT 0 CONSTRAINT queue_stats_total_count_not_null NOT NULL,
    created_delta integer,
    completed_delta integer,
    failed_delta integer,
    delta_seconds integer,
    delta_on timestamp with time zone,
    wait_bins integer[],
    run_bins integer[],
    ready_oldest_seconds integer,
    captured_on timestamp with time zone DEFAULT now() CONSTRAINT queue_stats_captured_on_not_null NOT NULL
);

--
-- Name: queue_stats_20261206; Type: TABLE; Schema: pgboss; Owner: -
--

CREATE TABLE pgboss.queue_stats_20261206 (
    id uuid DEFAULT gen_random_uuid() CONSTRAINT queue_stats_id_not_null NOT NULL,
    name text CONSTRAINT queue_stats_name_not_null NOT NULL,
    deferred_count integer DEFAULT 0 CONSTRAINT queue_stats_deferred_count_not_null NOT NULL,
    queued_count integer DEFAULT 0 CONSTRAINT queue_stats_queued_count_not_null NOT NULL,
    ready_count integer DEFAULT 0 CONSTRAINT queue_stats_ready_count_not_null NOT NULL,
    active_count integer DEFAULT 0 CONSTRAINT queue_stats_active_count_not_null NOT NULL,
    failed_count integer DEFAULT 0 CONSTRAINT queue_stats_failed_count_not_null NOT NULL,
    total_count integer DEFAULT 0 CONSTRAINT queue_stats_total_count_not_null NOT NULL,
    created_delta integer,
    completed_delta integer,
    failed_delta integer,
    delta_seconds integer,
    delta_on timestamp with time zone,
    wait_bins integer[],
    run_bins integer[],
    ready_oldest_seconds integer,
    captured_on timestamp with time zone DEFAULT now() CONSTRAINT queue_stats_captured_on_not_null NOT NULL
);

--
-- Name: schedule; Type: TABLE; Schema: pgboss; Owner: -
--

CREATE TABLE pgboss.schedule (
    name text NOT NULL,
    key text DEFAULT ''::text NOT NULL,
    kind text DEFAULT 'cron'::text NOT NULL,
    cron text NOT NULL,
    timezone text DEFAULT 'UTC'::text,
    data jsonb,
    options jsonb,
    created_on timestamp with time zone DEFAULT now() NOT NULL,
    updated_on timestamp with time zone DEFAULT now() NOT NULL,
    last_job_id uuid,
    CONSTRAINT schedule_kind_check CHECK ((kind = ANY (ARRAY['cron'::text, 'rrule'::text])))
);

--
-- Name: subscription; Type: TABLE; Schema: pgboss; Owner: -
--

CREATE TABLE pgboss.subscription (
    event text NOT NULL,
    name text NOT NULL,
    created_on timestamp with time zone DEFAULT now() NOT NULL,
    updated_on timestamp with time zone DEFAULT now() NOT NULL
);

--
-- Name: version; Type: TABLE; Schema: pgboss; Owner: -
--

CREATE TABLE pgboss.version (
    version integer NOT NULL,
    cron_on timestamp with time zone,
    bam_on timestamp with time zone,
    flow_on timestamp with time zone,
    reindex_on timestamp with time zone,
    monitor_backoff_on timestamp with time zone
);

--
-- Name: warning; Type: TABLE; Schema: pgboss; Owner: -
--

CREATE TABLE pgboss.warning (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    type text NOT NULL,
    message text NOT NULL,
    data jsonb,
    created_on timestamp with time zone DEFAULT now() NOT NULL
);

--
-- Name: allocation_write_key; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.allocation_write_key (
    id uuid DEFAULT uuidv7() NOT NULL,
    application_id uuid NOT NULL,
    hash bytea NOT NULL,
    label text NOT NULL,
    created_at timestamp(3) with time zone DEFAULT now() NOT NULL,
    revoked_at timestamp(3) with time zone,
    CONSTRAINT allocation_write_key_hash_check CHECK ((octet_length(hash) = 32))
);

--
-- Name: api_key; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.api_key (
    id uuid DEFAULT uuidv7() NOT NULL,
    application_id uuid NOT NULL,
    hash bytea NOT NULL,
    label text NOT NULL,
    created_at timestamp(3) with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    revoked_at timestamp(3) with time zone
);

--
-- Name: application; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.application (
    id uuid DEFAULT uuidv7() NOT NULL,
    name text NOT NULL,
    created_at timestamp(3) with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    max_active_runs integer DEFAULT 4 NOT NULL,
    max_active_runs_per_tenant integer,
    run_quota integer,
    run_quota_window_seconds integer,
    event_retention_days integer DEFAULT 7 NOT NULL,
    run_retention_days integer DEFAULT 30 NOT NULL,
    attention_timeout_hours integer DEFAULT 24 NOT NULL,
    tool_gateway_name text,
    tool_gateway_url text,
    gateway_registration_generation bigint DEFAULT 1 NOT NULL,
    max_gateway_tool_timeout_seconds integer DEFAULT 3600 NOT NULL,
    max_native_tools text DEFAULT 'none'::text NOT NULL,
    allow_subscription boolean DEFAULT false NOT NULL,
    allow_approval_forwarding boolean DEFAULT false NOT NULL,
    max_active_workflow_runs integer DEFAULT 32 NOT NULL,
    max_web_search text DEFAULT 'off'::text NOT NULL,
    box_network_hosts text[] DEFAULT ARRAY[]::text[] NOT NULL,
    box_network_package_sources boolean DEFAULT false NOT NULL,
    weight integer DEFAULT 1 NOT NULL,
    CONSTRAINT application_attention_timeout_positive CHECK ((attention_timeout_hours > 0)),
    CONSTRAINT application_gateway_registration_positive CHECK ((gateway_registration_generation > 0)),
    CONSTRAINT application_limits_positive CHECK (((max_active_runs > 0) AND (max_active_runs_per_tenant > 0) AND (run_quota > 0) AND (run_quota_window_seconds > 0))),
    CONSTRAINT application_max_active_workflow_runs_range CHECK (((max_active_workflow_runs >= 0) AND (max_active_workflow_runs <= 1024))),
    CONSTRAINT application_max_gateway_tool_timeout_range CHECK (((max_gateway_tool_timeout_seconds >= 1) AND (max_gateway_tool_timeout_seconds <= 3600))),
    CONSTRAINT application_max_native_tools_known CHECK ((max_native_tools = ANY (ARRAY['none'::text, 'read-only-shell'::text, 'full'::text]))),
    CONSTRAINT application_max_web_search_known CHECK ((max_web_search = ANY (ARRAY['off'::text, 'cached'::text, 'live'::text]))),
    CONSTRAINT application_retention_positive CHECK (((event_retention_days > 0) AND (event_retention_days <= run_retention_days))),
    CONSTRAINT application_run_quota_fields_together CHECK (((run_quota IS NULL) = (run_quota_window_seconds IS NULL))),
    CONSTRAINT application_run_quota_within_retention CHECK ((run_quota_window_seconds <= (run_retention_days * 86400))),
    CONSTRAINT application_tool_gateway_fields_together CHECK (((tool_gateway_name IS NULL) = (tool_gateway_url IS NULL))),
    CONSTRAINT application_weight_range CHECK (((weight >= 1) AND (weight <= 100)))
);

--
-- Name: application_profile; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.application_profile (
    application_id uuid NOT NULL,
    profile_id text NOT NULL,
    created_at timestamp(3) with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL
);

--
-- Name: attempt; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.attempt (
    id uuid DEFAULT uuidv7() NOT NULL,
    run_id uuid NOT NULL,
    fence integer NOT NULL,
    worker_id text NOT NULL,
    started_at timestamp(3) with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    ended_at timestamp(3) with time zone,
    CONSTRAINT attempt_fence_positive CHECK ((fence > 0))
);

--
-- Name: credit_allocation; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.credit_allocation (
    application_id uuid NOT NULL,
    tenant_id text NOT NULL,
    revision bigint NOT NULL,
    ceiling bigint NOT NULL,
    max_attempt_charge bigint NOT NULL,
    input_token_rate bigint NOT NULL,
    output_token_rate bigint NOT NULL,
    declared_provider_overshoot bigint NOT NULL,
    revoked boolean NOT NULL,
    CONSTRAINT credit_allocation_ceiling_check CHECK (((ceiling >= 0) AND (ceiling <= '1000000000000'::bigint))),
    CONSTRAINT credit_allocation_declared_provider_overshoot_check CHECK (((declared_provider_overshoot >= 0) AND (declared_provider_overshoot <= '1000000000000'::bigint))),
    CONSTRAINT credit_allocation_input_token_rate_check CHECK (((input_token_rate >= 0) AND (input_token_rate <= '1000000000000'::bigint))),
    CONSTRAINT credit_allocation_max_attempt_charge_check CHECK (((max_attempt_charge >= 1) AND (max_attempt_charge <= '1000000000000'::bigint))),
    CONSTRAINT credit_allocation_output_token_rate_check CHECK (((output_token_rate >= 0) AND (output_token_rate <= '1000000000000'::bigint))),
    CONSTRAINT credit_allocation_revision_check CHECK (((revision >= 1) AND (revision <= '9007199254740991'::bigint)))
);

--
-- Name: credit_budget; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.credit_budget (
    application_id uuid NOT NULL,
    tenant_id text NOT NULL,
    period_start date NOT NULL,
    allocation_revision bigint NOT NULL,
    ceiling bigint NOT NULL,
    held bigint DEFAULT 0 NOT NULL,
    committed bigint DEFAULT 0 NOT NULL,
    CONSTRAINT credit_budget_ceiling_check CHECK (((ceiling >= 0) AND (ceiling <= '1000000000000'::bigint))),
    CONSTRAINT credit_budget_committed_check CHECK ((committed >= 0)),
    CONSTRAINT credit_budget_held_check CHECK ((held >= 0)),
    CONSTRAINT credit_budget_liability CHECK (((committed + held) <= ceiling)),
    CONSTRAINT credit_budget_period_start_check CHECK ((EXTRACT(day FROM period_start) = (1)::numeric))
);

--
-- Name: credit_entry; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.credit_entry (
    application_id uuid NOT NULL,
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    revision bigint NOT NULL,
    kind text NOT NULL,
    held_delta bigint NOT NULL,
    committed_delta bigint NOT NULL,
    CONSTRAINT credit_entry_check CHECK ((((kind = 'reserve'::text) AND (revision = 1) AND (held_delta > 0) AND (committed_delta = 0)) OR ((kind = 'release'::text) AND (held_delta < 0) AND (committed_delta = 0)) OR ((kind = ANY (ARRAY['settle'::text, 'unresolved'::text])) AND (held_delta < 0) AND ((committed_delta >= 0) AND (committed_delta <= (- held_delta)))) OR ((kind = 'adjustment'::text) AND (held_delta = 0)))),
    CONSTRAINT credit_entry_kind_check CHECK ((kind = ANY (ARRAY['reserve'::text, 'release'::text, 'settle'::text, 'unresolved'::text, 'adjustment'::text])))
);

--
-- Name: credit_observation; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.credit_observation (
    application_id uuid NOT NULL,
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    basis text NOT NULL,
    epoch bigint NOT NULL,
    sequenced boolean NOT NULL,
    source_sequence bigint NOT NULL,
    input_tokens bigint,
    output_tokens bigint,
    priced_credits numeric(50,0) NOT NULL,
    complete boolean NOT NULL,
    CONSTRAINT credit_observation_basis_check CHECK ((basis = ANY (ARRAY['run_cumulative'::text, 'thread_cumulative'::text, 'request_delta'::text, 'adjustment'::text]))),
    CONSTRAINT credit_observation_check CHECK ((sequenced OR (basis <> ALL (ARRAY['request_delta'::text, 'adjustment'::text])))),
    CONSTRAINT credit_observation_check1 CHECK (((basis <> 'request_delta'::text) OR (source_sequence > 0))),
    CONSTRAINT credit_observation_check2 CHECK (((basis = 'adjustment'::text) OR ((input_tokens >= 0) AND (output_tokens >= 0) AND (priced_credits >= (0)::numeric)))),
    CONSTRAINT credit_observation_check3 CHECK (((basis <> 'adjustment'::text) OR (NOT complete))),
    CONSTRAINT credit_observation_epoch_check CHECK (((epoch >= 0) AND (epoch <= '9007199254740991'::bigint))),
    CONSTRAINT credit_observation_source_sequence_check CHECK (((source_sequence >= 0) AND (source_sequence <= '9007199254740991'::bigint)))
);

--
-- Name: credit_write_key; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.credit_write_key (
    application_id uuid NOT NULL,
    tenant_id text NOT NULL,
    hash bytea NOT NULL,
    CONSTRAINT credit_write_key_hash_check CHECK ((octet_length(hash) = 32))
);

--
-- Name: deleted_run_quota; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.deleted_run_quota (
    application_id uuid NOT NULL,
    created_at timestamp(3) with time zone NOT NULL,
    count integer NOT NULL
);

--
-- Name: dispatch_credential_audit; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dispatch_credential_audit (
    id uuid DEFAULT uuidv7() NOT NULL,
    generation text NOT NULL,
    action text NOT NULL,
    operator text NOT NULL,
    created_at timestamp(3) with time zone DEFAULT now() NOT NULL,
    CONSTRAINT dispatch_credential_audit_action_check CHECK ((action = ANY (ARRAY['rotate'::text, 'revoke'::text, 'reauthorize'::text, 'verify'::text, 'refresh'::text, 'auth_rejected'::text]))),
    CONSTRAINT dispatch_credential_audit_operator_check CHECK (((length(operator) >= 1) AND (length(operator) <= 128)))
);

--
-- Name: dispatch_quota_attempt; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dispatch_quota_attempt (
    scope text NOT NULL,
    attempt_id uuid NOT NULL,
    started_at timestamp(3) with time zone NOT NULL,
    token_bound integer,
    CONSTRAINT dispatch_quota_attempt_token_bound_check CHECK ((token_bound > 0))
);

--
-- Name: dispatch_scheduler_pool; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dispatch_scheduler_pool (
    pool_scope text NOT NULL,
    revision bigint DEFAULT 0 NOT NULL,
    application_id uuid,
    run_id uuid,
    service_class text,
    expires_at timestamp(3) with time zone,
    checked_at timestamp(3) with time zone,
    CONSTRAINT dispatch_scheduler_pool_service_class_check CHECK ((service_class = ANY (ARRAY['interactive'::text, 'background'::text])))
);

--
-- Name: gateway_operation; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.gateway_operation (
    id uuid DEFAULT uuidv7() NOT NULL,
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    fence integer NOT NULL,
    invocation_key uuid NOT NULL
);

--
-- Name: maintenance_receipt; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.maintenance_receipt (
    application_id uuid NOT NULL,
    tenant_id text NOT NULL,
    actor_id text NOT NULL,
    kind text NOT NULL,
    subject_id uuid NOT NULL,
    removed_at timestamp(3) with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT maintenance_receipt_kind_check CHECK ((kind = ANY (ARRAY['session'::text, 'work'::text])))
);

--
-- Name: native_checkpoint_bundle; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.native_checkpoint_bundle (
    id uuid NOT NULL,
    application_id uuid NOT NULL,
    session_id uuid NOT NULL,
    manifest jsonb NOT NULL,
    bytes integer NOT NULL,
    nonce bytea NOT NULL,
    tag bytea NOT NULL,
    ciphertext bytea NOT NULL,
    expires_at timestamp(3) with time zone NOT NULL,
    CONSTRAINT native_checkpoint_bundle_bytes_check CHECK (((bytes >= 1) AND (bytes <= 8388608))),
    CONSTRAINT native_checkpoint_bundle_check CHECK ((octet_length(ciphertext) = bytes)),
    CONSTRAINT native_checkpoint_bundle_nonce_check CHECK ((octet_length(nonce) = 12)),
    CONSTRAINT native_checkpoint_bundle_tag_check CHECK ((octet_length(tag) = 16))
);

--
-- Name: native_session_copy; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.native_session_copy (
    id uuid DEFAULT uuidv7() NOT NULL,
    application_id uuid NOT NULL,
    session_id uuid NOT NULL,
    generation integer NOT NULL,
    host text NOT NULL,
    store text NOT NULL,
    cleanup_after timestamp(3) with time zone,
    volume_destroyed_at timestamp(3) with time zone,
    CONSTRAINT native_session_copy_generation_check CHECK ((generation > 0))
);

--
-- Name: outbox; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.outbox (
    id bigint NOT NULL,
    run_id uuid NOT NULL,
    topic text NOT NULL,
    created_at timestamp(3) with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    dispatched_at timestamp(3) with time zone,
    eligible_at timestamp(3) with time zone DEFAULT now() NOT NULL
);

--
-- Name: outbox_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.outbox_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

--
-- Name: outbox_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.outbox_id_seq OWNED BY public.outbox.id;

--
-- Name: profile; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.profile (
    id text NOT NULL,
    display_name text NOT NULL,
    created_at timestamp(3) with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL
);

--
-- Name: provider_key; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.provider_key (
    id uuid DEFAULT uuidv7() NOT NULL,
    name text NOT NULL,
    provider text NOT NULL,
    sealed_secret bytea,
    key_id text,
    hint text NOT NULL,
    verified_at timestamp(3) with time zone,
    created_at timestamp(3) with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    updated_at timestamp(3) with time zone NOT NULL,
    revoked_at timestamp(3) with time zone,
    models jsonb DEFAULT '[]'::jsonb NOT NULL,
    CONSTRAINT provider_key_hint_check CHECK (((char_length(hint) >= 1) AND (char_length(hint) <= 8))),
    CONSTRAINT provider_key_provider_check CHECK ((provider = 'openai'::text)),
    CONSTRAINT provider_key_revocation_check CHECK (((revoked_at IS NULL) = (sealed_secret IS NOT NULL))),
    CONSTRAINT provider_key_seal_check CHECK (((sealed_secret IS NULL) = (key_id IS NULL)))
);

--
-- Name: route_policy; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.route_policy (
    application_id uuid NOT NULL,
    tenant_id text NOT NULL,
    route_id text NOT NULL,
    revision integer NOT NULL,
    data_policy text NOT NULL,
    requires text[] NOT NULL,
    created_at timestamp(3) with time zone DEFAULT now() NOT NULL,
    service_class text,
    CONSTRAINT route_policy_data_policy_check CHECK ((data_policy ~ '^[a-z0-9][a-z0-9._-]{0,95}$'::text)),
    CONSTRAINT route_policy_requires_check CHECK ((requires <@ ARRAY['textStreaming'::text, 'imageInput'::text, 'tools'::text, 'approvals'::text, 'structuredOutput'::text, 'nativeResume'::text, 'artifacts'::text])),
    CONSTRAINT route_policy_revision_check CHECK ((revision > 0)),
    CONSTRAINT route_policy_route_id_check CHECK ((route_id ~ '^[a-z0-9][a-z0-9._-]{0,95}$'::text)),
    CONSTRAINT route_policy_service_class_check CHECK ((service_class = ANY (ARRAY['interactive'::text, 'background'::text])))
);

--
-- Name: route_policy_member; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.route_policy_member (
    application_id uuid NOT NULL,
    tenant_id text NOT NULL,
    route_id text NOT NULL,
    policy_revision integer NOT NULL,
    profile_id text NOT NULL,
    profile_revision integer NOT NULL,
    "position" integer NOT NULL,
    CONSTRAINT route_policy_member_position_check CHECK ((("position" >= 0) AND ("position" <= 24)))
);

--
-- Name: run_approval; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.run_approval (
    id uuid DEFAULT uuidv7() NOT NULL,
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    fence integer NOT NULL,
    kind text NOT NULL,
    request_digest bytea NOT NULL,
    expires_at timestamp(3) with time zone NOT NULL,
    decision text,
    decided_at timestamp(3) with time zone,
    created_at timestamp(3) with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    CONSTRAINT run_approval_decided_pair CHECK (((decision IS NULL) = (decided_at IS NULL))),
    CONSTRAINT run_approval_decision_known CHECK (((decision IS NULL) OR (decision = ANY (ARRAY['approved'::text, 'declined'::text, 'expired'::text])))),
    CONSTRAINT run_approval_digest_sha256 CHECK ((octet_length(request_digest) = 32)),
    CONSTRAINT run_approval_kind_known CHECK ((kind = ANY (ARRAY['command'::text, 'file_change'::text])))
);

--
-- Name: run_event; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.run_event (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    seq integer NOT NULL,
    type text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamp(3) with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    CONSTRAINT run_event_seq_positive CHECK ((seq > 0))
);

--
-- Name: runner_host; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.runner_host (
    id text NOT NULL,
    slots integer NOT NULL,
    CONSTRAINT runner_host_slots_check CHECK (((slots >= 1) AND (slots <= 1024)))
);

--
-- Name: session_file; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.session_file (
    application_id uuid NOT NULL,
    session_id uuid NOT NULL,
    path text NOT NULL,
    object_key text NOT NULL,
    size integer NOT NULL,
    sha256 bytea NOT NULL,
    origin text NOT NULL,
    run_id uuid,
    updated_at timestamp(3) with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    CONSTRAINT session_file_origin_check CHECK ((((origin = 'application'::text) AND (run_id IS NULL)) OR ((origin = 'agent'::text) AND (run_id IS NOT NULL)))),
    CONSTRAINT session_file_path_check CHECK (((octet_length(path) >= 1) AND (octet_length(path) <= 140))),
    CONSTRAINT session_file_sha256_check CHECK ((octet_length(sha256) = 32)),
    CONSTRAINT session_file_size_check CHECK (((size >= 0) AND (size <= 16777216)))
);

--
-- Name: settlement_backfill; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.settlement_backfill (
    kind text NOT NULL,
    application_id uuid DEFAULT '00000000-0000-0000-0000-000000000000'::uuid NOT NULL,
    subject_id uuid DEFAULT '00000000-0000-0000-0000-000000000000'::uuid NOT NULL,
    done boolean DEFAULT false NOT NULL,
    CONSTRAINT settlement_backfill_kind_check CHECK ((kind = ANY (ARRAY['run'::text, 'credit'::text, 'work'::text])))
);

--
-- Name: settlement_capture; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.settlement_capture (
    id bigint NOT NULL,
    application_id uuid NOT NULL,
    kind text NOT NULL,
    subject_id uuid NOT NULL,
    tenant_id text NOT NULL,
    actor_id text NOT NULL,
    session_id uuid,
    work_id uuid,
    transaction_id text DEFAULT (pg_current_xact_id())::text NOT NULL,
    record jsonb NOT NULL,
    usage_key jsonb,
    seed boolean NOT NULL,
    CONSTRAINT settlement_capture_kind_check CHECK ((kind = ANY (ARRAY['run_settlement'::text, 'work_accounting'::text])))
);

--
-- Name: settlement_capture_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

ALTER TABLE public.settlement_capture ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME public.settlement_capture_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

--
-- Name: settlement_record; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.settlement_record (
    application_id uuid NOT NULL,
    "position" bigint NOT NULL,
    kind text NOT NULL,
    subject_id uuid NOT NULL,
    tenant_id text NOT NULL,
    actor_id text NOT NULL,
    session_id uuid,
    work_id uuid,
    record jsonb NOT NULL,
    usage_key jsonb,
    usage_sequence bigint NOT NULL,
    accounting_revision bigint,
    published_at timestamp(3) with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT settlement_record_kind_check CHECK ((kind = ANY (ARRAY['run_settlement'::text, 'work_accounting'::text])))
);

--
-- Name: settlement_watermark; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.settlement_watermark (
    application_id uuid NOT NULL,
    "position" bigint DEFAULT 0 NOT NULL,
    floor bigint DEFAULT 0 NOT NULL,
    cursor_key uuid DEFAULT gen_random_uuid() NOT NULL
);

--
-- Name: submission_receipt; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.submission_receipt (
    application_id uuid NOT NULL,
    session_id uuid NOT NULL,
    idempotency_key text NOT NULL,
    run_id uuid NOT NULL,
    digest_version text NOT NULL,
    digest bytea NOT NULL,
    profile_id text NOT NULL,
    profile_revision integer NOT NULL,
    accepted_at timestamp(3) with time zone NOT NULL,
    key_reused boolean DEFAULT false NOT NULL,
    CONSTRAINT submission_receipt_digest_version CHECK ((digest_version = ANY (ARRAY['legacy-v1'::text, 'limit-aware-v1'::text])))
);

--
-- Name: submission_receipt_backfill; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.submission_receipt_backfill (
    id boolean NOT NULL,
    cursor_created_at timestamp(3) with time zone NOT NULL,
    cursor_id uuid NOT NULL,
    upper_created_at timestamp(3) with time zone NOT NULL,
    upper_id uuid NOT NULL,
    done boolean NOT NULL,
    CONSTRAINT submission_receipt_backfill_id_check CHECK (id)
);

--
-- Name: subscription_account; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.subscription_account (
    id uuid DEFAULT uuidv7() NOT NULL,
    name text NOT NULL,
    status text DEFAULT 'awaiting_login'::text NOT NULL,
    plan_type text,
    chatgpt_account_id text,
    sealed_auth bytea,
    access_expires_at timestamp(3) with time zone,
    login_user_code text,
    login_verification_url text,
    login_expires_at timestamp(3) with time zone,
    rate_limits jsonb,
    refreshed_at timestamp(3) with time zone,
    refresh_requested_at timestamp(3) with time zone,
    keeper_lease uuid,
    keeper_until timestamp(3) with time zone,
    created_at timestamp(3) with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    revoked_at timestamp(3) with time zone,
    models jsonb DEFAULT '[]'::jsonb NOT NULL,
    CONSTRAINT subscription_account_auth_only_when_active CHECK (((status = 'active'::text) = (sealed_auth IS NOT NULL))),
    CONSTRAINT subscription_account_lease_pair CHECK (((keeper_lease IS NULL) = (keeper_until IS NULL))),
    CONSTRAINT subscription_account_name_format CHECK ((name ~ '^[a-z0-9][a-z0-9-]{0,62}$'::text)),
    CONSTRAINT subscription_account_status_known CHECK ((status = ANY (ARRAY['awaiting_login'::text, 'active'::text, 'expired'::text, 'revoked'::text])))
);

--
-- Name: work; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.work (
    id uuid DEFAULT uuidv7() NOT NULL,
    application_id uuid NOT NULL,
    tenant_id text NOT NULL,
    actor_id text NOT NULL,
    accepted_key text NOT NULL,
    digest bytea NOT NULL,
    controller text NOT NULL,
    version integer DEFAULT 1 NOT NULL,
    status text DEFAULT 'open'::text NOT NULL,
    wait jsonb NOT NULL,
    pending jsonb,
    active_segment integer,
    deadline_at timestamp(3) with time zone NOT NULL,
    expires_at timestamp(3) with time zone NOT NULL,
    due_at timestamp(3) with time zone NOT NULL,
    deleting_at timestamp(3) with time zone,
    CONSTRAINT work_active_segment_check CHECK (((active_segment >= 1) AND (active_segment <= 64))),
    CONSTRAINT work_check CHECK ((expires_at >= deadline_at)),
    CONSTRAINT work_check1 CHECK (((status = 'open'::text) OR ((pending IS NULL) AND (wait = '{"kind": "ready"}'::jsonb)))),
    CONSTRAINT work_check2 CHECK (((deleting_at IS NULL) OR (status <> 'open'::text))),
    CONSTRAINT work_controller_check CHECK (((length(controller) >= 1) AND (length(controller) <= 512))),
    CONSTRAINT work_digest_check CHECK ((octet_length(digest) = 32)),
    CONSTRAINT work_pending_check CHECK (((pending IS NULL) OR (jsonb_typeof(pending) = 'object'::text))),
    CONSTRAINT work_status_check CHECK ((status = ANY (ARRAY['open'::text, 'completed'::text, 'cancelled'::text, 'expired'::text]))),
    CONSTRAINT work_version_check CHECK ((version > 0)),
    CONSTRAINT work_wait_check CHECK (COALESCE(((wait ->> 'kind'::text) = ANY (ARRAY['ready'::text, 'capacity'::text, 'budget_paused'::text, 'approval'::text, 'reconciliation'::text])), false))
);

--
-- Name: work_checkpoint; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.work_checkpoint (
    application_id uuid NOT NULL,
    work_id uuid NOT NULL,
    version integer NOT NULL,
    run_id uuid NOT NULL,
    cursor integer NOT NULL,
    manifest jsonb NOT NULL,
    native_evidence jsonb,
    expires_at timestamp(3) with time zone NOT NULL,
    CONSTRAINT work_checkpoint_cursor_check CHECK ((cursor > 0)),
    CONSTRAINT work_checkpoint_manifest_check CHECK ((octet_length((manifest)::text) <= 4096)),
    CONSTRAINT work_checkpoint_native_evidence_check CHECK ((octet_length((native_evidence)::text) <= 8192)),
    CONSTRAINT work_checkpoint_version_check CHECK ((version > 1))
);

--
-- Name: work_command; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.work_command (
    application_id uuid NOT NULL,
    work_id uuid NOT NULL,
    kind text NOT NULL,
    key text NOT NULL,
    digest bytea NOT NULL,
    accepted_version integer NOT NULL,
    actor_id text NOT NULL,
    old_cap bigint,
    new_cap bigint,
    created_at timestamp(3) with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT work_command_check CHECK ((((kind = 'directive'::text) AND (old_cap IS NULL) AND (new_cap IS NULL)) OR ((kind = 'raise_cap'::text) AND (old_cap IS NOT NULL) AND (new_cap IS NOT NULL) AND (new_cap > old_cap)))),
    CONSTRAINT work_command_digest_check CHECK ((octet_length(digest) = 32)),
    CONSTRAINT work_command_kind_check CHECK ((kind = ANY (ARRAY['directive'::text, 'raise_cap'::text])))
);

--
-- Name: work_credit_entry; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.work_credit_entry (
    id uuid DEFAULT uuidv7() NOT NULL,
    application_id uuid NOT NULL,
    work_id uuid NOT NULL,
    cap_delta bigint DEFAULT 0 NOT NULL,
    liability_delta bigint DEFAULT 0 NOT NULL,
    closes_parent boolean DEFAULT false NOT NULL,
    run_id uuid,
    child_revision bigint,
    created_at timestamp(3) with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT work_credit_entry_cap_delta_check CHECK ((cap_delta >= 0)),
    CONSTRAINT work_credit_entry_check CHECK (((run_id IS NULL) = (child_revision IS NULL))),
    CONSTRAINT work_credit_entry_check1 CHECK (((liability_delta <> 0) = (run_id IS NOT NULL))),
    CONSTRAINT work_credit_entry_check2 CHECK ((num_nonnulls(NULLIF(cap_delta, 0), NULLIF(liability_delta, 0), NULLIF(closes_parent, false)) = 1))
);

--
-- Name: work_credit_reservation; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.work_credit_reservation (
    application_id uuid NOT NULL,
    work_id uuid NOT NULL,
    tenant_id text NOT NULL,
    period_start date NOT NULL,
    allocation_revision bigint NOT NULL,
    max_charge bigint NOT NULL,
    cap bigint DEFAULT 0 NOT NULL,
    liability bigint DEFAULT 0 NOT NULL,
    closed boolean DEFAULT false NOT NULL,
    CONSTRAINT work_credit_reservation_cap_check CHECK (((cap >= 0) AND (cap <= '1000000000000'::bigint))),
    CONSTRAINT work_credit_reservation_check CHECK (((liability >= 0) AND (liability <= cap))),
    CONSTRAINT work_credit_reservation_max_charge_check CHECK ((max_charge > 0))
);

--
-- Name: work_segment; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.work_segment (
    application_id uuid NOT NULL,
    work_id uuid NOT NULL,
    number integer NOT NULL,
    accepted_version integer NOT NULL,
    run_id uuid NOT NULL,
    session_id uuid NOT NULL,
    mode text NOT NULL,
    cursor integer,
    terminal_status text,
    native_evidence jsonb,
    CONSTRAINT work_segment_accepted_version_check CHECK ((accepted_version > 0)),
    CONSTRAINT work_segment_check CHECK (((cursor IS NULL) = (terminal_status IS NULL))),
    CONSTRAINT work_segment_check1 CHECK (((native_evidence IS NULL) OR (terminal_status = 'succeeded'::text))),
    CONSTRAINT work_segment_cursor_check CHECK ((cursor > 0)),
    CONSTRAINT work_segment_mode_check CHECK ((mode = ANY (ARRAY['fresh'::text, 'native'::text, 'reconstruction'::text]))),
    CONSTRAINT work_segment_native_evidence_check CHECK ((octet_length((native_evidence)::text) <= 8192)),
    CONSTRAINT work_segment_number_check CHECK (((number >= 1) AND (number <= 64))),
    CONSTRAINT work_segment_terminal_status_check CHECK ((terminal_status = ANY (ARRAY['succeeded'::text, 'failed'::text, 'cancelled'::text, 'needs_attention'::text])))
);

--
-- Name: work_tenant_deletion; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.work_tenant_deletion (
    application_id uuid NOT NULL,
    tenant_id text NOT NULL,
    completed_at timestamp(3) with time zone
);

--
-- Name: workflow; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.workflow (
    id uuid DEFAULT uuidv7() NOT NULL,
    application_id uuid NOT NULL,
    tenant_id text NOT NULL,
    actor_id text NOT NULL,
    accepted_key text NOT NULL,
    digest bytea NOT NULL,
    request jsonb NOT NULL,
    max_invocations integer NOT NULL,
    max_parallel integer NOT NULL,
    max_attempts integer NOT NULL,
    status text DEFAULT 'running'::text NOT NULL,
    result jsonb,
    failure jsonb,
    last_event_seq integer DEFAULT 0 NOT NULL,
    deadline_at timestamp(3) with time zone NOT NULL,
    due_at timestamp(3) with time zone,
    cancel_requested_at timestamp(3) with time zone,
    gateway_token text,
    gateway_product_fence integer,
    gateway_grant_generation integer,
    created_at timestamp(3) with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    updated_at timestamp(3) with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    finished_at timestamp(3) with time zone,
    CONSTRAINT workflow_digest_sha256 CHECK ((octet_length(digest) = 32)),
    CONSTRAINT workflow_failure_pair CHECK (((status = 'failed'::text) = (failure IS NOT NULL))),
    CONSTRAINT workflow_finished_pair CHECK (((status = 'running'::text) = (finished_at IS NULL))),
    CONSTRAINT workflow_gateway_grant_versions CHECK (((gateway_token IS NULL) OR ((gateway_product_fence > 0) AND (gateway_grant_generation > 0)))),
    CONSTRAINT workflow_gateway_token_only_while_running CHECK (((gateway_token IS NULL) OR (status = 'running'::text))),
    CONSTRAINT workflow_limits_range CHECK (max_invocations BETWEEN 1 AND 1000 AND max_parallel BETWEEN 1 AND 64 AND max_attempts BETWEEN 1 AND 5),
    CONSTRAINT workflow_result_pair CHECK (((status = 'succeeded'::text) = (result IS NOT NULL))),
    CONSTRAINT workflow_running_is_due CHECK (((status = 'running'::text) = (due_at IS NOT NULL))),
    CONSTRAINT workflow_status_known CHECK ((status = ANY (ARRAY['running'::text, 'succeeded'::text, 'failed'::text, 'cancelled'::text])))
);

--
-- Name: workflow_event; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.workflow_event (
    application_id uuid NOT NULL,
    workflow_id uuid NOT NULL,
    seq integer NOT NULL,
    type text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamp(3) with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL
);

--
-- Name: workflow_invocation; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.workflow_invocation (
    application_id uuid NOT NULL,
    workflow_id uuid NOT NULL,
    path text NOT NULL,
    ordinal integer NOT NULL,
    node_id text NOT NULL,
    route_id text NOT NULL,
    label text,
    phase text,
    request jsonb NOT NULL,
    request_digest bytea NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    run_id uuid,
    output jsonb,
    failure_code text,
    failure_message text,
    CONSTRAINT workflow_invocation_counts CHECK (((ordinal > 0) AND (attempts >= 0))),
    CONSTRAINT workflow_invocation_digest_sha256 CHECK ((octet_length(request_digest) = 32)),
    CONSTRAINT workflow_invocation_failure_pair CHECK ((((status = 'failed'::text) = (failure_code IS NOT NULL)) AND ((failure_code IS NULL) = (failure_message IS NULL)))),
    CONSTRAINT workflow_invocation_output_pair CHECK (((status = 'succeeded'::text) = (output IS NOT NULL))),
    CONSTRAINT workflow_invocation_running_has_run CHECK (((status <> 'running'::text) OR (run_id IS NOT NULL))),
    CONSTRAINT workflow_invocation_status_known CHECK ((status = ANY (ARRAY['pending'::text, 'running'::text, 'succeeded'::text, 'failed'::text])))
);

--
-- Name: job_common; Type: TABLE ATTACH; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.job ATTACH PARTITION pgboss.job_common DEFAULT;

--
-- Name: queue_stats_20261205; Type: TABLE ATTACH; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.queue_stats ATTACH PARTITION pgboss.queue_stats_20261205 FOR VALUES FROM ('2026-12-05 00:00:00+00') TO ('2026-12-06 00:00:00+00');

--
-- Name: queue_stats_20261206; Type: TABLE ATTACH; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.queue_stats ATTACH PARTITION pgboss.queue_stats_20261206 FOR VALUES FROM ('2026-12-06 00:00:00+00') TO ('2026-12-07 00:00:00+00');

--
-- Name: outbox id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.outbox ALTER COLUMN id SET DEFAULT nextval('public.outbox_id_seq'::regclass);

--
-- Name: bam bam_pkey; Type: CONSTRAINT; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.bam
    ADD CONSTRAINT bam_pkey PRIMARY KEY (id);

--
-- Name: instance instance_pkey; Type: CONSTRAINT; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.instance
    ADD CONSTRAINT instance_pkey PRIMARY KEY (id);

--
-- Name: job job_pkey; Type: CONSTRAINT; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.job
    ADD CONSTRAINT job_pkey PRIMARY KEY (name, id);

--
-- Name: job_common job_common_pkey; Type: CONSTRAINT; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.job_common
    ADD CONSTRAINT job_common_pkey PRIMARY KEY (name, id);

--
-- Name: job_dependency job_dependency_pkey; Type: CONSTRAINT; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.job_dependency
    ADD CONSTRAINT job_dependency_pkey PRIMARY KEY (child_name, child_id, parent_name, parent_id);

--
-- Name: queue queue_pkey; Type: CONSTRAINT; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.queue
    ADD CONSTRAINT queue_pkey PRIMARY KEY (name);

--
-- Name: queue_stats queue_stats_pkey; Type: CONSTRAINT; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.queue_stats
    ADD CONSTRAINT queue_stats_pkey PRIMARY KEY (id, captured_on);

--
-- Name: queue_stats_20261205 queue_stats_20261205_pkey; Type: CONSTRAINT; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.queue_stats_20261205
    ADD CONSTRAINT queue_stats_20261205_pkey PRIMARY KEY (id, captured_on);

--
-- Name: queue_stats_20261206 queue_stats_20261206_pkey; Type: CONSTRAINT; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.queue_stats_20261206
    ADD CONSTRAINT queue_stats_20261206_pkey PRIMARY KEY (id, captured_on);

--
-- Name: schedule schedule_pkey; Type: CONSTRAINT; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.schedule
    ADD CONSTRAINT schedule_pkey PRIMARY KEY (name, key);

--
-- Name: subscription subscription_pkey; Type: CONSTRAINT; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.subscription
    ADD CONSTRAINT subscription_pkey PRIMARY KEY (event, name);

--
-- Name: version version_pkey; Type: CONSTRAINT; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.version
    ADD CONSTRAINT version_pkey PRIMARY KEY (version);

--
-- Name: warning warning_pkey; Type: CONSTRAINT; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.warning
    ADD CONSTRAINT warning_pkey PRIMARY KEY (id);

--
-- Name: allocation_write_key allocation_write_key_hash_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.allocation_write_key
    ADD CONSTRAINT allocation_write_key_hash_key UNIQUE (hash);

--
-- Name: allocation_write_key allocation_write_key_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.allocation_write_key
    ADD CONSTRAINT allocation_write_key_pkey PRIMARY KEY (id);

--
-- Name: api_key api_key_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.api_key
    ADD CONSTRAINT api_key_pkey PRIMARY KEY (id);

--
-- Name: application application_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.application
    ADD CONSTRAINT application_pkey PRIMARY KEY (id);

--
-- Name: application_profile application_profile_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.application_profile
    ADD CONSTRAINT application_profile_pkey PRIMARY KEY (application_id, profile_id);

--
-- Name: attempt attempt_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.attempt
    ADD CONSTRAINT attempt_pkey PRIMARY KEY (id);

--
-- Name: credit_allocation credit_allocation_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.credit_allocation
    ADD CONSTRAINT credit_allocation_pkey PRIMARY KEY (application_id, tenant_id, revision);

--
-- Name: credit_budget credit_budget_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.credit_budget
    ADD CONSTRAINT credit_budget_pkey PRIMARY KEY (application_id, tenant_id, period_start);

--
-- Name: credit_entry credit_entry_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.credit_entry
    ADD CONSTRAINT credit_entry_pkey PRIMARY KEY (application_id, tenant_id, run_id, revision);

--
-- Name: credit_observation credit_observation_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.credit_observation
    ADD CONSTRAINT credit_observation_pkey PRIMARY KEY (application_id, tenant_id, run_id, basis, epoch, sequenced, source_sequence);

--
-- Name: credit_reservation credit_reservation_application_id_run_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.credit_reservation
    ADD CONSTRAINT credit_reservation_application_id_run_id_key UNIQUE (application_id, run_id);

--
-- Name: credit_reservation credit_reservation_attempt_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.credit_reservation
    ADD CONSTRAINT credit_reservation_attempt_id_key UNIQUE (attempt_id);

--
-- Name: credit_reservation credit_reservation_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.credit_reservation
    ADD CONSTRAINT credit_reservation_pkey PRIMARY KEY (application_id, tenant_id, run_id);

--
-- Name: credit_write_key credit_write_key_hash_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.credit_write_key
    ADD CONSTRAINT credit_write_key_hash_key UNIQUE (hash);

--
-- Name: credit_write_key credit_write_key_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.credit_write_key
    ADD CONSTRAINT credit_write_key_pkey PRIMARY KEY (application_id, tenant_id);

--
-- Name: deleted_run_quota deleted_run_quota_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.deleted_run_quota
    ADD CONSTRAINT deleted_run_quota_pkey PRIMARY KEY (application_id, created_at);

--
-- Name: dispatch_credential_audit dispatch_credential_audit_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dispatch_credential_audit
    ADD CONSTRAINT dispatch_credential_audit_pkey PRIMARY KEY (id);

--
-- Name: dispatch_credential dispatch_credential_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dispatch_credential
    ADD CONSTRAINT dispatch_credential_pkey PRIMARY KEY (generation);

--
-- Name: dispatch_profile dispatch_profile_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dispatch_profile
    ADD CONSTRAINT dispatch_profile_pkey PRIMARY KEY (profile_id, revision);

--
-- Name: dispatch_quota_attempt dispatch_quota_attempt_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dispatch_quota_attempt
    ADD CONSTRAINT dispatch_quota_attempt_pkey PRIMARY KEY (scope, attempt_id);

--
-- Name: dispatch_quota dispatch_quota_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dispatch_quota
    ADD CONSTRAINT dispatch_quota_pkey PRIMARY KEY (scope);

--
-- Name: dispatch_scheduler_pool dispatch_scheduler_pool_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dispatch_scheduler_pool
    ADD CONSTRAINT dispatch_scheduler_pool_pkey PRIMARY KEY (pool_scope);

--
-- Name: gateway_operation gateway_operation_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.gateway_operation
    ADD CONSTRAINT gateway_operation_pkey PRIMARY KEY (id);

--
-- Name: maintenance_receipt maintenance_receipt_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.maintenance_receipt
    ADD CONSTRAINT maintenance_receipt_pkey PRIMARY KEY (application_id, kind, subject_id);

--
-- Name: native_checkpoint_bundle native_checkpoint_bundle_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.native_checkpoint_bundle
    ADD CONSTRAINT native_checkpoint_bundle_pkey PRIMARY KEY (id);

--
-- Name: native_session_copy native_session_copy_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.native_session_copy
    ADD CONSTRAINT native_session_copy_pkey PRIMARY KEY (id);

--
-- Name: outbox outbox_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.outbox
    ADD CONSTRAINT outbox_pkey PRIMARY KEY (id);

--
-- Name: profile profile_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.profile
    ADD CONSTRAINT profile_pkey PRIMARY KEY (id);

--
-- Name: profile_revision profile_revision_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.profile_revision
    ADD CONSTRAINT profile_revision_pkey PRIMARY KEY (profile_id, revision);

--
-- Name: provider_key provider_key_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_key
    ADD CONSTRAINT provider_key_pkey PRIMARY KEY (id);

--
-- Name: route_policy_member route_policy_member_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.route_policy_member
    ADD CONSTRAINT route_policy_member_pkey PRIMARY KEY (application_id, tenant_id, route_id, policy_revision, profile_id, profile_revision);

--
-- Name: route_policy_member route_policy_member_position_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.route_policy_member
    ADD CONSTRAINT route_policy_member_position_key UNIQUE (application_id, tenant_id, route_id, policy_revision, "position");

--
-- Name: route_policy route_policy_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.route_policy
    ADD CONSTRAINT route_policy_pkey PRIMARY KEY (application_id, tenant_id, route_id, revision);

--
-- Name: run_approval run_approval_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run_approval
    ADD CONSTRAINT run_approval_pkey PRIMARY KEY (id);

--
-- Name: run run_dispatch_expirations_valid; Type: CHECK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE public.run
    ADD CONSTRAINT run_dispatch_expirations_valid CHECK (((dispatch_expirations >= 0) AND (dispatch_expirations <= 6))) NOT VALID;

--
-- Name: run_event run_event_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run_event
    ADD CONSTRAINT run_event_pkey PRIMARY KEY (run_id, seq);

--
-- Name: run run_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run
    ADD CONSTRAINT run_pkey PRIMARY KEY (id);

--
-- Name: run run_work_attachment_valid; Type: CHECK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE public.run
    ADD CONSTRAINT run_work_attachment_valid CHECK (((work_attachment_expires_at IS NULL) OR ((work_id IS NOT NULL) AND (NOT (gateway_version IS DISTINCT FROM 1))))) NOT VALID;

--
-- Name: runner_host runner_host_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runner_host
    ADD CONSTRAINT runner_host_pkey PRIMARY KEY (id);

--
-- Name: runner_reservation runner_reservation_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runner_reservation
    ADD CONSTRAINT runner_reservation_pkey PRIMARY KEY (attempt_id);

--
-- Name: session_file session_file_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_file
    ADD CONSTRAINT session_file_pkey PRIMARY KEY (application_id, session_id, path);

--
-- Name: session session_native_placement_valid; Type: CHECK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE public.session
    ADD CONSTRAINT session_native_placement_valid CHECK ((((native_placement_generation IS NULL) AND (native_copy_id IS NULL) AND (native_bundle_id IS NULL)) OR ((native_placement_generation IS NOT NULL) AND (native_placement_generation > 0) AND (native_copy_id IS NOT NULL) AND (route_id IS NOT NULL)))) NOT VALID;

--
-- Name: session session_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session
    ADD CONSTRAINT session_pkey PRIMARY KEY (id);

--
-- Name: settlement_backfill settlement_backfill_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.settlement_backfill
    ADD CONSTRAINT settlement_backfill_pkey PRIMARY KEY (kind);

--
-- Name: settlement_capture settlement_capture_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.settlement_capture
    ADD CONSTRAINT settlement_capture_pkey PRIMARY KEY (id);

--
-- Name: settlement_capture settlement_capture_transaction_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.settlement_capture
    ADD CONSTRAINT settlement_capture_transaction_key UNIQUE (application_id, kind, subject_id, transaction_id);

--
-- Name: settlement_record settlement_record_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.settlement_record
    ADD CONSTRAINT settlement_record_pkey PRIMARY KEY (application_id, "position");

--
-- Name: settlement_watermark settlement_watermark_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.settlement_watermark
    ADD CONSTRAINT settlement_watermark_pkey PRIMARY KEY (application_id);

--
-- Name: submission_receipt_backfill submission_receipt_backfill_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.submission_receipt_backfill
    ADD CONSTRAINT submission_receipt_backfill_pkey PRIMARY KEY (id);

--
-- Name: submission_receipt submission_receipt_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.submission_receipt
    ADD CONSTRAINT submission_receipt_pkey PRIMARY KEY (session_id, idempotency_key);

--
-- Name: subscription_account subscription_account_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.subscription_account
    ADD CONSTRAINT subscription_account_pkey PRIMARY KEY (id);

--
-- Name: work work_application_id_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.work
    ADD CONSTRAINT work_application_id_id_key UNIQUE (application_id, id);

--
-- Name: work work_application_id_tenant_id_actor_id_accepted_key_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.work
    ADD CONSTRAINT work_application_id_tenant_id_actor_id_accepted_key_key UNIQUE (application_id, tenant_id, actor_id, accepted_key);

--
-- Name: work_checkpoint work_checkpoint_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.work_checkpoint
    ADD CONSTRAINT work_checkpoint_pkey PRIMARY KEY (application_id, work_id, version);

--
-- Name: work_command work_command_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.work_command
    ADD CONSTRAINT work_command_pkey PRIMARY KEY (application_id, work_id, kind, key);

--
-- Name: work_credit_entry work_credit_entry_application_id_run_id_child_revision_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.work_credit_entry
    ADD CONSTRAINT work_credit_entry_application_id_run_id_child_revision_key UNIQUE (application_id, run_id, child_revision);

--
-- Name: work_credit_entry work_credit_entry_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.work_credit_entry
    ADD CONSTRAINT work_credit_entry_pkey PRIMARY KEY (id);

--
-- Name: work_credit_reservation work_credit_reservation_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.work_credit_reservation
    ADD CONSTRAINT work_credit_reservation_pkey PRIMARY KEY (application_id, work_id);

--
-- Name: work work_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.work
    ADD CONSTRAINT work_pkey PRIMARY KEY (id);

--
-- Name: work_segment work_segment_application_id_work_id_accepted_version_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.work_segment
    ADD CONSTRAINT work_segment_application_id_work_id_accepted_version_key UNIQUE (application_id, work_id, accepted_version);

--
-- Name: work_segment work_segment_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.work_segment
    ADD CONSTRAINT work_segment_pkey PRIMARY KEY (application_id, work_id, number);

--
-- Name: work_segment work_segment_run_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.work_segment
    ADD CONSTRAINT work_segment_run_id_key UNIQUE (run_id);

--
-- Name: work_tenant_deletion work_tenant_deletion_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.work_tenant_deletion
    ADD CONSTRAINT work_tenant_deletion_pkey PRIMARY KEY (application_id, tenant_id);

--
-- Name: worker_registration worker_registration_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.worker_registration
    ADD CONSTRAINT worker_registration_pkey PRIMARY KEY (id);

--
-- Name: workflow_event workflow_event_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.workflow_event
    ADD CONSTRAINT workflow_event_pkey PRIMARY KEY (workflow_id, seq);

--
-- Name: workflow_invocation workflow_invocation_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.workflow_invocation
    ADD CONSTRAINT workflow_invocation_pkey PRIMARY KEY (application_id, workflow_id, path);

--
-- Name: workflow workflow_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.workflow
    ADD CONSTRAINT workflow_pkey PRIMARY KEY (id);

--
-- Name: job_common_i1; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE UNIQUE INDEX job_common_i1 ON pgboss.job_common USING btree (name, COALESCE(singleton_key, ''::text)) WHERE ((state = 'created'::pgboss.job_state) AND (policy = 'short'::text));

--
-- Name: job_common_i10; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE INDEX job_common_i10 ON pgboss.job_common USING btree (name, singleton_key, state DESC, created_on, id) INCLUDE (start_after) WHERE ((state < 'active'::pgboss.job_state) AND (NOT blocked) AND (policy = 'key_strict_fifo'::text));

--
-- Name: job_common_i11; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE INDEX job_common_i11 ON pgboss.job_common USING btree (name, priority DESC, created_on, start_after) WHERE ((state < 'active'::pgboss.job_state) AND (NOT blocked));

--
-- Name: job_common_i12; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE INDEX job_common_i12 ON pgboss.job_common USING btree (source_root_id) WHERE (source_root_id IS NOT NULL);

--
-- Name: job_common_i13; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE UNIQUE INDEX job_common_i13 ON pgboss.job_common USING btree (name, singleton_key) WHERE ((state = 'created'::pgboss.job_state) AND upsert_by_key);

--
-- Name: job_common_i14; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE INDEX job_common_i14 ON pgboss.job_common USING btree (name, state, blocked, start_after) WHERE (state = ANY (ARRAY['created'::pgboss.job_state, 'retry'::pgboss.job_state, 'active'::pgboss.job_state, 'failed'::pgboss.job_state]));

--
-- Name: job_common_i15; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE INDEX job_common_i15 ON pgboss.job_common USING btree (name, created_on);

--
-- Name: job_common_i16; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE INDEX job_common_i16 ON pgboss.job_common USING btree (name, completed_on) WHERE (completed_on IS NOT NULL);

--
-- Name: job_common_i17; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE INDEX job_common_i17 ON pgboss.job_common USING btree (name, singleton_key, created_on) WHERE ((state < 'active'::pgboss.job_state) AND (singleton_key IS NOT NULL));

--
-- Name: job_common_i2; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE UNIQUE INDEX job_common_i2 ON pgboss.job_common USING btree (name, COALESCE(singleton_key, ''::text)) WHERE ((state = 'active'::pgboss.job_state) AND (policy = 'singleton'::text));

--
-- Name: job_common_i3; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE UNIQUE INDEX job_common_i3 ON pgboss.job_common USING btree (name, state, COALESCE(singleton_key, ''::text)) WHERE ((state <= 'active'::pgboss.job_state) AND (policy = 'stately'::text));

--
-- Name: job_common_i4; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE UNIQUE INDEX job_common_i4 ON pgboss.job_common USING btree (name, singleton_on, COALESCE(singleton_key, ''::text)) WHERE ((state <> 'cancelled'::pgboss.job_state) AND (singleton_on IS NOT NULL));

--
-- Name: job_common_i6; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE UNIQUE INDEX job_common_i6 ON pgboss.job_common USING btree (name, COALESCE(singleton_key, ''::text)) WHERE ((state <= 'active'::pgboss.job_state) AND (policy = 'exclusive'::text));

--
-- Name: job_common_i7; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE INDEX job_common_i7 ON pgboss.job_common USING btree (name, group_id) WHERE ((state = 'active'::pgboss.job_state) AND (group_id IS NOT NULL));

--
-- Name: job_common_i8; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE UNIQUE INDEX job_common_i8 ON pgboss.job_common USING btree (name, singleton_key) WHERE ((state = ANY (ARRAY['active'::pgboss.job_state, 'retry'::pgboss.job_state, 'failed'::pgboss.job_state])) AND (policy = 'key_strict_fifo'::text));

--
-- Name: job_common_i9; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE INDEX job_common_i9 ON pgboss.job_common USING btree (name, id) WHERE (blocking AND (state = 'completed'::pgboss.job_state));

--
-- Name: job_common_work_dispatch_run; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE INDEX job_common_work_dispatch_run ON pgboss.job_common USING btree (((data ->> 'runId'::text))) WHERE ((name = 'run-dispatch'::text) AND (state = ANY (ARRAY['created'::pgboss.job_state, 'retry'::pgboss.job_state, 'active'::pgboss.job_state])));

--
-- Name: job_dep_parent_idx; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE INDEX job_dep_parent_idx ON pgboss.job_dependency USING btree (parent_name, parent_id);

--
-- Name: queue_stats_i1; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE INDEX queue_stats_i1 ON ONLY pgboss.queue_stats USING btree (name, captured_on DESC) INCLUDE (deferred_count, queued_count, ready_count, active_count, failed_count, total_count);

--
-- Name: queue_stats_20261205_name_captured_on_deferred_count_queued_idx; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE INDEX queue_stats_20261205_name_captured_on_deferred_count_queued_idx ON pgboss.queue_stats_20261205 USING btree (name, captured_on DESC) INCLUDE (deferred_count, queued_count, ready_count, active_count, failed_count, total_count);

--
-- Name: queue_stats_20261206_name_captured_on_deferred_count_queued_idx; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE INDEX queue_stats_20261206_name_captured_on_deferred_count_queued_idx ON pgboss.queue_stats_20261206 USING btree (name, captured_on DESC) INCLUDE (deferred_count, queued_count, ready_count, active_count, failed_count, total_count);

--
-- Name: warning_i1; Type: INDEX; Schema: pgboss; Owner: -
--

CREATE INDEX warning_i1 ON pgboss.warning USING btree (created_on DESC);

--
-- Name: allocation_write_key_application_id_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX allocation_write_key_application_id_idx ON public.allocation_write_key USING btree (application_id);

--
-- Name: api_key_application_id_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX api_key_application_id_idx ON public.api_key USING btree (application_id);

--
-- Name: api_key_hash_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX api_key_hash_key ON public.api_key USING btree (hash);

--
-- Name: application_name_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX application_name_key ON public.application USING btree (name);

--
-- Name: attempt_ended_at_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX attempt_ended_at_idx ON public.attempt USING btree (ended_at);

--
-- Name: attempt_run_id_fence_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX attempt_run_id_fence_key ON public.attempt USING btree (run_id, fence);

--
-- Name: credit_reservation_review_due; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX credit_reservation_review_due ON public.credit_reservation USING btree (review_at) WHERE (status = 'pending'::text);

--
-- Name: credit_reservation_scope_due; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX credit_reservation_scope_due ON public.credit_reservation USING btree (visible_until) WHERE ((session_id IS NOT NULL) AND (visible_until IS NOT NULL));

--
-- Name: credit_reservation_session; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX credit_reservation_session ON public.credit_reservation USING btree (application_id, session_id) WHERE (session_id IS NOT NULL);

--
-- Name: credit_reservation_work; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX credit_reservation_work ON public.credit_reservation USING btree (application_id, work_id) WHERE (work_id IS NOT NULL);

--
-- Name: dispatch_quota_attempt_attempt_id_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX dispatch_quota_attempt_attempt_id_idx ON public.dispatch_quota_attempt USING btree (attempt_id);

--
-- Name: dispatch_quota_attempt_scope_started_at_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX dispatch_quota_attempt_scope_started_at_idx ON public.dispatch_quota_attempt USING btree (scope, started_at);

--
-- Name: gateway_operation_application_id_run_id_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX gateway_operation_application_id_run_id_idx ON public.gateway_operation USING btree (application_id, run_id);

--
-- Name: gateway_operation_run_id_fence_invocation_key_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX gateway_operation_run_id_fence_invocation_key_key ON public.gateway_operation USING btree (run_id, fence, invocation_key);

--
-- Name: native_checkpoint_bundle_application_id_session_id_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX native_checkpoint_bundle_application_id_session_id_idx ON public.native_checkpoint_bundle USING btree (application_id, session_id);

--
-- Name: native_checkpoint_bundle_expires_at_id_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX native_checkpoint_bundle_expires_at_id_idx ON public.native_checkpoint_bundle USING btree (expires_at, id);

--
-- Name: native_copy_due; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX native_copy_due ON public.native_session_copy USING btree (host, store, cleanup_after, id) WHERE (cleanup_after IS NOT NULL);

--
-- Name: native_destroyed_copy_due; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX native_destroyed_copy_due ON public.native_session_copy USING btree (cleanup_after, id) WHERE (volume_destroyed_at IS NOT NULL);

--
-- Name: native_session_copy_application_id_session_id_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX native_session_copy_application_id_session_id_idx ON public.native_session_copy USING btree (application_id, session_id);

--
-- Name: outbox_due; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX outbox_due ON public.outbox USING btree (eligible_at, id) WHERE ((dispatched_at IS NULL) OR (dispatched_at < eligible_at));

--
-- Name: outbox_pending; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX outbox_pending ON public.outbox USING btree (id) WHERE (dispatched_at IS NULL);

--
-- Name: outbox_run_id_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX outbox_run_id_idx ON public.outbox USING btree (run_id);

--
-- Name: provider_key_name_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX provider_key_name_key ON public.provider_key USING btree (name);

--
-- Name: run_active_gateway_grants; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX run_active_gateway_grants ON public.run USING btree (application_id) WHERE ((gateway_token IS NOT NULL) OR (gateway_fenced_token IS NOT NULL));

--
-- Name: run_application_id_created_at_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX run_application_id_created_at_idx ON public.run USING btree (application_id, created_at);

--
-- Name: run_application_id_id_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX run_application_id_id_key ON public.run USING btree (application_id, id);

--
-- Name: run_approval_application_id_run_id_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX run_approval_application_id_run_id_idx ON public.run_approval USING btree (application_id, run_id);

--
-- Name: run_created_at_id_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX run_created_at_id_idx ON public.run USING btree (created_at, id);

--
-- Name: run_events_to_purge; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX run_events_to_purge ON public.run USING btree (finished_at) WHERE ((events_purged_at IS NULL) AND (finished_at IS NOT NULL));

--
-- Name: run_holds_capacity; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX run_holds_capacity ON public.run USING btree (application_id) WHERE (status = ANY (ARRAY['queued'::public.run_status, 'running'::public.run_status, 'waiting_approval'::public.run_status, 'recovering'::public.run_status]));

--
-- Name: run_lease_expiry; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX run_lease_expiry ON public.run USING btree (lease_expires_at) WHERE (status = ANY (ARRAY['running'::public.run_status, 'waiting_approval'::public.run_status, 'recovering'::public.run_status]));

--
-- Name: run_one_active_per_session; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX run_one_active_per_session ON public.run USING btree (session_id) WHERE (status = ANY (ARRAY['queued'::public.run_status, 'running'::public.run_status, 'waiting_approval'::public.run_status, 'recovering'::public.run_status, 'needs_attention'::public.run_status]));

--
-- Name: run_parked; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX run_parked ON public.run USING btree (attention_at) WHERE (status = 'needs_attention'::public.run_status);

--
-- Name: run_session_id_idempotency_key_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX run_session_id_idempotency_key_key ON public.run USING btree (session_id, idempotency_key);

--
-- Name: run_to_delete; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX run_to_delete ON public.run USING btree (finished_at) WHERE (events_purged_at IS NOT NULL);

--
-- Name: run_workflow; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX run_workflow ON public.run USING btree (application_id, workflow_id) WHERE (workflow_id IS NOT NULL);

--
-- Name: run_workflow_active; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX run_workflow_active ON public.run USING btree (application_id) WHERE ((workflow_id IS NOT NULL) AND (status = ANY (ARRAY['queued'::public.run_status, 'running'::public.run_status, 'waiting_approval'::public.run_status, 'recovering'::public.run_status])));

--
-- Name: runner_reservation_live_native_copy; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX runner_reservation_live_native_copy ON public.runner_reservation USING btree (native_copy_id) WHERE ((native_copy_id IS NOT NULL) AND (released_at IS NULL));

--
-- Name: runner_reservation_released; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX runner_reservation_released ON public.runner_reservation USING btree (released_at) WHERE (released_at IS NOT NULL);

--
-- Name: runner_reservation_run_id_fence_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX runner_reservation_run_id_fence_key ON public.runner_reservation USING btree (run_id, fence);

--
-- Name: runner_slot_occupied; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX runner_slot_occupied ON public.runner_reservation USING btree (host_id, slot) WHERE (released_at IS NULL);

--
-- Name: scheduler_outbox_due; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX scheduler_outbox_due ON public.outbox USING btree (eligible_at, id) INCLUDE (run_id) WHERE (topic = 'run.dispatch'::text);

--
-- Name: scheduler_work_credit; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX scheduler_work_credit ON public.credit_reservation USING btree (application_id, work_id) WHERE (work_id IS NOT NULL);

--
-- Name: session_application_id_id_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX session_application_id_id_key ON public.session USING btree (application_id, id);

--
-- Name: session_application_id_tenant_id_actor_id_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX session_application_id_tenant_id_actor_id_idx ON public.session USING btree (application_id, tenant_id, actor_id);

--
-- Name: session_pending_deletion; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX session_pending_deletion ON public.session USING btree (id) WHERE (deletion_requested_at IS NOT NULL);

--
-- Name: session_route_pending_deletion; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX session_route_pending_deletion ON public.session USING btree (id) WHERE (route_deletion_requested_at IS NOT NULL);

--
-- Name: session_work_cleanup; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX session_work_cleanup ON public.session USING btree (application_id, work_id, id) WHERE (work_id IS NOT NULL);

--
-- Name: session_workflow; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX session_workflow ON public.session USING btree (application_id, workflow_id) WHERE (workflow_id IS NOT NULL);

--
-- Name: settlement_capture_application; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX settlement_capture_application ON public.settlement_capture USING btree (application_id, id);

--
-- Name: settlement_capture_session; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX settlement_capture_session ON public.settlement_capture USING btree (application_id, session_id) WHERE (session_id IS NOT NULL);

--
-- Name: settlement_capture_work; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX settlement_capture_work ON public.settlement_capture USING btree (application_id, work_id) WHERE (work_id IS NOT NULL);

--
-- Name: settlement_record_age; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX settlement_record_age ON public.settlement_record USING btree (published_at, application_id, "position");

--
-- Name: settlement_record_session; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX settlement_record_session ON public.settlement_record USING btree (application_id, session_id) WHERE (session_id IS NOT NULL);

--
-- Name: settlement_record_subject; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX settlement_record_subject ON public.settlement_record USING btree (application_id, kind, subject_id, "position" DESC);

--
-- Name: settlement_record_work; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX settlement_record_work ON public.settlement_record USING btree (application_id, work_id) WHERE (work_id IS NOT NULL);

--
-- Name: submission_receipt_accepted_at_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX submission_receipt_accepted_at_idx ON public.submission_receipt USING btree (accepted_at);

--
-- Name: subscription_account_name_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX subscription_account_name_key ON public.subscription_account USING btree (name);

--
-- Name: tenant_receipt_due; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX tenant_receipt_due ON public.work_tenant_deletion USING btree (application_id, tenant_id) WHERE (completed_at IS NULL);

--
-- Name: tenant_work_receipt_scan; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX tenant_work_receipt_scan ON public.work USING btree (application_id, tenant_id);

--
-- Name: work_due; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX work_due ON public.work USING btree (due_at, id);

--
-- Name: work_expiry; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX work_expiry ON public.work USING btree (expires_at, id) WHERE (deleting_at IS NULL);

--
-- Name: work_tenant_cleanup; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX work_tenant_cleanup ON public.work USING btree (application_id, tenant_id, id) WHERE (deleting_at IS NULL);

--
-- Name: worker_registration_expires_at_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX worker_registration_expires_at_idx ON public.worker_registration USING btree (expires_at);

--
-- Name: worker_registration_instance_id_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX worker_registration_instance_id_key ON public.worker_registration USING btree (instance_id);

--
-- Name: workflow_application_id_id_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX workflow_application_id_id_key ON public.workflow USING btree (application_id, id);

--
-- Name: workflow_application_id_tenant_id_actor_id_accepted_key_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX workflow_application_id_tenant_id_actor_id_accepted_key_key ON public.workflow USING btree (application_id, tenant_id, actor_id, accepted_key);

--
-- Name: workflow_due; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX workflow_due ON public.workflow USING btree (due_at, id) WHERE (due_at IS NOT NULL);

--
-- Name: workflow_finished; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX workflow_finished ON public.workflow USING btree (finished_at) WHERE (finished_at IS NOT NULL);

--
-- Name: workflow_invocation_application_id_workflow_id_ordinal_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX workflow_invocation_application_id_workflow_id_ordinal_key ON public.workflow_invocation USING btree (application_id, workflow_id, ordinal);

--
-- Name: workflow_running; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX workflow_running ON public.workflow USING btree (application_id) WHERE (status = 'running'::text);

--
-- Name: job_common_pkey; Type: INDEX ATTACH; Schema: pgboss; Owner: -
--

ALTER INDEX pgboss.job_pkey ATTACH PARTITION pgboss.job_common_pkey;

--
-- Name: queue_stats_20261205_name_captured_on_deferred_count_queued_idx; Type: INDEX ATTACH; Schema: pgboss; Owner: -
--

ALTER INDEX pgboss.queue_stats_i1 ATTACH PARTITION pgboss.queue_stats_20261205_name_captured_on_deferred_count_queued_idx;

--
-- Name: queue_stats_20261205_pkey; Type: INDEX ATTACH; Schema: pgboss; Owner: -
--

ALTER INDEX pgboss.queue_stats_pkey ATTACH PARTITION pgboss.queue_stats_20261205_pkey;

--
-- Name: queue_stats_20261206_name_captured_on_deferred_count_queued_idx; Type: INDEX ATTACH; Schema: pgboss; Owner: -
--

ALTER INDEX pgboss.queue_stats_i1 ATTACH PARTITION pgboss.queue_stats_20261206_name_captured_on_deferred_count_queued_idx;

--
-- Name: queue_stats_20261206_pkey; Type: INDEX ATTACH; Schema: pgboss; Owner: -
--

ALTER INDEX pgboss.queue_stats_pkey ATTACH PARTITION pgboss.queue_stats_20261206_pkey;

--
-- Name: application application_advance_gateway_registration; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER application_advance_gateway_registration BEFORE UPDATE OF tool_gateway_name, tool_gateway_url, gateway_registration_generation ON public.application FOR EACH ROW EXECUTE FUNCTION public.advance_gateway_registration();

--
-- Name: application application_invalidate_rotated_gateway; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER application_invalidate_rotated_gateway AFTER UPDATE ON public.application FOR EACH ROW WHEN ((new.gateway_registration_generation <> old.gateway_registration_generation)) EXECUTE FUNCTION public.invalidate_rotated_gateway();

--
-- Name: attempt attempt_bind_credit_hold; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER attempt_bind_credit_hold AFTER INSERT ON public.attempt FOR EACH ROW EXECUTE FUNCTION public.bind_attempt_credit_hold();

--
-- Name: credit_entry credit_entry_balance; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER credit_entry_balance AFTER INSERT ON public.credit_entry FOR EACH ROW EXECUTE FUNCTION public.apply_credit_entry();

--
-- Name: dispatch_credential dispatch_credential_auth_rejection; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER dispatch_credential_auth_rejection BEFORE UPDATE OF auth_expired_at ON public.dispatch_credential FOR EACH ROW EXECUTE FUNCTION public.audit_dispatch_auth_rejection();

--
-- Name: dispatch_credential dispatch_credential_preserve_fingerprint; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER dispatch_credential_preserve_fingerprint BEFORE UPDATE OF fingerprint ON public.dispatch_credential FOR EACH ROW EXECUTE FUNCTION public.preserve_dispatch_credential_fingerprint();

--
-- Name: native_checkpoint_bundle native_checkpoint_bundle_immutable; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER native_checkpoint_bundle_immutable BEFORE UPDATE ON public.native_checkpoint_bundle FOR EACH ROW EXECUTE FUNCTION public.reject_native_bundle_update();

--
-- Name: run_event protect_work_event_pins; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER protect_work_event_pins AFTER DELETE ON public.run_event REFERENCING OLD TABLE AS deleted_work_events FOR EACH STATEMENT EXECUTE FUNCTION public.protect_work_event_pins();

--
-- Name: route_policy route_policy_immutable; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER route_policy_immutable BEFORE DELETE OR UPDATE ON public.route_policy FOR EACH ROW EXECUTE FUNCTION public.reject_route_policy_mutation();

--
-- Name: route_policy_member route_policy_member_immutable; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER route_policy_member_immutable BEFORE DELETE OR UPDATE ON public.route_policy_member FOR EACH ROW EXECUTE FUNCTION public.reject_route_policy_mutation();

--
-- Name: run run_assert_gateway_registration; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER run_assert_gateway_registration BEFORE UPDATE OF status, gateway_registration_generation, gateway_fenced_token, gateway_token ON public.run FOR EACH ROW EXECUTE FUNCTION public.assert_run_gateway_registration();

--
-- Name: run run_clear_native_placement_candidate; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER run_clear_native_placement_candidate AFTER UPDATE OF status ON public.run FOR EACH ROW WHEN (((old.status = 'queued'::public.run_status) AND (new.status = 'running'::public.run_status))) EXECUTE FUNCTION public.clear_native_placement_candidate();

--
-- Name: run run_close_credit_hold; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER run_close_credit_hold AFTER UPDATE ON public.run REFERENCING OLD TABLE AS old_runs NEW TABLE AS new_runs FOR EACH STATEMENT EXECUTE FUNCTION public.close_transitioned_run_credit_holds();

--
-- Name: run run_enforce_dispatch_capacity; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER run_enforce_dispatch_capacity BEFORE UPDATE OF status, fence ON public.run FOR EACH ROW EXECUTE FUNCTION public.enforce_run_dispatch_capacity();

--
-- Name: run run_enforce_dispatch_revision; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER run_enforce_dispatch_revision BEFORE UPDATE OF status ON public.run FOR EACH ROW EXECUTE FUNCTION public.enforce_dispatch_revision();

--
-- Name: run run_enforce_fenced_gateway_execution; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER run_enforce_fenced_gateway_execution BEFORE UPDATE OF status ON public.run FOR EACH ROW WHEN ((new.gateway_version IS NOT NULL)) EXECUTE FUNCTION public.enforce_run_fenced_gateway_execution();

--
-- Name: run run_enforce_qualified_reservation; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER run_enforce_qualified_reservation BEFORE UPDATE OF status ON public.run FOR EACH ROW EXECUTE FUNCTION public.enforce_qualified_reservation();

--
-- Name: run run_enforce_route_binding; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER run_enforce_route_binding BEFORE UPDATE OF status ON public.run FOR EACH ROW EXECUTE FUNCTION public.enforce_route_binding_on_claim();

--
-- Name: run run_enforce_work_claim; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER run_enforce_work_claim BEFORE UPDATE OF status ON public.run FOR EACH ROW EXECUTE FUNCTION public.enforce_work_claim();

--
-- Name: run_event run_event_attribute_usage; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER run_event_attribute_usage BEFORE INSERT ON public.run_event FOR EACH ROW WHEN ((new.type = 'usage.reported'::text)) EXECUTE FUNCTION public.attribute_run_usage();

--
-- Name: run run_preserve_parked_work; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER run_preserve_parked_work BEFORE UPDATE ON public.run FOR EACH ROW EXECUTE FUNCTION public.preserve_parked_work_run();

--
-- Name: run run_preserve_unscanned_submission_receipt; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER run_preserve_unscanned_submission_receipt AFTER DELETE ON public.run FOR EACH ROW EXECUTE FUNCTION public.preserve_unscanned_submission_receipt();

--
-- Name: run run_reject_deleting_session; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER run_reject_deleting_session BEFORE INSERT ON public.run FOR EACH ROW EXECUTE FUNCTION public.reject_run_for_deleting_session();

--
-- Name: run run_requires_credit_hold; Type: TRIGGER; Schema: public; Owner: -
--

CREATE CONSTRAINT TRIGGER run_requires_credit_hold AFTER INSERT ON public.run DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.require_run_credit_hold();

--
-- Name: run run_requires_work_child_evidence; Type: TRIGGER; Schema: public; Owner: -
--

CREATE CONSTRAINT TRIGGER run_requires_work_child_evidence AFTER INSERT ON public.run DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN ((new.work_id IS NOT NULL)) EXECUTE FUNCTION public.require_work_child_evidence();

--
-- Name: run run_stamp_gateway_registration; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER run_stamp_gateway_registration BEFORE INSERT ON public.run FOR EACH ROW EXECUTE FUNCTION public.stamp_run_gateway_registration();

--
-- Name: run run_submission_receipt; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER run_submission_receipt AFTER INSERT ON public.run FOR EACH ROW EXECUTE FUNCTION public.record_submission_receipt();

--
-- Name: runner_reservation runner_bind_credential_fingerprint; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER runner_bind_credential_fingerprint BEFORE INSERT OR UPDATE OF credential_generation, credential_fingerprint ON public.runner_reservation FOR EACH ROW EXECUTE FUNCTION public.bind_runner_credential_fingerprint();

--
-- Name: session session_enforce_bound_source; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER session_enforce_bound_source BEFORE INSERT ON public.session FOR EACH ROW EXECUTE FUNCTION public.enforce_bound_session_source();

--
-- Name: session session_hide_accounting; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER session_hide_accounting AFTER UPDATE OF deletion_requested_at ON public.session FOR EACH ROW WHEN (((old.deletion_requested_at IS NULL) AND (new.deletion_requested_at IS NOT NULL))) EXECUTE FUNCTION public.hide_deleted_session_accounting();

--
-- Name: session session_hide_bound_accounting; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER session_hide_bound_accounting AFTER UPDATE ON public.session FOR EACH ROW WHEN (((old.route_deletion_requested_at IS NULL) AND (new.route_deletion_requested_at IS NOT NULL))) EXECUTE FUNCTION public.hide_deleted_session_accounting();

--
-- Name: session session_mark_bound_deletion; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER session_mark_bound_deletion BEFORE UPDATE OF deletion_requested_at ON public.session FOR EACH ROW WHEN (((old.route_id IS NOT NULL) AND (new.deletion_requested_at IS NOT NULL))) EXECUTE FUNCTION public.mark_bound_session_deletion();

--
-- Name: session session_protect_work_deletion; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER session_protect_work_deletion BEFORE UPDATE ON public.session FOR EACH ROW WHEN ((old.work_id IS NOT NULL)) EXECUTE FUNCTION public.enforce_work_session_deletion();

--
-- Name: session session_record_removal; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER session_record_removal AFTER DELETE ON public.session FOR EACH ROW EXECUTE FUNCTION public.record_removed_resource();

--
-- Name: session session_remove_bound_receipts; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER session_remove_bound_receipts AFTER UPDATE ON public.session FOR EACH ROW WHEN (((old.route_deletion_requested_at IS NULL) AND (new.route_deletion_requested_at IS NOT NULL))) EXECUTE FUNCTION public.remove_session_submission_receipts();

--
-- Name: session session_remove_submission_receipts; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER session_remove_submission_receipts AFTER UPDATE OF deletion_requested_at ON public.session FOR EACH ROW WHEN (((old.deletion_requested_at IS NULL) AND (new.deletion_requested_at IS NOT NULL))) EXECUTE FUNCTION public.remove_session_submission_receipts();

--
-- Name: session session_require_bound_cleanup_worker; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER session_require_bound_cleanup_worker BEFORE DELETE ON public.session FOR EACH ROW EXECUTE FUNCTION public.require_bound_cleanup_worker();

--
-- Name: session session_schedule_native_copy_deletion; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER session_schedule_native_copy_deletion AFTER UPDATE ON public.session FOR EACH ROW WHEN (((old.route_deletion_requested_at IS NULL) AND (new.route_deletion_requested_at IS NOT NULL))) EXECUTE FUNCTION public.schedule_native_copy_deletion();

--
-- Name: credit_observation settlement_credit_evidence; Type: TRIGGER; Schema: public; Owner: -
--

CREATE CONSTRAINT TRIGGER settlement_credit_evidence AFTER INSERT OR DELETE OR UPDATE ON public.credit_observation DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.capture_settlement_transition();

--
-- Name: credit_reservation settlement_credit_insert; Type: TRIGGER; Schema: public; Owner: -
--

CREATE CONSTRAINT TRIGGER settlement_credit_insert AFTER INSERT ON public.credit_reservation DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.capture_settlement_transition();

--
-- Name: credit_reservation settlement_credit_revision; Type: TRIGGER; Schema: public; Owner: -
--

CREATE CONSTRAINT TRIGGER settlement_credit_revision AFTER UPDATE ON public.credit_reservation DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN ((old.revision IS DISTINCT FROM new.revision)) EXECUTE FUNCTION public.capture_settlement_transition();

--
-- Name: run settlement_run_terminal; Type: TRIGGER; Schema: public; Owner: -
--

CREATE CONSTRAINT TRIGGER settlement_run_terminal AFTER UPDATE ON public.run DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (((old.status IS DISTINCT FROM new.status) AND (new.status = ANY (ARRAY['succeeded'::public.run_status, 'failed'::public.run_status, 'cancelled'::public.run_status, 'needs_attention'::public.run_status])))) EXECUTE FUNCTION public.capture_settlement_transition();

--
-- Name: work_credit_reservation settlement_work_credit; Type: TRIGGER; Schema: public; Owner: -
--

CREATE CONSTRAINT TRIGGER settlement_work_credit AFTER INSERT OR UPDATE ON public.work_credit_reservation DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.capture_settlement_transition();

--
-- Name: work_checkpoint work_checkpoint_immutable; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER work_checkpoint_immutable BEFORE UPDATE ON public.work_checkpoint FOR EACH ROW EXECUTE FUNCTION public.immutable_work_checkpoint();

--
-- Name: work_credit_entry work_credit_entry_balance; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER work_credit_entry_balance AFTER INSERT ON public.work_credit_entry FOR EACH ROW EXECUTE FUNCTION public.apply_work_credit_entry();

--
-- Name: work work_record_removal; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER work_record_removal AFTER DELETE ON public.work FOR EACH ROW EXECUTE FUNCTION public.record_removed_resource();

--
-- Name: job_common dlq_fkey; Type: FK CONSTRAINT; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.job_common
    ADD CONSTRAINT dlq_fkey FOREIGN KEY (dead_letter) REFERENCES pgboss.queue(name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED;

--
-- Name: job_common q_fkey; Type: FK CONSTRAINT; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.job_common
    ADD CONSTRAINT q_fkey FOREIGN KEY (name) REFERENCES pgboss.queue(name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED;

--
-- Name: queue queue_dead_letter_fkey; Type: FK CONSTRAINT; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.queue
    ADD CONSTRAINT queue_dead_letter_fkey FOREIGN KEY (dead_letter) REFERENCES pgboss.queue(name);

--
-- Name: schedule schedule_name_fkey; Type: FK CONSTRAINT; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.schedule
    ADD CONSTRAINT schedule_name_fkey FOREIGN KEY (name) REFERENCES pgboss.queue(name) ON DELETE CASCADE;

--
-- Name: subscription subscription_name_fkey; Type: FK CONSTRAINT; Schema: pgboss; Owner: -
--

ALTER TABLE ONLY pgboss.subscription
    ADD CONSTRAINT subscription_name_fkey FOREIGN KEY (name) REFERENCES pgboss.queue(name) ON DELETE CASCADE;

--
-- Name: allocation_write_key allocation_write_key_application_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.allocation_write_key
    ADD CONSTRAINT allocation_write_key_application_id_fkey FOREIGN KEY (application_id) REFERENCES public.application(id) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: api_key api_key_application_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.api_key
    ADD CONSTRAINT api_key_application_id_fkey FOREIGN KEY (application_id) REFERENCES public.application(id) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: application_profile application_profile_application_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.application_profile
    ADD CONSTRAINT application_profile_application_id_fkey FOREIGN KEY (application_id) REFERENCES public.application(id) ON UPDATE CASCADE ON DELETE CASCADE;

--
-- Name: application_profile application_profile_profile_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.application_profile
    ADD CONSTRAINT application_profile_profile_id_fkey FOREIGN KEY (profile_id) REFERENCES public.profile(id) ON UPDATE CASCADE ON DELETE CASCADE;

--
-- Name: attempt attempt_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.attempt
    ADD CONSTRAINT attempt_run_id_fkey FOREIGN KEY (run_id) REFERENCES public.run(id) ON UPDATE CASCADE ON DELETE CASCADE;

--
-- Name: credit_allocation credit_allocation_application_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.credit_allocation
    ADD CONSTRAINT credit_allocation_application_id_fkey FOREIGN KEY (application_id) REFERENCES public.application(id) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: credit_budget credit_budget_allocation_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.credit_budget
    ADD CONSTRAINT credit_budget_allocation_fkey FOREIGN KEY (application_id, tenant_id, allocation_revision) REFERENCES public.credit_allocation(application_id, tenant_id, revision) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: credit_entry credit_entry_reservation_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.credit_entry
    ADD CONSTRAINT credit_entry_reservation_fkey FOREIGN KEY (application_id, tenant_id, run_id) REFERENCES public.credit_reservation(application_id, tenant_id, run_id) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: credit_observation credit_observation_reservation_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.credit_observation
    ADD CONSTRAINT credit_observation_reservation_fkey FOREIGN KEY (application_id, tenant_id, run_id) REFERENCES public.credit_reservation(application_id, tenant_id, run_id) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: credit_reservation credit_reservation_allocation_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.credit_reservation
    ADD CONSTRAINT credit_reservation_allocation_fkey FOREIGN KEY (application_id, tenant_id, allocation_revision) REFERENCES public.credit_allocation(application_id, tenant_id, revision) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: credit_reservation credit_reservation_budget_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.credit_reservation
    ADD CONSTRAINT credit_reservation_budget_fkey FOREIGN KEY (application_id, tenant_id, period_start) REFERENCES public.credit_budget(application_id, tenant_id, period_start) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: credit_write_key credit_write_key_application_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.credit_write_key
    ADD CONSTRAINT credit_write_key_application_id_fkey FOREIGN KEY (application_id) REFERENCES public.application(id) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: deleted_run_quota deleted_run_quota_application_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.deleted_run_quota
    ADD CONSTRAINT deleted_run_quota_application_id_fkey FOREIGN KEY (application_id) REFERENCES public.application(id) ON UPDATE CASCADE ON DELETE CASCADE;

--
-- Name: dispatch_credential dispatch_credential_account_scope_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dispatch_credential
    ADD CONSTRAINT dispatch_credential_account_scope_fkey FOREIGN KEY (account_scope) REFERENCES public.dispatch_quota(scope) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: dispatch_credential_audit dispatch_credential_audit_generation_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dispatch_credential_audit
    ADD CONSTRAINT dispatch_credential_audit_generation_fkey FOREIGN KEY (generation) REFERENCES public.dispatch_credential(generation) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: dispatch_profile dispatch_profile_account_scope_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dispatch_profile
    ADD CONSTRAINT dispatch_profile_account_scope_fkey FOREIGN KEY (account_scope) REFERENCES public.dispatch_quota(scope) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: dispatch_profile dispatch_profile_model_scope_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dispatch_profile
    ADD CONSTRAINT dispatch_profile_model_scope_fkey FOREIGN KEY (model_scope) REFERENCES public.dispatch_quota(scope) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: dispatch_profile dispatch_profile_pool_scope_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dispatch_profile
    ADD CONSTRAINT dispatch_profile_pool_scope_fkey FOREIGN KEY (pool_scope) REFERENCES public.dispatch_quota(scope) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: dispatch_profile dispatch_profile_profile_id_revision_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dispatch_profile
    ADD CONSTRAINT dispatch_profile_profile_id_revision_fkey FOREIGN KEY (profile_id, revision) REFERENCES public.profile_revision(profile_id, revision) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: dispatch_quota_attempt dispatch_quota_attempt_attempt_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dispatch_quota_attempt
    ADD CONSTRAINT dispatch_quota_attempt_attempt_id_fkey FOREIGN KEY (attempt_id) REFERENCES public.runner_reservation(attempt_id) ON UPDATE CASCADE ON DELETE CASCADE;

--
-- Name: dispatch_quota_attempt dispatch_quota_attempt_scope_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dispatch_quota_attempt
    ADD CONSTRAINT dispatch_quota_attempt_scope_fkey FOREIGN KEY (scope) REFERENCES public.dispatch_quota(scope) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: dispatch_scheduler_pool dispatch_scheduler_pool_pool_scope_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dispatch_scheduler_pool
    ADD CONSTRAINT dispatch_scheduler_pool_pool_scope_fkey FOREIGN KEY (pool_scope) REFERENCES public.dispatch_quota(scope) ON UPDATE CASCADE;

--
-- Name: gateway_operation gateway_operation_application_id_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.gateway_operation
    ADD CONSTRAINT gateway_operation_application_id_run_id_fkey FOREIGN KEY (application_id, run_id) REFERENCES public.run(application_id, id) ON UPDATE CASCADE ON DELETE CASCADE;

--
-- Name: gateway_operation gateway_operation_run_id_fence_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.gateway_operation
    ADD CONSTRAINT gateway_operation_run_id_fence_fkey FOREIGN KEY (run_id, fence) REFERENCES public.attempt(run_id, fence) ON UPDATE CASCADE ON DELETE CASCADE;

--
-- Name: maintenance_receipt maintenance_receipt_application_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.maintenance_receipt
    ADD CONSTRAINT maintenance_receipt_application_id_fkey FOREIGN KEY (application_id) REFERENCES public.application(id) ON UPDATE CASCADE ON DELETE CASCADE;

--
-- Name: native_checkpoint_bundle native_bundle_session_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.native_checkpoint_bundle
    ADD CONSTRAINT native_bundle_session_fkey FOREIGN KEY (application_id, session_id) REFERENCES public.session(application_id, id) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: native_session_copy native_copy_session_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.native_session_copy
    ADD CONSTRAINT native_copy_session_fkey FOREIGN KEY (application_id, session_id) REFERENCES public.session(application_id, id) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: outbox outbox_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.outbox
    ADD CONSTRAINT outbox_run_id_fkey FOREIGN KEY (run_id) REFERENCES public.run(id) ON UPDATE CASCADE ON DELETE CASCADE;

--
-- Name: profile_revision profile_revision_profile_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.profile_revision
    ADD CONSTRAINT profile_revision_profile_id_fkey FOREIGN KEY (profile_id) REFERENCES public.profile(id) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: route_policy route_policy_application_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.route_policy
    ADD CONSTRAINT route_policy_application_id_fkey FOREIGN KEY (application_id) REFERENCES public.application(id) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: route_policy_member route_policy_member_deployment_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.route_policy_member
    ADD CONSTRAINT route_policy_member_deployment_fkey FOREIGN KEY (profile_id, profile_revision) REFERENCES public.dispatch_profile(profile_id, revision) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: route_policy_member route_policy_member_policy_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.route_policy_member
    ADD CONSTRAINT route_policy_member_policy_fkey FOREIGN KEY (application_id, tenant_id, route_id, policy_revision) REFERENCES public.route_policy(application_id, tenant_id, route_id, revision) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: run run_application_id_session_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run
    ADD CONSTRAINT run_application_id_session_id_fkey FOREIGN KEY (application_id, session_id) REFERENCES public.session(application_id, id) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: run_approval run_approval_application_id_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run_approval
    ADD CONSTRAINT run_approval_application_id_run_id_fkey FOREIGN KEY (application_id, run_id) REFERENCES public.run(application_id, id) ON UPDATE CASCADE ON DELETE CASCADE;

--
-- Name: run_event run_event_application_id_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run_event
    ADD CONSTRAINT run_event_application_id_run_id_fkey FOREIGN KEY (application_id, run_id) REFERENCES public.run(application_id, id) ON UPDATE CASCADE ON DELETE CASCADE;

--
-- Name: runner_reservation runner_reservation_account_scope_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runner_reservation
    ADD CONSTRAINT runner_reservation_account_scope_fkey FOREIGN KEY (account_scope) REFERENCES public.dispatch_quota(scope) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: runner_reservation runner_reservation_credential_generation_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runner_reservation
    ADD CONSTRAINT runner_reservation_credential_generation_fkey FOREIGN KEY (credential_generation) REFERENCES public.dispatch_credential(generation) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: runner_reservation runner_reservation_host_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runner_reservation
    ADD CONSTRAINT runner_reservation_host_id_fkey FOREIGN KEY (host_id) REFERENCES public.runner_host(id) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: session session_application_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session
    ADD CONSTRAINT session_application_id_fkey FOREIGN KEY (application_id) REFERENCES public.application(id) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: session_file session_file_application_id_session_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_file
    ADD CONSTRAINT session_file_application_id_session_id_fkey FOREIGN KEY (application_id, session_id) REFERENCES public.session(application_id, id) ON UPDATE CASCADE ON DELETE CASCADE;

--
-- Name: session session_profile_id_profile_revision_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session
    ADD CONSTRAINT session_profile_id_profile_revision_fkey FOREIGN KEY (profile_id, profile_revision) REFERENCES public.profile_revision(profile_id, revision) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: session session_route_credential_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session
    ADD CONSTRAINT session_route_credential_fkey FOREIGN KEY (route_credential_generation) REFERENCES public.dispatch_credential(generation) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: session session_route_member_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session
    ADD CONSTRAINT session_route_member_fkey FOREIGN KEY (application_id, tenant_id, route_id, route_policy_revision, profile_id, profile_revision) REFERENCES public.route_policy_member(application_id, tenant_id, route_id, policy_revision, profile_id, profile_revision) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: settlement_record settlement_record_application_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.settlement_record
    ADD CONSTRAINT settlement_record_application_id_fkey FOREIGN KEY (application_id) REFERENCES public.settlement_watermark(application_id) ON UPDATE CASCADE ON DELETE CASCADE;

--
-- Name: settlement_watermark settlement_watermark_application_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.settlement_watermark
    ADD CONSTRAINT settlement_watermark_application_id_fkey FOREIGN KEY (application_id) REFERENCES public.application(id) ON UPDATE CASCADE ON DELETE CASCADE;

--
-- Name: submission_receipt submission_receipt_application_id_session_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.submission_receipt
    ADD CONSTRAINT submission_receipt_application_id_session_id_fkey FOREIGN KEY (application_id, session_id) REFERENCES public.session(application_id, id) ON UPDATE CASCADE ON DELETE CASCADE;

--
-- Name: work work_application_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.work
    ADD CONSTRAINT work_application_id_fkey FOREIGN KEY (application_id) REFERENCES public.application(id) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: work_checkpoint work_checkpoint_application_id_work_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.work_checkpoint
    ADD CONSTRAINT work_checkpoint_application_id_work_id_fkey FOREIGN KEY (application_id, work_id) REFERENCES public.work(application_id, id) ON UPDATE CASCADE ON DELETE CASCADE;

--
-- Name: work_credit_reservation work_credit_allocation_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.work_credit_reservation
    ADD CONSTRAINT work_credit_allocation_fkey FOREIGN KEY (application_id, tenant_id, allocation_revision) REFERENCES public.credit_allocation(application_id, tenant_id, revision) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: work_credit_reservation work_credit_budget_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.work_credit_reservation
    ADD CONSTRAINT work_credit_budget_fkey FOREIGN KEY (application_id, tenant_id, period_start) REFERENCES public.credit_budget(application_id, tenant_id, period_start) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: work_credit_entry work_credit_entry_application_id_work_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.work_credit_entry
    ADD CONSTRAINT work_credit_entry_application_id_work_id_fkey FOREIGN KEY (application_id, work_id) REFERENCES public.work_credit_reservation(application_id, work_id) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: work_segment work_segment_application_id_work_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.work_segment
    ADD CONSTRAINT work_segment_application_id_work_id_fkey FOREIGN KEY (application_id, work_id) REFERENCES public.work(application_id, id) ON UPDATE CASCADE ON DELETE CASCADE;

--
-- Name: work_tenant_deletion work_tenant_deletion_application_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.work_tenant_deletion
    ADD CONSTRAINT work_tenant_deletion_application_id_fkey FOREIGN KEY (application_id) REFERENCES public.application(id) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: workflow workflow_application_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.workflow
    ADD CONSTRAINT workflow_application_id_fkey FOREIGN KEY (application_id) REFERENCES public.application(id) ON UPDATE CASCADE ON DELETE RESTRICT;

--
-- Name: workflow_event workflow_event_application_id_workflow_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.workflow_event
    ADD CONSTRAINT workflow_event_application_id_workflow_id_fkey FOREIGN KEY (application_id, workflow_id) REFERENCES public.workflow(application_id, id) ON UPDATE CASCADE ON DELETE CASCADE;

--
-- Name: workflow_invocation workflow_invocation_application_id_workflow_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.workflow_invocation
    ADD CONSTRAINT workflow_invocation_application_id_workflow_id_fkey FOREIGN KEY (application_id, workflow_id) REFERENCES public.workflow(application_id, id) ON UPDATE CASCADE ON DELETE CASCADE;


INSERT INTO pgboss.version (version) VALUES (46);

INSERT INTO public.settlement_backfill (kind) VALUES ('run'), ('credit'), ('work');

INSERT INTO public.submission_receipt_backfill (
    id, cursor_created_at, cursor_id, upper_created_at, upper_id, done
)
SELECT true, boundary.cutoff, '00000000-0000-0000-0000-000000000000',
       COALESCE(latest.created_at, boundary.cutoff),
       COALESCE(latest.id, '00000000-0000-0000-0000-000000000000'),
       latest.id IS NULL
FROM (SELECT statement_timestamp() - public.submission_receipt_retention() AS cutoff) boundary
LEFT JOIN LATERAL (
    SELECT r.created_at, r.id FROM public.run r
    WHERE r.created_at > boundary.cutoff ORDER BY r.created_at DESC, r.id DESC LIMIT 1
) latest ON true;
