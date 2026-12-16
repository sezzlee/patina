-- Older API binaries insert a run without its team owner. Check at commit
-- because admission writes the run before its turn and credit reservation.
CREATE FUNCTION require_team_turn() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    member team_member;
BEGIN
    SELECT * INTO member FROM team_member
    WHERE (application_id,session_id)=(NEW.application_id,NEW.session_id) FOR SHARE;
    IF NOT FOUND THEN RETURN NULL; END IF;
    IF member.revoked OR NOT EXISTS (
        SELECT FROM team_turn x
        JOIN team_job j ON (j.application_id,j.id)=(x.application_id,x.root_id)
        JOIN team t ON (t.application_id,t.id)=(j.application_id,j.team_id)
        JOIN session s ON (s.application_id,s.id,s.tenant_id,s.actor_id)=
                          (t.application_id,x.session_id,t.tenant_id,t.actor_id)
        JOIN team_turn root ON (root.application_id,root.run_id,root.root_id)=(j.application_id,j.id,j.id)
        WHERE (x.application_id,x.run_id,x.session_id,j.team_id)=
              (NEW.application_id,NEW.id,NEW.session_id,member.team_id)
    ) THEN
        RAISE EXCEPTION 'missing or revoked team admission' USING ERRCODE='23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER require_team_turn AFTER INSERT ON run
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION require_team_turn();

-- Team runs have a workflow credit owner but no workflow. As with workflow
-- attempts, a claim alone is not billable. Never guess when usage exists.
CREATE FUNCTION settle_unstarted_team_turn() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    reservation credit_reservation;
BEGIN
    SELECT c.* INTO reservation FROM credit_reservation c
    JOIN team_turn x ON (x.application_id,x.run_id,x.root_id)=(c.application_id,c.run_id,c.workflow_credit_id)
    WHERE (c.application_id,c.run_id)=(NEW.application_id,NEW.id)
      AND c.status='executing' AND NOT c.per_call_accounting
      AND NOT EXISTS (SELECT FROM operator_model_call mc
                      WHERE (mc.application_id,mc.run_id)=(c.application_id,c.run_id))
      AND NOT EXISTS (SELECT FROM credit_observation obs
                      WHERE (obs.application_id,obs.tenant_id,obs.run_id)=(c.application_id,c.tenant_id,c.run_id));
    IF FOUND THEN
        PERFORM 1 FROM credit_budget WHERE (application_id,tenant_id,period_start)=
            (reservation.application_id,reservation.tenant_id,reservation.period_start) FOR NO KEY UPDATE;
        PERFORM settle_credit_reservation(reservation,'settled',0,0);
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER settle_unstarted_team_turn AFTER UPDATE OF status ON run FOR EACH ROW
WHEN (NEW.workflow_id IS NULL AND NEW.status IN ('succeeded','failed','cancelled','needs_attention'))
EXECUTE FUNCTION settle_unstarted_team_turn();

-- A ledger request can be replayed before it is paid for. Only the
-- authorization transaction may consume its durable team inbox receipts.
ALTER TABLE run_message ADD COLUMN prepared_step bigint, ADD COLUMN prepared_sequence bigint;

CREATE TABLE team_publication (
    application_id uuid NOT NULL,
    sender_run_id uuid NOT NULL,
    call_id text NOT NULL,
    digest bytea NOT NULL,
    share_id uuid NOT NULL,
    PRIMARY KEY(application_id,sender_run_id,call_id),
    FOREIGN KEY(application_id,sender_run_id) REFERENCES team_turn ON DELETE CASCADE
);
