-- Force deferred checks after each complete transfer. A rejected statement
-- rolls back to the surrounding PL/pgSQL exception block.
SET CONSTRAINTS ALL IMMEDIATE;
DO $$
DECLARE
    app uuid := current_setting('test.ledger_app')::uuid;
    other_app uuid := current_setting('test.other_app')::uuid;
    rid uuid;
    first_child uuid := uuidv7();
    sibling uuid := uuidv7();
    digest bytea := sha256('fixture'::bytea);
BEGIN
    SELECT id INTO STRICT rid FROM execution_root WHERE application_id=app AND kind='team_job';
    BEGIN
        INSERT INTO execution_charge(application_id,root_id,node_id,kind,operation_key,request_digest,state)
            VALUES (other_app,rid,rid,'task','foreign',digest,'measured');
        RAISE EXCEPTION 'another application charged this root';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
    BEGIN
        UPDATE execution_root SET actor_id='other' WHERE (application_id,id)=(app,rid);
        RAISE EXCEPTION 'changed owner';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        UPDATE execution_root SET reserved_credit=101 WHERE (application_id,id)=(app,rid);
        RAISE EXCEPTION 'increased original credit';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        UPDATE execution_root SET state='closed',closed_at=clock_timestamp(),running_since=clock_timestamp()
          WHERE (application_id,id)=(app,rid);
        RAISE EXCEPTION 'closed with a running clock';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    INSERT INTO execution_node(application_id,root_id,id,parent_id,kind,depth,admission_key,request_digest,
        state,depth_ceiling,parallel_ceiling,authority_digest)
        VALUES (app,rid,first_child,rid,'task',1,'a',digest,'open',4,1,digest),
               (app,rid,sibling,rid,'task',1,'b',digest,'open',4,1,digest);
    BEGIN
        UPDATE run SET execution_node_id=first_child WHERE (application_id,id)=(app,rid);
        RAISE EXCEPTION 'swapped the funded node after admission';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        UPDATE workflow_call c SET execution_root_id=e.id,execution_node_id=e.id
        FROM execution_root e WHERE e.application_id=app AND e.kind='workflow'
          AND (c.application_id,c.parent_run_id)=(app,rid);
        RAISE EXCEPTION 'linked a wait to a different root';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
    BEGIN
        UPDATE execution_node SET parent_id=sibling WHERE (application_id,root_id,id)=(app,rid,first_child);
        RAISE EXCEPTION 'changed ancestry';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO execution_node(application_id,root_id,parent_id,kind,depth,admission_key,request_digest,
            state,depth_ceiling,parallel_ceiling,authority_digest)
            VALUES (app,rid,first_child,'task',3,'bad-depth',digest,'open',4,1,digest);
        RAISE EXCEPTION 'skipped depth';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        UPDATE execution_allocation SET free=101 WHERE (application_id,root_id,node_id)=(app,rid,rid);
        RAISE EXCEPTION 'created credit';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    UPDATE execution_allocation SET free=50,allocated_below=50 WHERE (application_id,root_id,node_id)=(app,rid,rid);
    BEGIN
        INSERT INTO execution_allocation(application_id,root_id,node_id,dimension,ceiling,granted,free)
            VALUES (app,rid,first_child,'credit',101,1,1);
        RAISE EXCEPTION 'child ceiling exceeded parent';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    INSERT INTO execution_allocation(application_id,root_id,node_id,dimension,ceiling,granted,free)
        VALUES (app,rid,first_child,'credit',50,40,40);
    BEGIN
        INSERT INTO execution_allocation(application_id,root_id,node_id,dimension,ceiling,granted,free)
            VALUES (app,rid,sibling,'credit',50,11,11);
        RAISE EXCEPTION 'siblings exceeded parent';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    INSERT INTO execution_allocation(application_id,root_id,node_id,dimension,ceiling,granted,free)
        VALUES (app,rid,sibling,'credit',50,10,10);
    BEGIN
        UPDATE execution_allocation SET free=51,allocated_below=49 WHERE (application_id,root_id,node_id)=(app,rid,rid);
        RAISE EXCEPTION 'parent reclaimed allocated credit';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO execution_charge_amount(application_id,root_id,charge_id,dimension,reserved,settled)
            SELECT app,rid,id,'credit',20,21 FROM execution_charge WHERE (application_id,root_id)=(app,rid);
        RAISE EXCEPTION 'charged beyond hold';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO execution_charge(application_id,root_id,node_id,kind,operation_key,request_digest,state)
            VALUES (app,rid,rid,'model','send',digest,'authorized');
        RAISE EXCEPTION 'duplicate charge';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;
END;
$$;
