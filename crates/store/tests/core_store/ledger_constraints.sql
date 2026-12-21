-- Force deferred checks after each complete transfer. A rejected statement
-- rolls back to the surrounding PL/pgSQL exception block.
SET CONSTRAINTS check_execution_allocation IMMEDIATE;
DO $$
DECLARE
    app uuid := current_setting('test.ledger_app')::uuid;
    other_app uuid := current_setting('test.other_app')::uuid;
    rid uuid;
    first_child uuid := uuidv7();
    sibling uuid := uuidv7();
    digest bytea := sha256('fixture'::bytea);
BEGIN
    SELECT id INTO STRICT rid FROM execution_root WHERE application_id=app AND kind='run';
    INSERT INTO execution_charge(application_id,root_id,node_id,kind,operation_key,request_digest,state)
        VALUES (app,rid,rid,'model','send',digest,'authorized');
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
        UPDATE execution_root SET state='closed',closed_at=clock_timestamp(),running_since=clock_timestamp()
          WHERE (application_id,id)=(app,rid);
        RAISE EXCEPTION 'closed with a running clock';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    INSERT INTO execution_node(application_id,root_id,id,parent_id,kind,depth,admission_key,request_digest,
        state,depth_ceiling,parallel_ceiling,authority_digest)
        VALUES (app,rid,first_child,rid,'task',1,'a',digest,'open',3,1,digest),
               (app,rid,sibling,rid,'task',1,'b',digest,'open',3,1,digest);
    BEGIN
        UPDATE run SET execution_node_id=first_child WHERE (application_id,id)=(app,rid);
        RAISE EXCEPTION 'swapped the funded node after admission';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        UPDATE execution_node SET parent_id=sibling WHERE (application_id,root_id,id)=(app,rid,first_child);
        RAISE EXCEPTION 'changed ancestry';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO execution_node(application_id,root_id,parent_id,kind,depth,admission_key,request_digest,
            state,depth_ceiling,parallel_ceiling,authority_digest)
            VALUES (app,rid,first_child,'task',3,'bad-depth',digest,'open',3,1,digest);
        RAISE EXCEPTION 'skipped depth';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        UPDATE execution_allocation SET free=101 WHERE (application_id,root_id,node_id)=(app,rid,rid) AND dimension='model_attempts';
        RAISE EXCEPTION 'created attempts';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    UPDATE execution_allocation SET free=50,allocated_below=50 WHERE (application_id,root_id,node_id)=(app,rid,rid) AND dimension='model_attempts';
    BEGIN
        INSERT INTO execution_allocation(application_id,root_id,node_id,dimension,ceiling,granted,free)
            VALUES (app,rid,first_child,'model_attempts',101,1,1);
        RAISE EXCEPTION 'child ceiling exceeded parent';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    INSERT INTO execution_allocation(application_id,root_id,node_id,dimension,ceiling,granted,free)
        VALUES (app,rid,first_child,'model_attempts',50,40,40);
    BEGIN
        INSERT INTO execution_allocation(application_id,root_id,node_id,dimension,ceiling,granted,free)
            VALUES (app,rid,sibling,'model_attempts',50,11,11);
        RAISE EXCEPTION 'siblings exceeded parent';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    INSERT INTO execution_allocation(application_id,root_id,node_id,dimension,ceiling,granted,free)
        VALUES (app,rid,sibling,'model_attempts',50,10,10);
    BEGIN
        UPDATE execution_allocation SET free=51,allocated_below=49 WHERE (application_id,root_id,node_id)=(app,rid,rid) AND dimension='model_attempts';
        RAISE EXCEPTION 'parent reclaimed allocated attempts';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO execution_charge_amount(application_id,root_id,charge_id,dimension,reserved,settled)
            SELECT app,rid,id,'model_attempts',20,21 FROM execution_charge WHERE (application_id,root_id)=(app,rid);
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
