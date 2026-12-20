-- Simulate records left by a future writer after rollback. Current admission
-- cannot create these. Each test uses a fresh application and transaction.
DO $$
DECLARE
    app uuid := current_setting('test.ledger_app')::uuid;
    sid uuid := current_setting('test.ledger_session')::uuid;
    rid uuid := uuidv7();
    wid uuid := uuidv7();
    team_id uuid := uuidv7();
    generation uuid := uuidv7();
    cid uuid := uuidv7();
    attempt uuid := uuidv7();
    charge uuid := uuidv7();
    digest bytea := sha256('fixture'::bytea);
BEGIN
    UPDATE application SET execution_policy_version='root-ledger-v1' WHERE id=app;
    INSERT INTO credit_allocation(application_id,tenant_id,revision,ceiling,max_attempt_charge,
        input_token_rate,output_token_rate,declared_provider_overshoot,revoked)
        VALUES (app,'tenant',1,500,100,1,1,0,false);
    INSERT INTO credit_budget(application_id,tenant_id,period_start,allocation_revision,ceiling,held)
        VALUES (app,'tenant',credit_period_start(),1,500,200);
    INSERT INTO execution_root(application_id,id,tenant_id,actor_id,kind,policy_version,policy_digest,
        funding_kind,period_start,allocation_revision,reserved_credit,wall_deadline_at,execution_limit_us,max_depth,max_parallel)
    SELECT app,id,'tenant','actor',kind,'root-ledger-v1',digest,'tenant',credit_period_start(),1,100,now()+interval '1 day',60000000,4,2
    FROM (VALUES (rid,'team_job'),(wid,'workflow')) roots(id,kind);

    INSERT INTO execution_node(application_id,root_id,id,kind,depth,admission_key,request_digest,
        run_id,workflow_id,state,depth_ceiling,parallel_ceiling,authority_digest)
    VALUES (app,rid,rid,'run',0,'lead',digest,rid,NULL,'open',4,2,digest),
           (app,wid,wid,'workflow',0,'flow',digest,NULL,wid,'open',4,2,digest);
    INSERT INTO execution_allocation(application_id,root_id,node_id,dimension,ceiling,granted,free)
        VALUES (app,rid,rid,'credit',100,100,100),(app,wid,wid,'credit',100,100,100);
    INSERT INTO workflow(application_id,id,tenant_id,actor_id,accepted_key,digest,request,max_invocations,
        max_parallel,max_attempts,deadline_at,due_at,rust_owned,execution_policy_version,execution_node_id)
        VALUES (app,wid,'tenant','actor','flow',digest,'{}',1,1,1,now()+interval '1 hour',now(),true,'root-ledger-v1',wid);
    INSERT INTO workflow_cancel_intent(application_id,workflow_id) VALUES (app,wid);
    INSERT INTO run(application_id,id,session_id,idempotency_key,request_digest,input,max_output_tokens,
        execution_policy_version,execution_node_id,created_at,deadline_ms,wait_generation)
        VALUES (app,rid,sid,'lead',digest,'{}',128,'root-ledger-v1',rid,now()-interval '2 days',60000,generation);
    INSERT INTO team(application_id,id,tenant_id,actor_id,limits) VALUES (app,team_id,'tenant','actor','{}');
    INSERT INTO team_job(application_id,id,team_id,turns_left,deadline_at,execution_root_id,execution_node_id)
        VALUES (app,rid,team_id,2,now()-interval '1 hour',rid,rid);
    INSERT INTO team_turn(application_id,root_id,run_id,session_id) VALUES (app,rid,rid,sid);
    INSERT INTO workflow_call(application_id,parent_run_id,tool_call_id,wait_generation,target_digest,
        request_digest,reserved_attempts,member_tasks,execution_root_id,execution_node_id)
        VALUES (app,rid,uuidv7(),generation,'member','wait',0,'{}',rid,rid);
    INSERT INTO execution_charge(application_id,root_id,id,node_id,kind,operation_key,request_digest,
        decision_id,provider_attempt_number,run_id,attempt_id,fence,operator_call_id,state)
        VALUES (app,rid,charge,rid,'model','send',digest,uuidv7(),1,rid,attempt,1,cid,'dispatched');
    INSERT INTO operator_model_call(application_id,id,tenant_id,run_id,attempt_id,started_at,provider,
        model,credential_kind,execution_root_id,execution_node_id,execution_charge_id,execution_policy_version)
        VALUES (app,cid,'tenant',rid,attempt,now(),'openai','fixture','api_key',rid,rid,charge,'root-ledger-v1');
    INSERT INTO credit_reservation(application_id,tenant_id,run_id,period_start,allocation_revision,
        attempt_id,max_charge,status,review_at,per_call_accounting,ledger_projection)
        VALUES (app,'tenant',rid,credit_period_start(),1,attempt,100,'pending',now(),true,true);
    INSERT INTO model_call_credit(application_id,run_id,call_id,tenant_id,period_start,allocation_revision,
        held,search_credits_per_usd,ledger_projection)
        VALUES (app,rid,cid,'tenant',credit_period_start(),1,20,0,true);
END;
$$;
