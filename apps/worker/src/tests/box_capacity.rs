use super::*;

#[tokio::test]
async fn box_run_longer_than_every_launcher_fails_without_waiting() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let plain_fixture = Fixture::new(None).await?;
    let plain = plain_fixture.enqueue(10_000).await?;
    query(
        "UPDATE profile_revision SET settings = settings || '{\"sandboxMode\":\"always\"}'
           WHERE profile_id = $1",
    )
    .bind(&fixture.profile.0)
    .execute(&fixture.pool)
    .await?;
    let long = fixture.enqueue(10_000).await?;
    let short = fixture.enqueue(4_000).await?;

    assert_eq!(
        fail_unhostable_box_runs(&fixture.pool, Some(fixture.app)).await?,
        0,
        "without published box capacity runs keep waiting"
    );

    let worker = fixture.registration(true).await?;
    worker
        .publish_box_capacity(
            &fixture.pool,
            WorkerBoxCapacity {
                sample: None,
                max_run_ms: Some(5_000),
                named_network: false,
                available: Some(false),
            },
            60_000,
        )
        .await?;
    let before = root_locker(&fixture, short).await?;
    let failed = fail_unhostable_box_runs(&fixture.pool, Some(fixture.app)).await?;
    let plain_failed = fail_unhostable_box_runs(&fixture.pool, Some(plain_fixture.app)).await?;
    assert_eq!(failed, 1);
    assert_eq!(plain_failed, 0);

    let row = fixture.snapshot(long).await?;
    assert_eq!(row.status, "failed");
    assert_eq!(row.failure_code.as_deref(), Some("unsupported_capability"));
    let events = fixture.events(long).await?;
    let last = events.last().unwrap();
    assert_eq!(last.1, "run.failed");
    assert_eq!(last.2["failure"]["code"], "unsupported_capability");
    let dispatch: i64 =
        query_scalar("SELECT count(*) FROM outbox WHERE run_id = $1 AND topic = 'run.dispatch'")
            .bind(long.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(dispatch, 0);

    assert_eq!(fixture.snapshot(short).await?.status, "queued");
    assert_eq!(root_locker(&fixture, short).await?, before);
    assert_eq!(plain_fixture.snapshot(plain).await?.status, "queued");
    Ok(())
}

#[tokio::test]
async fn box_run_needing_named_hosts_fails_when_no_launcher_allows_them() -> TestResult {
    let fixture = Fixture::new(None).await?;
    query(
        "UPDATE profile_revision SET settings = settings || '{\"sandboxMode\":\"always\"}'
           WHERE profile_id = $1",
    )
    .bind(&fixture.profile.0)
    .execute(&fixture.pool)
    .await?;
    let networked = fixture.enqueue(4_000).await?;
    let offline = fixture.enqueue(4_000).await?;
    query(
        "UPDATE session SET execution_policy = $2
         WHERE id = (SELECT session_id FROM run WHERE id = $1)",
    )
    .bind(networked.0)
    .bind(serde_json::json!({
        "version": 1,
        "tools": {"native": "full", "gateway": {"mode": "allowlist", "tools": []}},
        "network": {"allow": ["example.com"]}
    }))
    .execute(&fixture.pool)
    .await?;

    let worker = fixture.registration(true).await?;
    worker
        .publish_box_capacity(
            &fixture.pool,
            WorkerBoxCapacity {
                sample: None,
                max_run_ms: Some(5_000),
                named_network: true,
                available: Some(false),
            },
            60_000,
        )
        .await?;
    let allowed = fail_unhostable_box_runs(&fixture.pool, Some(fixture.app)).await?;
    worker
        .publish_box_capacity(
            &fixture.pool,
            WorkerBoxCapacity {
                sample: None,
                max_run_ms: Some(5_000),
                named_network: false,
                available: Some(false),
            },
            60_000,
        )
        .await?;
    let refused = fail_unhostable_box_runs(&fixture.pool, Some(fixture.app)).await?;
    assert_eq!(allowed, 0);
    assert_eq!(refused, 1);

    let row = fixture.snapshot(networked).await?;
    assert_eq!(row.failure_code.as_deref(), Some("unsupported_capability"));
    let events = fixture.events(networked).await?;
    assert_eq!(
        events.last().unwrap().2["failure"]["message"],
        "No worker offers a sandbox with named network hosts."
    );
    assert_eq!(fixture.snapshot(offline).await?.status, "queued");
    Ok(())
}

#[tokio::test]
async fn offline_box_dispatch_skips_a_backlog_of_named_network_requests() -> TestResult {
    use patina_store::{
        box_capacity::{BoxHosting, Dispatch},
        test_support::dispatch_run,
    };
    let f = Fixture::new(None).await?;
    query("UPDATE profile_revision SET settings=settings||'{\"sandboxMode\":\"always\"}' WHERE profile_id=$1")
        .bind(&f.profile.0).execute(&f.pool).await?;
    query("UPDATE application SET box_network_hosts=ARRAY['example.com'], max_queued_runs=2000,max_queued_runs_per_tenant=2000 WHERE id=$1")
        .bind(f.app.0).execute(&f.pool).await?;
    let offline = f.enqueue(60_000).await?;
    query("WITH sessions AS (
        INSERT INTO session(application_id,tenant_id,actor_id,profile_id,profile_revision,execution_policy)
        SELECT s.application_id,s.tenant_id,s.actor_id,s.profile_id,s.profile_revision,$3 FROM session s
        JOIN run r ON (r.application_id,r.session_id)=(s.application_id,s.id)
        CROSS JOIN generate_series(1,1024) WHERE r.application_id=$1 AND r.id=$2 RETURNING id
    ), roots AS (
        INSERT INTO execution_root(application_id,id,tenant_id,actor_id,kind,policy_version,ledger_format,
            policy_digest,wall_deadline_at,execution_limit_us,max_depth,max_parallel)
        SELECT e.application_id,s.id,e.tenant_id,e.actor_id,'run',e.policy_version,e.ledger_format,
            e.policy_digest,e.wall_deadline_at,e.execution_limit_us,e.max_depth,e.max_parallel
        FROM execution_root e CROSS JOIN sessions s WHERE (e.application_id,e.id)=($1,$2)
        RETURNING *
    ), nodes AS (
        INSERT INTO execution_node(application_id,root_id,id,kind,depth,admission_key,request_digest,
            run_id,state,depth_ceiling,parallel_ceiling,authority_digest,wall_deadline_at)
        SELECT $1,e.id,e.id,'run',0,e.id::text,sha256(uuid_send(e.id)),e.id,'open',
            e.max_depth,e.max_parallel,a.authority_digest,e.wall_deadline_at
        FROM roots e JOIN execution_authority a ON (a.application_id,a.root_id,a.node_id)=($1,$2,$2)
        RETURNING id
    ), bindings AS (
        INSERT INTO execution_authority(application_id,root_id,node_id,format_version,effective,authority_digest)
        SELECT $1,n.id,n.id,2,a.effective,a.authority_digest
        FROM nodes n JOIN execution_authority a ON (a.application_id,a.root_id,a.node_id)=($1,$2,$2)
        RETURNING node_id AS id
    ), queued AS (
        INSERT INTO run(application_id,id,session_id,idempotency_key,request_digest,input,deadline_ms,
            max_output_tokens,execution_policy_version,execution_node_id)
        SELECT $1,id,id,id::text,sha256(uuid_send(id)),'{}',60000,128,'root-ledger-v2',id FROM bindings RETURNING id
    ) INSERT INTO outbox(run_id,topic,eligible_at) SELECT id,'run.dispatch',now()-interval '10 seconds' FROM queued")
        .bind(f.app.0).bind(offline.0).bind(json!({"version":1,"network":{"allow":["example.com"]}})).execute(&f.pool).await?;
    let full = f.registration(true).await?;
    full.publish_box_capacity(
        &f.pool,
        WorkerBoxCapacity {
            sample: None,
            max_run_ms: Some(60_000),
            named_network: true,
            available: Some(false),
        },
        60_000,
    )
    .await?;
    let worker = f.registration(true).await?;
    let Dispatch::PrepareBox(candidate) = dispatch_run(
        &f.pool,
        &worker,
        Some(f.app),
        LEASE,
        QUEUE,
        Some(BoxHosting {
            max_lifetime_ms: 60_000,
            named_network: false,
        }),
    )
    .await?
    else {
        return Err("offline work starved".into());
    };
    assert_eq!(candidate.identity.run_id, offline);
    Ok(())
}
