use super::*;

#[tokio::test]
async fn gateway_write_policy_cannot_authorize_external_writes() -> TestResult {
    use patina_store::gateway::{
        external,
        external_writes::{self, ExternalWrite, Permission},
    };
    let fixture = Fixture::new(4, None).await?;
    let (run, id) = external_run(&fixture, true, "gateway").await?;
    let servers = external::live_servers(&fixture.pool, run, Some(id)).await?;
    assert_eq!(servers.len(), 1);
    assert!(!servers[0].writes);
    let write = ExternalWrite {
        server_id: id,
        tool_call_id: Uuid::now_v7(),
        tool_name: "create_issue",
        definition_sha256: [1; 32],
        arguments_sha256: [2; 32],
    };
    assert!(matches!(
        external_writes::permission(&fixture.pool, run, write).await?,
        Permission::Refused
    ));
    Ok(())
}

#[tokio::test]
async fn an_external_write_is_approved_by_its_end_user_and_sent_once() -> TestResult {
    use patina_contracts::v1::AnswerRunInputRequest;
    use patina_store::{
        gateway::{
            external,
            external_writes::{self, ExternalWrite, Permission},
            writes,
        },
        sessions::ActorScope,
    };

    let fixture = Fixture::new(4, None).await?;
    let (run, id) = writing_run(&fixture).await?;
    let write = ExternalWrite {
        server_id: id,
        tool_call_id: Uuid::now_v7(),
        tool_name: "create_issue",
        definition_sha256: [1; 32],
        arguments_sha256: [2; 32],
    };
    let live = |pool| external::live_servers(pool, run, Some(id));
    query("UPDATE mcp_server SET allow_writes=false WHERE application_id=$1 AND id=$2")
        .bind(fixture.id.0)
        .bind(id)
        .execute(&fixture.pool)
        .await?;
    assert!(!live(&fixture.pool).await?.iter().any(|s| s.writes));
    assert!(
        matches!(
            external_writes::permission(&fixture.pool, run, write).await?,
            Permission::Refused
        ),
        "no write is asked for until the operator allows writes"
    );

    query("UPDATE mcp_server SET allow_writes = true WHERE application_id = $1 AND id = $2")
        .bind(fixture.id.0)
        .bind(id)
        .execute(&fixture.pool)
        .await?;
    assert!(live(&fixture.pool).await?[0].writes);
    let pending = park_write(&fixture, run, write).await?;
    assert!(
        !external_writes::authorize(&fixture.pool, run, write, pending).await?,
        "nothing is sent before the end user approves"
    );
    let stranger = ActorScope {
        application_id: fixture.id,
        tenant_id: "theirs",
        actor_id: "actor",
    };
    assert!(matches!(
        patina_store::run_inputs::answer(
            &fixture.pool,
            stranger,
            run.run_id,
            pending.input_id.unwrap(),
            &AnswerRunInputRequest::Approve
        )
        .await?,
        patina_store::run_inputs::Decided::NotFound
    ));
    let owner = ActorScope {
        tenant_id: "mine",
        ..stranger
    };
    assert!(matches!(
        patina_store::run_inputs::answer(
            &fixture.pool,
            owner,
            run.run_id,
            pending.input_id.unwrap(),
            &AnswerRunInputRequest::Approve
        )
        .await?,
        patina_store::run_inputs::Decided::Recorded(_)
    ));
    assert_replay_returns_the_receipt(&fixture.pool, owner, run.run_id, pending.input_id.unwrap())
        .await?;
    let run = claim(&fixture).await?;
    let changed = ExternalWrite {
        arguments_sha256: [3; 32],
        ..write
    };
    assert!(
        !external_writes::authorize(&fixture.pool, run, changed, pending).await?,
        "an approval covers only the arguments it was given for"
    );
    assert!(external_writes::authorize(&fixture.pool, run, write, pending).await?);
    assert!(
        !external_writes::authorize(&fixture.pool, run, write, pending).await?,
        "an approved write is sent once"
    );
    let in_flight: Option<Uuid> = sqlx::query_scalar(
        "SELECT gateway_write_in_flight FROM run WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(in_flight, Some(pending.operation_id));
    assert!(writes::settle(&fixture.pool, run, pending.operation_id, true).await?);

    Ok(())
}

#[tokio::test]
async fn an_operator_who_withdraws_writes_stops_an_approved_one() -> TestResult {
    use patina_contracts::v1::AnswerRunInputRequest;
    use patina_store::{
        gateway::external_writes::{self, ExternalWrite},
        sessions::ActorScope,
    };

    let fixture = Fixture::new(4, None).await?;
    let (run, id) = writing_run(&fixture).await?;
    query("UPDATE mcp_server SET allow_writes = true WHERE application_id = $1 AND id = $2")
        .bind(fixture.id.0)
        .bind(id)
        .execute(&fixture.pool)
        .await?;
    let owner = ActorScope {
        application_id: fixture.id,
        tenant_id: "mine",
        actor_id: "actor",
    };
    let next = ExternalWrite {
        server_id: id,
        tool_call_id: Uuid::now_v7(),
        tool_name: "create_issue",
        definition_sha256: [1; 32],
        arguments_sha256: [2; 32],
    };
    let pending = park_write(&fixture, run, next).await?;
    assert!(matches!(
        patina_store::run_inputs::answer(
            &fixture.pool,
            owner,
            run.run_id,
            pending.input_id.unwrap(),
            &AnswerRunInputRequest::Approve
        )
        .await?,
        patina_store::run_inputs::Decided::Recorded(_)
    ));
    let run = claim(&fixture).await?;
    query("UPDATE mcp_server SET allow_writes = false WHERE application_id = $1 AND id = $2")
        .bind(fixture.id.0)
        .bind(id)
        .execute(&fixture.pool)
        .await?;
    assert!(
        !external_writes::authorize(&fixture.pool, run, next, pending).await?,
        "an operator who withdraws writes stops an approved one before it is sent"
    );
    Ok(())
}

#[tokio::test]
async fn an_always_allowed_tool_writes_without_asking_until_its_definition_changes() -> TestResult {
    use patina_contracts::v1::AnswerRunInputRequest;
    use patina_store::{
        gateway::{
            external_writes::{self, ExternalWrite, Permission},
            writes,
        },
        sessions::ActorScope,
    };

    let fixture = Fixture::new(4, None).await?;
    let (run, id, _) = writing_connection(&fixture).await?;
    let write = |definition: u8| ExternalWrite {
        server_id: id,
        tool_call_id: Uuid::now_v7(),
        tool_name: "create_issue",
        definition_sha256: [definition; 32],
        arguments_sha256: [2; 32],
    };
    let owner = ActorScope {
        application_id: fixture.id,
        tenant_id: "mine",
        actor_id: "actor",
    };
    let first = write(1);
    let pending = park_write(&fixture, run, first).await?;
    assert!(matches!(
        patina_store::run_inputs::answer(
            &fixture.pool,
            owner,
            run.run_id,
            pending.input_id.unwrap(),
            &AnswerRunInputRequest::ApproveAlways
        )
        .await?,
        patina_store::run_inputs::Decided::Recorded(_)
    ));
    let run = claim(&fixture).await?;
    assert!(external_writes::authorize(&fixture.pool, run, first, pending).await?);
    assert!(writes::settle(&fixture.pool, run, pending.operation_id, true).await?);

    let second = write(1);
    let Permission::Allowed(pending) =
        external_writes::permission(&fixture.pool, run, second).await?
    else {
        return Err("an always allowed tool does not ask again".into());
    };
    assert!(external_writes::authorize(&fixture.pool, run, second, pending).await?);
    assert!(writes::settle(&fixture.pool, run, pending.operation_id, true).await?);
    let asked: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM run_event WHERE application_id = $1 AND run_id = $2
           AND type = 'input.requested'",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(asked, 1, "the end user was asked once");

    assert!(
        matches!(
            external_writes::permission(&fixture.pool, run, write(9)).await?,
            Permission::Ask
        ),
        "a changed tool definition asks again"
    );

    Ok(())
}

#[tokio::test]
async fn withdrawing_a_standing_permission_stops_a_write_that_was_not_sent() -> TestResult {
    use patina_store::gateway::{
        external_writes::{self, ExternalWrite, Permission},
        oauth::ConnectionOwner,
        tool_permissions::{self, Standing},
    };

    let fixture = Fixture::new(4, None).await?;
    let (run, id, connection) = writing_connection(&fixture).await?;
    let owner = ConnectionOwner {
        app: fixture.id,
        tenant: "mine",
        actor: "actor",
    };
    let write = || ExternalWrite {
        server_id: id,
        tool_call_id: Uuid::now_v7(),
        tool_name: "create_issue",
        definition_sha256: [1; 32],
        arguments_sha256: [2; 32],
    };
    for (withdrawn, name) in [
        (Standing::Default, "asking again"),
        (Standing::Never, "never"),
        (Standing::AlwaysAllow(&[9; 32]), "another definition"),
    ] {
        let allow = Standing::AlwaysAllow(&[1; 32]);
        assert!(
            tool_permissions::set(&fixture.pool, owner, connection, "create_issue", allow).await?
        );
        let write = write();
        let Permission::Allowed(pending) =
            external_writes::permission(&fixture.pool, run, write).await?
        else {
            return Err("a standing permission allows the write".into());
        };
        assert!(
            tool_permissions::set(&fixture.pool, owner, connection, "create_issue", withdrawn)
                .await?
        );
        assert!(
            !external_writes::authorize(&fixture.pool, run, write, pending).await?,
            "{name}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_never_allowed_tool_is_refused_and_a_removed_connection_forgets_its_choices() -> TestResult
{
    use patina_store::gateway::{
        external,
        external_writes::{self, ExternalWrite, Permission},
        oauth::ConnectionOwner,
        tool_permissions::{self, Standing},
    };

    let fixture = Fixture::new(4, None).await?;
    let (run, id, connection) = writing_connection(&fixture).await?;
    let write = ExternalWrite {
        server_id: id,
        tool_call_id: Uuid::now_v7(),
        tool_name: "create_issue",
        definition_sha256: [1; 32],
        arguments_sha256: [2; 32],
    };
    let connection_owner = ConnectionOwner {
        app: fixture.id,
        tenant: "mine",
        actor: "actor",
    };
    assert!(
        tool_permissions::set(
            &fixture.pool,
            connection_owner,
            connection,
            "create_issue",
            Standing::Never
        )
        .await?
    );
    assert!(matches!(
        external_writes::permission(&fixture.pool, run, write).await?,
        Permission::Refused
    ));
    assert!(
        external::live_servers(&fixture.pool, run, Some(id))
            .await?
            .is_empty()
    );
    let stranger = ConnectionOwner {
        tenant: "theirs",
        ..connection_owner
    };
    assert!(
        !tool_permissions::set(
            &fixture.pool,
            stranger,
            connection,
            "create_issue",
            Standing::Default
        )
        .await?,
        "only the connection's own end user changes its permissions"
    );
    assert!(oauth::disconnect(&fixture.pool, fixture.id, "mine", "actor", connection).await?);
    assert!(
        tool_permissions::list(&fixture.pool, connection_owner, connection)
            .await?
            .is_empty(),
        "a removed connection keeps no permissions"
    );
    Ok(())
}

#[tokio::test]
async fn a_grant_that_needs_reauthorizing_stops_calls_and_forgets_tool_choices() -> TestResult {
    use patina_store::gateway::{
        external,
        oauth::ConnectionOwner,
        tool_permissions::{self, Standing},
    };

    let fixture = Fixture::new(4, None).await?;
    let (run, id, connection) = writing_connection(&fixture).await?;
    let owner = ConnectionOwner {
        app: fixture.id,
        tenant: "mine",
        actor: "actor",
    };
    for (tool, standing) in [
        ("create_issue", Standing::AlwaysAllow(&[1; 32])),
        ("delete_repo", Standing::Never),
    ] {
        assert!(tool_permissions::set(&fixture.pool, owner, connection, tool, standing).await?);
    }
    assert!(
        external::live_servers(&fixture.pool, run, Some(id))
            .await?
            .is_empty()
    );
    query(
        "UPDATE mcp_oauth_connection SET status = 'reauthorization_required'
          WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.id.0)
    .bind(connection)
    .execute(&fixture.pool)
    .await?;
    assert!(
        !external::live_servers(&fixture.pool, run, Some(id)).await?[0].connected,
        "a call already connected with the old token is refused before it is sent"
    );
    assert!(
        tool_permissions::list(&fixture.pool, owner, connection)
            .await?
            .is_empty(),
        "the next grant may be for another upstream account"
    );
    Ok(())
}

#[tokio::test]
async fn an_approval_asked_before_authorizing_again_cannot_be_decided() -> TestResult {
    use patina_contracts::v1::AnswerRunInputRequest;
    use patina_store::{gateway::external_writes::ExternalWrite, sessions::ActorScope};

    let fixture = Fixture::new(4, None).await?;
    let (run, id) = writing_run(&fixture).await?;
    query("UPDATE mcp_server SET allow_writes = true WHERE application_id = $1 AND id = $2")
        .bind(fixture.id.0)
        .bind(id)
        .execute(&fixture.pool)
        .await?;
    let write = ExternalWrite {
        server_id: id,
        tool_call_id: Uuid::now_v7(),
        tool_name: "create_issue",
        definition_sha256: [1; 32],
        arguments_sha256: [2; 32],
    };
    let pending = park_write(&fixture, run, write).await?;
    connect(
        &fixture,
        id,
        "mine",
        "access-other-account",
        Duration::hours(1),
    )
    .await?;
    let owner = ActorScope {
        application_id: fixture.id,
        tenant_id: "mine",
        actor_id: "actor",
    };
    let decided = patina_store::run_inputs::answer(
        &fixture.pool,
        owner,
        run.run_id,
        pending.input_id.unwrap(),
        &AnswerRunInputRequest::ApproveAlways,
    )
    .await?;
    assert!(
        matches!(decided, patina_store::run_inputs::Decided::Closed),
        "the approval was asked for the grant the end user replaced"
    );
    let standing: i64 = query_scalar(
        "SELECT count(*) FROM mcp_tool_permission WHERE application_id = $1 AND permission = 'always_allow'",
    )
    .bind(fixture.id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        standing, 0,
        "no standing permission carries to the new grant"
    );
    Ok(())
}

async fn assert_replay_returns_the_receipt(
    pool: &sqlx::PgPool,
    owner: patina_store::sessions::ActorScope<'_>,
    run: patina_contracts::RunId,
    approval: uuid::Uuid,
) -> TestResult {
    use patina_contracts::v1::AnswerRunInputRequest;
    assert!(matches!(
        patina_store::run_inputs::answer(
            pool,
            owner,
            run,
            approval,
            &AnswerRunInputRequest::Approve
        )
        .await?,
        patina_store::run_inputs::Decided::Recorded(_)
    ));
    for different in [
        &AnswerRunInputRequest::Decline,
        &AnswerRunInputRequest::ApproveAlways,
    ] {
        assert!(matches!(
            patina_store::run_inputs::answer(pool, owner, run, approval, different).await?,
            patina_store::run_inputs::Decided::Closed
        ));
    }
    Ok(())
}
