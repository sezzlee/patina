use chrono::{Duration, Utc};
use patina_contracts::{
    ApplicationId, SessionId,
    v1::{CallerBearer, McpAuthMode, McpServerSelection, McpToolSelection},
};
use patina_store::{
    execution::{FinishState, Finished, RunFence, WorkerRegistration, claim_run, finish_run},
    gateway::external::{
        self, NewExternalServer, PatchExternalServer, SelectionRefusal, ServerWrite,
    },
    runs::{AcceptRunOutcome, RequestedTools, accept_run_with_tools, request_run_cancel},
    sessions::{CreateSessionOutcome, create_session},
};
use serde_json::json;
use sqlx::{query, query_scalar};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{Fixture, TestResult};

const TOKEN: &str = "caller-secret-token-0123456789";

pub(super) async fn server(fixture: &Fixture, name: &str) -> TestResult<Uuid> {
    let new = NewExternalServer {
        name: name.to_owned(),
        url: "https://mcp.example.com/mcp".to_owned(),
        enabled: None,
        auth_modes: None,
        tool_ceiling: None,
        max_concurrent_calls: None,
        allow_writes: None,
    };
    match external::create_server(&fixture.pool, fixture.id, new).await? {
        ServerWrite::Saved(server) => Ok(server.id),
        other => Err(format!("server was not created: {other:?}").into()),
    }
}

pub(super) fn selection(server_id: Uuid, expires_in: Option<Duration>) -> McpServerSelection {
    McpServerSelection {
        server_id,
        auth_mode: McpAuthMode::CallerBearer,
        bearer: Some(CallerBearer {
            token: Zeroizing::new(TOKEN.to_owned()),
            expires_at: expires_in.map(|offset| Utc::now() + offset),
        }),
        connection_id: None,
        tools: McpToolSelection::Allowlist {
            tools: vec!["search".to_owned()],
        },
        resources: Vec::new(),
        prompt: None,
    }
}

pub(super) async fn submit(
    fixture: &Fixture,
    session: SessionId,
    key: &str,
    selections: &[McpServerSelection],
) -> TestResult<AcceptRunOutcome> {
    let input = json!({});
    let mut admission = fixture.admission(session, key, &[3; 32], &input);
    admission.deadline_ms = Some(60_000);
    let requested = RequestedTools {
        mcp_servers: selections,
        ..RequestedTools::default()
    };
    Ok(accept_run_with_tools(&fixture.pool, &admission, requested).await?)
}

pub(super) async fn claim(fixture: &Fixture) -> TestResult<RunFence> {
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 10_000).await?;
    Ok(
        claim_run(&fixture.pool, &worker, Some(fixture.id), 10_000, 30_000)
            .await?
            .ok_or("expected the run to be claimed")?
            .fence,
    )
}

async fn run_count(fixture: &Fixture) -> TestResult<i64> {
    Ok(
        query_scalar("SELECT count(*) FROM run WHERE application_id = $1")
            .bind(fixture.id.0)
            .fetch_one(&fixture.pool)
            .await?,
    )
}

#[tokio::test]
async fn external_servers_belong_to_one_application() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let other = Fixture::new(4, None).await?;
    let id = server(&fixture, "docs").await?;
    assert!(matches!(
        external::create_server(
            &fixture.pool,
            fixture.id,
            NewExternalServer {
                name: "docs".to_owned(),
                url: "https://other.example.com/mcp".to_owned(),
                enabled: None,
                auth_modes: None,
                tool_ceiling: None,
                max_concurrent_calls: None,
                allow_writes: None,
            },
        )
        .await?,
        ServerWrite::NameTaken
    ));
    assert!(matches!(
        external::create_server(
            &fixture.pool,
            fixture.id,
            NewExternalServer {
                name: "plain".to_owned(),
                url: "http://mcp.example.com/mcp".to_owned(),
                enabled: None,
                auth_modes: None,
                tool_ceiling: None,
                max_concurrent_calls: None,
                allow_writes: None,
            },
        )
        .await?,
        ServerWrite::Invalid("url")
    ));
    assert!(
        external::get_server(&other.pool, other.id, id)
            .await?
            .is_none()
    );
    assert!(
        external::list_servers(&other.pool, other.id)
            .await?
            .ok_or("other application")?
            .is_empty()
    );
    let rename = PatchExternalServer {
        name: Some("taken".to_owned()),
        ..PatchExternalServer::default()
    };
    assert!(matches!(
        external::patch_server(&other.pool, other.id, id, rename).await?,
        ServerWrite::NotFound
    ));
    assert_eq!(
        external::delete_server(&other.pool, other.id, id).await?,
        patina_store::gateway::external::ServerDeletion::NotFound
    );
    assert!(
        external::list_servers(&fixture.pool, ApplicationId(Uuid::now_v7()))
            .await?
            .is_none()
    );
    assert_eq!(
        external::delete_server(&fixture.pool, fixture.id, id).await?,
        patina_store::gateway::external::ServerDeletion::Deleted
    );
    Ok(())
}

#[tokio::test]
async fn nine_servers_keep_their_order_and_replay_after_the_application_limit_drops() -> TestResult
{
    let fixture = Fixture::new(4, None).await?;
    let session = fixture.session("many").await?;
    let mut selections = Vec::new();
    for index in (0..9).rev() {
        selections.push(selection(
            server(&fixture, &format!("docs{index}")).await?,
            None,
        ));
    }
    let AcceptRunOutcome::Accepted(first) =
        submit(&fixture, session, "original", &selections).await?
    else {
        return Err("nine servers should be accepted".into());
    };
    query("UPDATE application SET max_run_mcp_servers = 8 WHERE id = $1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    assert!(matches!(
        submit(&fixture, session, "new", &selections).await?,
        AcceptRunOutcome::McpServerRefused(SelectionRefusal::TooMany(8))
    ));
    let AcceptRunOutcome::Replayed(replay) =
        submit(&fixture, session, "original", &selections).await?
    else {
        return Err("expected the stored receipt".into());
    };
    assert_eq!(replay.receipt.unwrap().run_id, first.run.id);
    let live = external::live_servers(&fixture.pool, claim(&fixture).await?, None).await?;
    assert!(
        live.iter()
            .map(|s| s.server_id)
            .eq(selections.iter().map(|s| s.server_id))
    );
    Ok(())
}

#[tokio::test]
async fn selected_bearer_is_sealed_opened_under_the_fence_and_cleared_at_the_end() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let id = server(&fixture, "docs").await?;
    let session = fixture.session("sealed").await?;
    assert!(
        matches!(
            submit(&fixture, session, "sealed", &[selection(id, None)]).await?,
            AcceptRunOutcome::Accepted(_)
        ),
        "set the test GATEWAY_GRANT_KEY_HEX"
    );
    let stored: String = query_scalar(
        "SELECT sealed_bearer FROM run_mcp_server WHERE application_id = $1 AND server_id = $2",
    )
    .bind(fixture.id.0)
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(!stored.contains(TOKEN));
    let run = claim(&fixture).await?;
    let live = external::live_servers(&fixture.pool, run, None).await?;
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].name, "docs");
    assert!(matches!(
        &live[0].credential,
        external::LiveCredential::Bearer { token, .. } if token.as_str() == TOKEN
    ));
    assert!(matches!(
        &live[0].tool_policy,
        McpToolSelection::Allowlist { tools } if tools == &["search"]
    ));
    let stale = RunFence {
        fence: run.fence + 1,
        ..run
    };
    assert!(
        external::live_servers(&fixture.pool, stale, None)
            .await?
            .is_empty()
    );
    assert_eq!(
        finish_run(&fixture.pool, run, Finished::Cancelled).await?,
        FinishState::Finished
    );
    let remaining: i64 = query_scalar(
        "SELECT count(*) FROM run_mcp_server WHERE run_id = $1 AND sealed_bearer IS NOT NULL",
    )
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(remaining, 0);
    Ok(())
}

#[tokio::test]
async fn bearer_sealed_for_one_run_does_not_open_for_another() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let id = server(&fixture, "docs").await?;
    let first = fixture.session("first").await?;
    let second = fixture.session("second").await?;
    for (session, key) in [(first, "first"), (second, "second")] {
        assert!(matches!(
            submit(&fixture, session, key, &[selection(id, None)]).await?,
            AcceptRunOutcome::Accepted(_)
        ));
    }
    let run = claim(&fixture).await?;
    query(
        "UPDATE run_mcp_server SET sealed_bearer = (
             SELECT sealed_bearer FROM run_mcp_server WHERE application_id = $1 AND run_id <> $2)
         WHERE application_id = $1 AND run_id = $2",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .execute(&fixture.pool)
    .await?;
    assert!(
        external::live_servers(&fixture.pool, run, None)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn attached_resources_and_prompt_are_sealed_to_their_run() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let id = server(&fixture, "docs").await?;
    let session = fixture.session("attached").await?;
    let mut chosen = selection(id, None);
    chosen.resources = vec![patina_contracts::v1::McpResourceAttachment {
        uri: "docs://guide".into(),
    }];
    chosen.prompt = Some(patina_contracts::v1::McpPromptSelection {
        name: "triage".into(),
        arguments: [("issue".to_owned(), "secret issue".to_owned())].into(),
    });
    assert!(matches!(
        submit(&fixture, session, "attached", &[chosen]).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let leaked: i64 = query_scalar(
        "SELECT count(*) FROM run_mcp_server
          WHERE application_id = $1 AND row_to_json(run_mcp_server)::text LIKE '%secret issue%'",
    )
    .bind(fixture.id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(leaked, 0, "the prompt arguments are stored sealed");
    let run = claim(&fixture).await?;
    let live = external::live_servers(&fixture.pool, run, None).await?;
    assert_eq!(live[0].content.resources[0].uri, "docs://guide");
    let prompt = live[0]
        .content
        .prompt
        .as_ref()
        .ok_or("the prompt was lost")?;
    assert_eq!(prompt.arguments["issue"], "secret issue");
    Ok(())
}

#[tokio::test]
async fn expired_or_disabled_servers_are_left_out_of_a_live_run() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let lasting = server(&fixture, "lasting").await?;
    let brief = server(&fixture, "brief").await?;
    let session = fixture.session("expiry").await?;
    let selections = [
        selection(lasting, None),
        selection(brief, Some(Duration::minutes(5))),
    ];
    assert!(matches!(
        submit(&fixture, session, "expiry", &selections).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let run = claim(&fixture).await?;
    query("UPDATE run_mcp_server SET bearer_expires_at = clock_timestamp() - interval '1 second' WHERE server_id = $1")
        .bind(brief)
        .execute(&fixture.pool)
        .await?;
    let live = external::live_servers(&fixture.pool, run, None).await?;
    assert_eq!(
        live.iter()
            .map(|server| server.server_id)
            .collect::<Vec<_>>(),
        [lasting]
    );
    let disable = PatchExternalServer {
        enabled: Some(false),
        ..PatchExternalServer::default()
    };
    external::patch_server(&fixture.pool, fixture.id, lasting, disable).await?;
    assert!(
        external::live_servers(&fixture.pool, run, None)
            .await?
            .is_empty()
    );
    Ok(())
}

#[tokio::test]
async fn selection_is_refused_before_a_run_exists() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let other = Fixture::new(4, None).await?;
    let foreign = server(&other, "docs").await?;
    let disabled = server(&fixture, "disabled").await?;
    let disable = PatchExternalServer {
        enabled: Some(false),
        ..PatchExternalServer::default()
    };
    external::patch_server(&fixture.pool, fixture.id, disabled, disable).await?;
    let usable = server(&fixture, "usable").await?;
    let session = fixture.session("refused").await?;
    let cases = [
        (
            selection(foreign, None),
            SelectionRefusal::NotFound,
            "foreign",
        ),
        (
            selection(disabled, None),
            SelectionRefusal::Disabled,
            "disabled",
        ),
        (
            selection(usable, Some(Duration::seconds(-1))),
            SelectionRefusal::Expired,
            "expired",
        ),
    ];
    for (selection, expected, key) in cases {
        let outcome = submit(&fixture, session, key, &[selection]).await?;
        assert!(
            matches!(outcome, AcceptRunOutcome::McpServerRefused(refusal) if refusal == expected),
            "{key}: {outcome:?}"
        );
    }
    assert_eq!(run_count(&fixture).await?, 0);
    Ok(())
}

#[tokio::test]
async fn sandbox_with_named_hosts_gets_no_external_servers() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let id = server(&fixture, "docs").await?;
    query("UPDATE application SET max_native_tools = 'full', box_network_hosts = ARRAY['example.com'] WHERE id = $1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    query("UPDATE profile_revision SET settings = settings || $2 WHERE profile_id = $1 AND revision = 1")
        .bind(&fixture.profile.0)
        .bind(json!({"rustBoxRequired": true, "tools": "full"}))
        .execute(&fixture.pool)
        .await?;
    let policy = json!({
        "version": 1,
        "tools": {"native": "full", "gateway": {"mode": "allowlist", "tools": []}},
        "network": {"allow": ["example.com"]},
    });
    let CreateSessionOutcome::Created(session) = create_session(
        &fixture.pool,
        fixture.scope("network"),
        &fixture.profile,
        1,
        Some(&policy),
    )
    .await?
    else {
        return Err("expected a session with named hosts".into());
    };
    let outcome = submit(&fixture, session.id, "network", &[selection(id, None)]).await?;
    assert!(
        matches!(
            outcome,
            AcceptRunOutcome::McpServerRefused(SelectionRefusal::BoxNetwork)
        ),
        "{outcome:?}"
    );
    assert_eq!(run_count(&fixture).await?, 0);
    Ok(())
}

#[tokio::test]
async fn cancelling_a_queued_run_clears_its_bearer() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let id = server(&fixture, "docs").await?;
    let session = fixture.session("cancel").await?;
    let AcceptRunOutcome::Accepted(accepted) =
        submit(&fixture, session, "cancel", &[selection(id, None)]).await?
    else {
        return Err("expected the run to be accepted".into());
    };
    request_run_cancel(&fixture.pool, fixture.scope("cancel"), accepted.run.id).await?;
    let sealed: Option<String> =
        query_scalar("SELECT sealed_bearer FROM run_mcp_server WHERE run_id = $1")
            .bind(accepted.run.id.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert!(sealed.is_none());
    Ok(())
}

#[tokio::test]
async fn a_cancel_request_stops_a_running_run_from_reading_its_bearer() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let id = server(&fixture, "docs").await?;
    let session = fixture.session("running-cancel").await?;
    submit(&fixture, session, "running-cancel", &[selection(id, None)]).await?;
    let run = claim(&fixture).await?;
    assert_eq!(
        external::live_servers(&fixture.pool, run, None)
            .await?
            .len(),
        1
    );
    request_run_cancel(&fixture.pool, fixture.scope("running-cancel"), run.run_id).await?;
    assert!(
        external::live_servers(&fixture.pool, run, None)
            .await?
            .is_empty()
    );
    Ok(())
}

#[tokio::test]
async fn a_server_url_is_stored_in_its_normalized_form() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let saved = external::create_server(
        &fixture.pool,
        fixture.id,
        NewExternalServer {
            name: "upper".to_owned(),
            url: "HTTPS://MCP.Example.com/mcp".to_owned(),
            enabled: None,
            auth_modes: None,
            tool_ceiling: None,
            max_concurrent_calls: None,
            allow_writes: None,
        },
    )
    .await?;
    let ServerWrite::Saved(server) = saved else {
        return Err(format!("server was not created: {saved:?}").into());
    };
    assert_eq!(server.url, "https://mcp.example.com/mcp");
    Ok(())
}

#[tokio::test]
async fn a_run_cannot_select_another_end_users_connection() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let bearer_server = server(&fixture, "docs").await?;
    let oauth_server = server(&fixture, "tracker").await?;
    query(
        "UPDATE mcp_server SET auth_modes = ARRAY['caller_bearer','oauth_connection'],
                oauth_issuer = 'https://auth.example.com', oauth_resource = 'https://mcp.example.com/mcp'
          WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.id.0)
    .bind(oauth_server)
    .execute(&fixture.pool)
    .await?;
    let session = fixture.session("mine").await?;
    assert!(matches!(
        submit(&fixture, session, "own", &[selection(bearer_server, None)]).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let run: Uuid = query_scalar("SELECT run_id FROM run_mcp_server WHERE application_id = $1")
        .bind(fixture.id.0)
        .fetch_one(&fixture.pool)
        .await?;
    let connect = |tenant: &'static str| {
        query_scalar::<_, Uuid>(
            "INSERT INTO mcp_oauth_connection (application_id, server_id, tenant_id, actor_id, issuer,
                    resource, client_generation, status, token_generation, key_id, sealed_access_token)
             VALUES ($1, $2, $3, 'actor', 'https://auth.example.com', 'https://mcp.example.com/mcp',
                     1, 'active', 1, 'k1', 'v1.sealed')
             RETURNING id",
        )
        .bind(fixture.id.0)
        .bind(oauth_server)
        .bind(tenant)
        .fetch_one(&fixture.pool)
    };
    let foreign = connect("other").await?;
    let own = connect("mine").await?;
    let attach = |connection: Uuid| {
        query(
            "INSERT INTO run_mcp_server (application_id, run_id, server_id, position, auth_mode,
                    tool_policy, connection_id)
             VALUES ($1, $2, $3, 1, 'oauth_connection', '{\"mode\":\"all\"}', $4)",
        )
        .bind(fixture.id.0)
        .bind(run)
        .bind(oauth_server)
        .bind(connection)
        .execute(&fixture.pool)
    };
    assert!(attach(foreign).await.is_err());
    query("UPDATE mcp_oauth_connection SET status = 'reauthorization_required' WHERE id = $1")
        .bind(own)
        .execute(&fixture.pool)
        .await?;
    assert!(
        attach(own).await.is_err(),
        "an inactive connection must not attach"
    );
    query(
        "UPDATE mcp_oauth_connection SET status = 'active', token_generation = 2, key_id = 'k1',
                sealed_access_token = 'v1.sealed' WHERE id = $1",
    )
    .bind(own)
    .execute(&fixture.pool)
    .await?;
    attach(own).await?;
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Exercise scoping, write-only reads and mode removal on one server"
)]
async fn secret_headers_round_trip_application_scoping_write_only_and_mode_removal() -> TestResult {
    use patina_store::gateway::external::{
        LiveCredential, SecretHeadersRemoval, SecretHeadersWrite,
    };
    use patina_tools::mcp::{HeaderValidationError, SecretHeader};

    let fixture = Fixture::new(4, None).await?;
    let other = Fixture::new(4, None).await?;

    // Rejects auth modes that need prior configuration at creation time.
    for (mode, expect_oauth) in [
        (McpAuthMode::OauthConnection, true),
        (McpAuthMode::ApplicationSecret, false),
    ] {
        let outcome = external::create_server(
            &fixture.pool,
            fixture.id,
            NewExternalServer {
                name: "badmode".to_owned(),
                url: "https://mcp.example.com/mcp".to_owned(),
                enabled: None,
                auth_modes: Some(vec![mode]),
                tool_ceiling: None,
                max_concurrent_calls: None,
                allow_writes: None,
            },
        )
        .await?;
        if expect_oauth {
            assert!(matches!(outcome, ServerWrite::AuthModeRequiresOAuth));
        } else {
            assert!(matches!(
                outcome,
                ServerWrite::AuthModeRequiresSecretHeaders
            ));
        }
    }

    let ServerWrite::Saved(created) = external::create_server(
        &fixture.pool,
        fixture.id,
        NewExternalServer {
            name: "docs".to_owned(),
            url: "https://mcp.example.com/mcp".to_owned(),
            enabled: None,
            auth_modes: Some(vec![McpAuthMode::None]),
            tool_ceiling: None,
            max_concurrent_calls: None,
            allow_writes: None,
        },
    )
    .await?
    else {
        return Err("expected server creation with none mode".into());
    };
    assert_eq!(created.auth_modes, vec!["none"]);
    assert!(!created.secret_headers_configured);
    assert!(created.secret_header_names.is_empty());

    let secret_headers = vec![
        SecretHeader {
            name: "X-API-Key".to_owned(),
            value: Zeroizing::new("secret-api-value-123".to_owned()),
        },
        SecretHeader {
            name: "Authorization".to_owned(),
            value: Zeroizing::new("Bearer shared-bearer-456".to_owned()),
        },
    ];

    // Another application cannot write or delete this server's secret headers.
    assert!(matches!(
        external::put_secret_headers(&other.pool, other.id, created.id, &secret_headers).await?,
        SecretHeadersWrite::NotFound
    ));
    assert_eq!(
        external::delete_secret_headers(&other.pool, other.id, created.id).await?,
        SecretHeadersRemoval::NotFound
    );

    // Refused header name is rejected by the store.
    assert!(matches!(
        external::put_secret_headers(
            &fixture.pool,
            fixture.id,
            created.id,
            &[SecretHeader {
                name: "Host".to_owned(),
                value: Zeroizing::new("evil.example".to_owned()),
            }]
        )
        .await?,
        SecretHeadersWrite::Invalid(HeaderValidationError::RefusedName)
    ));

    // Store seals headers, returns only names (write-only), and enables application_secret.
    let SecretHeadersWrite::Saved(status) =
        external::put_secret_headers(&fixture.pool, fixture.id, created.id, &secret_headers)
            .await?
    else {
        return Err("expected secret headers to save".into());
    };
    assert!(status.configured);
    assert_eq!(status.header_names, vec!["Authorization", "X-API-Key"]);

    // Readback exposes names and configured flag only; raw values never appear in ExternalServer JSON.
    let read = external::get_server(&fixture.pool, fixture.id, created.id)
        .await?
        .ok_or("server must exist")?;
    assert!(read.secret_headers_configured);
    assert_eq!(read.secret_header_names, vec!["Authorization", "X-API-Key"]);
    assert!(read.auth_modes.contains(&"application_secret".to_owned()));
    let serialized = serde_json::to_string(&read)?;
    assert!(!serialized.contains("secret-api-value-123"));
    assert!(!serialized.contains("shared-bearer-456"));

    // Run admission and live_servers round-trip for application_secret and none modes.
    let session = fixture.session("tenant-a").await?;
    let secret_sel = McpServerSelection {
        server_id: created.id,
        auth_mode: McpAuthMode::ApplicationSecret,
        bearer: None,
        connection_id: None,
        tools: McpToolSelection::All,
        resources: Vec::new(),
        prompt: None,
    };
    assert!(matches!(
        submit(&fixture, session, "run-secret", &[secret_sel]).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let fence = claim(&fixture).await?;
    let live = external::live_servers(&fixture.pool, fence, Some(created.id)).await?;
    assert_eq!(live.len(), 1);
    assert!(live[0].connected);
    match &live[0].credential {
        LiveCredential::SecretHeaders { headers, .. } => {
            assert_eq!(headers.len(), 2);
            assert_eq!(headers[0].name, "Authorization");
            assert_eq!(headers[0].value.as_str(), "Bearer shared-bearer-456");
            assert_eq!(headers[1].name, "X-API-Key");
            assert_eq!(headers[1].value.as_str(), "secret-api-value-123");
        }
        _ => return Err("expected LiveCredential::SecretHeaders".into()),
    }
    assert_eq!(
        finish_run(&fixture.pool, fence, Finished::Cancelled).await?,
        FinishState::Finished
    );

    let none_sel = McpServerSelection {
        server_id: created.id,
        auth_mode: McpAuthMode::None,
        bearer: None,
        connection_id: None,
        tools: McpToolSelection::All,
        resources: Vec::new(),
        prompt: None,
    };
    assert!(matches!(
        submit(&fixture, session, "run-none", &[none_sel]).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let fence = claim(&fixture).await?;
    let live = external::live_servers(&fixture.pool, fence, Some(created.id)).await?;
    assert_eq!(live.len(), 1);
    assert!(live[0].connected);
    assert!(matches!(live[0].credential, LiveCredential::None));

    // If application_secret is the only mode, delete_secret_headers refuses with OnlyMode.
    let ServerWrite::Saved(_) = external::patch_server(
        &fixture.pool,
        fixture.id,
        created.id,
        PatchExternalServer {
            auth_modes: Some(vec![McpAuthMode::ApplicationSecret]),
            ..PatchExternalServer::default()
        },
    )
    .await?
    else {
        return Err("expected patch to application_secret only".into());
    };
    assert_eq!(
        external::delete_secret_headers(&fixture.pool, fixture.id, created.id).await?,
        SecretHeadersRemoval::OnlyMode
    );

    let live = external::live_servers(&fixture.pool, fence, Some(created.id)).await?;
    assert!(
        !live[0].connected,
        "removing none revokes the run's selection"
    );

    // Removing application_secret via PATCH deletes the stored headers.
    let ServerWrite::Saved(patched) = external::patch_server(
        &fixture.pool,
        fixture.id,
        created.id,
        PatchExternalServer {
            auth_modes: Some(vec![McpAuthMode::None]),
            ..PatchExternalServer::default()
        },
    )
    .await?
    else {
        return Err("expected patch removing application_secret".into());
    };
    assert!(!patched.secret_headers_configured);
    assert!(patched.secret_header_names.is_empty());
    let remaining_rows: i64 = query_scalar(
        "SELECT count(*) FROM mcp_server_secret_header WHERE application_id = $1 AND server_id = $2",
    )
    .bind(fixture.id.0)
    .bind(created.id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(remaining_rows, 0);

    // Re-enabling application_secret without stored headers is refused.
    assert!(matches!(
        external::patch_server(
            &fixture.pool,
            fixture.id,
            created.id,
            PatchExternalServer {
                auth_modes: Some(vec![McpAuthMode::ApplicationSecret]),
                ..PatchExternalServer::default()
            },
        )
        .await?,
        ServerWrite::AuthModeRequiresSecretHeaders
    ));

    Ok(())
}
