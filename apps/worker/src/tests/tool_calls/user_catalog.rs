use super::*;
use crate::gateway::{GatewayTools, Gateways, RunTools};
use crate::tests::subscription::{Server, response};
use hyper::StatusCode;
use patina_contracts::v1::{AnswerRunInputRequest, RotateGatewayGrant};
use patina_store::{gateway, runs::RequestedTools};
use patina_tools::mcp::user_catalog::CatalogCache;
use sha2::{Digest, Sha256};
use std::fmt::Write;

const OFFER: &str = "c70ace6dc00e681ea9228fb954fdbbf2af0740ff627f7a9362ce5aa3309f6419";
const READ: &str = "08bfd7525b4d8fc9f3f303bccf430f2960bc73889c05507a32b56dcca216968c";
const WRITE: &str = "99a11f37b311197ffd58b7d7583f7b19a152a9531a7f1da41442a4366f584354";

#[derive(Default)]
struct Script {
    offer: Option<&'static str>,
    listed: usize,
    changed: bool,
    expired: bool,
    ambiguous: bool,
    calls: Vec<(Value, Option<Value>)>,
}

impl Script {
    fn list(&mut self, meta: &Value) -> Value {
        assert_eq!(meta["scope"]["actorId"], "actor");
        assert_eq!(meta["scope"]["tenantId"], "tenant");
        let digest = self.offer.unwrap_or(OFFER);
        if meta["confirmOnly"] == true {
            let digest = if self.changed { READ } else { digest };
            return json!({"tools":[],"_meta":{"patina/gateway":{"confirmed":true,"catalogDigest":digest}}});
        }
        self.listed += 1;
        let offered = [
            ("records.get", "read-sentinel", "read"),
            ("records.secret", "deny-sentinel", "read"),
            ("records.set", "write-sentinel", "write"),
        ];
        let tools = offered.map(|(name,description,effect)| {
            json!({
                "name":name,"description":description,"inputSchema":{"type":"object","additionalProperties":false},
                "_meta":{"patina/gateway":{"sourceId":"records","connectionId":"one","authorizationRevision":"v1","effect":effect}}
            })
        });
        let tools: Vec<_> = tools
            .into_iter()
            .filter(|t| self.offer.is_none() || t["name"] == "records.get")
            .collect();
        json!({"tools":tools,"_meta":{"patina/gateway":{"catalogDigest":digest}}})
    }
}

async fn server(state: Arc<Mutex<Script>>) -> TestResult<Server> {
    Ok(Server::serve(
        gateway_listener().await?,
        move |req, body| {
            let state = state.clone();
            async move {
                let mut script = state.lock().unwrap();
                if script.expired {
                    return response(StatusCode::UNAUTHORIZED, "application/json", "");
                }
                let message: Value = serde_json::from_slice(&body).unwrap();
                let params = &message["params"];
                let result = match message["method"].as_str() {
                    Some("initialize") => {
                        json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"fixture","version":"1"}})
                    }
                    Some("notifications/initialized") => {
                        return response(StatusCode::ACCEPTED, "application/json", "");
                    }
                    Some("tools/list") => script.list(&params["_meta"]["patina/gateway"]),
                    Some("tools/call") => {
                        assert!(req.headers().contains_key("x-patina-signature"));
                        let signed = req.headers().get("x-patina-call").map(|header| {
                            let payload = header.to_str().unwrap().split('.').nth(1).unwrap();
                            serde_json::from_slice(
                                &base64::engine::general_purpose::URL_SAFE_NO_PAD
                                    .decode(payload)
                                    .unwrap(),
                            )
                            .unwrap()
                        });
                        script.calls.push((params.clone(), signed));
                        json!({"content":[{"type":"text","text":if script.ambiguous {ECHO_TOKEN} else {"record found"}}]})
                    }
                    _ => return response(StatusCode::METHOD_NOT_ALLOWED, "application/json", ""),
                };
                response(
                    StatusCode::OK,
                    "application/json",
                    json!({"jsonrpc":"2.0","id":message["id"],"result":result}).to_string(),
                )
            }
        },
    ))
}

pub(crate) struct Case {
    pub(crate) f: Fixture,
    _server: Server,
    script: Arc<Mutex<Script>>,
    pub(crate) claim: ClaimedRun,
    generation: i64,
}

impl Case {
    pub(crate) async fn new(forward: bool) -> TestResult<Self> {
        Self::with_offer(forward, None).await
    }

    async fn with_offer(forward: bool, offer: Option<&'static str>) -> TestResult<Self> {
        let f = Fixture::new(None).await?;
        let script = Arc::new(Mutex::new(Script {
            offer,
            ..Default::default()
        }));
        let server = server(script.clone()).await?;
        let policy = configure_gateway(&f, &format!("{}/mcp", server.base)).await?;
        let generation:i64=query_scalar("UPDATE application SET max_web_search='off',gateway_registration_generation=gateway_registration_generation+1 WHERE id=$1 RETURNING gateway_registration_generation")
            .bind(f.app.0).fetch_one(&f.pool).await?;
        query("UPDATE mcp_server_policy SET registration_generation=$2,user_catalog_rules=$3 WHERE application_id=$1")
            .bind(f.app.0).bind(generation).bind(json!({"read":[{"prefix":"records."}],"deny":[{"exact":"records.secret"}],"write":[{"exact":"records.set"}]}))
            .execute(&f.pool).await?;
        query("UPDATE profile_revision SET settings=settings||$2 WHERE profile_id=$1")
            .bind(&f.profile.0)
            .bind(json!({"delegate":true,"callModels":["scripted"]}))
            .execute(&f.pool)
            .await?;
        let session = f.session_with_policy(forward.then_some(&policy)).await?;
        Self::admit(&f, session, "catalog", offer.unwrap_or(OFFER)).await?;
        let claim = f.claim().await?;
        Ok(Self {
            f,
            _server: server,
            script,
            claim,
            generation,
        })
    }

    async fn admit(f: &Fixture, session: SessionId, key: &str, digest: &str) -> TestResult {
        let grant = serde_json::from_value(
            json!({"mode":"fenced-v1","token":ECHO_TOKEN,"productFence":1,"grantGeneration":1,"catalogDigest":digest}),
        )?;
        let submit = |listed| {
            f.submit_with_tools(
                session,
                60_000,
                key,
                "run",
                patina_store::runs::RunOptions::default(),
                RequestedTools {
                    gateway: Some(&grant),
                    listed,
                    ..Default::default()
                },
            )
        };
        let AcceptRunOutcome::CatalogRequired(pending) = submit(None).await? else {
            return Err("expected discovery".into());
        };
        let listed = pending.list(&CatalogCache::default(), &grant).await?;
        assert!(matches!(
            submit(Some(&listed)).await?,
            AcceptRunOutcome::Accepted(_)
        ));
        Ok(())
    }

    pub(crate) fn reference(&self, write: bool) -> String {
        let (name, effect, digest) = if write {
            ("records.set", "write", WRITE)
        } else {
            ("records.get", "read", READ)
        };
        let identity = format!(
            r#"["{}",{},"tenant","actor","records","one","v1","{name}","{effect}","{digest}"]"#,
            self.f.app.0, self.generation
        );
        let mut reference = String::new();
        for byte in Sha256::digest(identity) {
            write!(&mut reference, "{byte:02x}").unwrap();
        }
        reference
    }

    pub(crate) async fn prepare(&self, claim: &ClaimedRun) -> TestResult<GatewayTools<'_>> {
        Gateways::default()
            .prepare(&self.f.pool, claim.fence, None)
            .await
            .map_err(|_| "gateway unavailable")?
            .ok_or_else(|| "missing gateway".into())
    }

    async fn run(
        &self,
        claim: &ClaimedRun,
        gateway: &GatewayTools<'_>,
        provider: &ProviderScript,
    ) -> TestResult {
        let catalog = gateway
            .catalog()
            .map_err(|_| "catalog")?
            .with_discovery(true)?;
        let tools = RunTools {
            gateway: Some(gateway),
            reporting: None,
            workspace: None,
            external: None,
            platform: None,
            skills: None,
            delivery: None,
        };
        self.f
            .worker()
            .supervise(claim, &CancellationToken::new(), |agent| {
                let (catalog, tools) = (&catalog, &tools);
                async move {
                    agent
                        .execute_with_tools(ModelSource::ApiKey(provider), catalog, tools)
                        .await
                }
            })
            .await;
        Ok(())
    }

    async fn call(&self, write: bool) -> TestResult<ProviderScript> {
        let gateway = self.prepare(&self.claim).await?;
        let provider = ProviderScript::new(
            &Catalog::default().with_discovery(true)?,
            [
                Ok(turn(&[("find", "search_tools", json!({}))])),
                Ok(turn(&[(
                    "operation",
                    "call_tool",
                    json!({"ref":self.reference(write),"arguments_json":"{}"}),
                )])),
                Ok(Message::assistant().with_text("done")),
            ],
        );
        self.run(&self.claim, &gateway, &provider).await?;
        Ok(provider)
    }

    pub(crate) fn check_call(&self, write: bool) {
        let script = self.script.lock().unwrap();
        assert_eq!(script.listed, 1);
        let [(params, claims)] = script.calls.as_slice() else {
            panic!("expected exactly one dispatch")
        };
        assert_eq!(
            params["name"],
            if write { "records.set" } else { "records.get" }
        );
        let metadata = &params["_meta"]["patina/gateway"];
        assert_eq!(metadata["sourceId"], "records");
        assert_eq!(metadata["connectionId"], "one");
        assert_eq!(metadata["authorizationRevision"], "v1");
        assert_eq!(metadata["catalogDigest"], OFFER);
        assert_eq!(
            metadata["definitionDigest"],
            if write { WRITE } else { READ }
        );
        assert_eq!(metadata["effect"], if write { "write" } else { "read" });
        assert_eq!(metadata["actorId"], "actor");
        assert_eq!(metadata["sessionId"], self.claim.session_id.0.to_string());
        assert_eq!(claims.is_some(), write);
        if let Some(claims) = claims {
            assert_eq!(claims["metadata"], *metadata);
            assert_eq!(claims["tool"], "records.set");
        }
    }
}

#[tokio::test]
async fn read_discloses_only_eligible_definitions_and_leaves_no_metadata_in_events_or_checkpoints()
-> TestResult {
    let case = Case::new(false).await?;
    let provider = case.call(false).await?;
    case.check_call(false);
    let page: Value = serde_json::from_str(&provider.responses.lock().unwrap()[0][0].2)?;
    assert_eq!(page["tools"].as_array().unwrap().len(), 2);
    assert_eq!(page["tools"][0]["ref"], case.reference(false));
    assert_eq!(page["tools"][0]["description"], "read-sentinel");
    assert_eq!(page["tools"][1]["ref"], case.reference(true));
    assert_eq!(page["next_cursor"], Value::Null);
    let id = case.claim.fence.run_id;
    let events = case.f.events(id).await?;
    let payloads:Vec<String>=query_scalar("SELECT payload::text FROM run_step WHERE application_id=$1 AND run_id=$2 UNION ALL SELECT item::text FROM session_history_item WHERE application_id=$1 AND run_id=$2")
        .bind(case.f.app.0).bind(id.0).fetch_all(&case.f.pool).await?;
    assert!(!payloads.is_empty());
    let stored = format!("{events:?}{payloads:?}");
    assert!(!stored.contains("records.") && !stored.contains("-sentinel"));
    let prompts = provider.prompts.lock().unwrap();
    assert_eq!(prompts.len(), 3);
    assert!(
        prompts
            .windows(2)
            .all(|p| p[1].wire.starts_with(&p[0].wire))
    );
    Ok(())
}

#[tokio::test]
async fn forwarded_write_reopens_the_same_pin_on_a_new_worker_and_sends_once() -> TestResult {
    let case = Case::new(true).await?;
    let provider = case.call(true).await?;
    let id = case.claim.fence.run_id;
    assert!(case.script.lock().unwrap().calls.is_empty());
    let op:String=query_scalar("SELECT tool_name FROM gateway_operation WHERE application_id=$1 AND run_id=$2 AND state='pending'").bind(case.f.app.0).bind(id.0).fetch_one(&case.f.pool).await?;
    assert_eq!(op, case.reference(true));
    answer_write(&case.f, id, AnswerRunInputRequest::Approve).await?;
    let resumed = case.f.claim().await?;
    assert!(resumed.resumed && resumed.fence.fence > case.claim.fence.fence);
    let gateway = case.prepare(&resumed).await?;
    case.run(&resumed, &gateway, &provider).await?;
    case.check_call(true);
    assert_eq!(case.f.snapshot(id).await?.status, "succeeded");
    Ok(())
}

#[tokio::test]
async fn waiting_grant_rotation_revokes_pending_consent_and_rejects_stale_cas() -> TestResult {
    let case = Case::new(true).await?;
    case.call(true).await?;
    let f = &case.f;
    let run = case.claim.fence.run_id;
    let version = gateway::grant_authority(&f.pool, f.scope(), run)
        .await?
        .ok_or("missing waiting grant")?
        .version();
    let update = RotateGatewayGrant {
        expected: version,
        product_fence: 2,
        token: Uuid::now_v7().to_string(),
    };
    assert!(matches!(
        gateway::rotate_grant(&f.pool, f.scope(), run, &update).await?,
        gateway::RotateOutcome::Rotated(_)
    ));
    assert!(matches!(
        gateway::rotate_grant(&f.pool, f.scope(), run, &update).await?,
        gateway::RotateOutcome::Conflict
    ));
    let input = query_scalar(
        "SELECT id FROM run_input WHERE application_id=$1 AND run_id=$2 AND state='open'",
    )
    .bind(f.app.0)
    .bind(run.0)
    .fetch_one(&f.pool)
    .await?;
    assert!(matches!(
        patina_store::run_inputs::answer(
            &f.pool,
            f.scope(),
            run,
            input,
            &AnswerRunInputRequest::Approve
        )
        .await?,
        patina_store::run_inputs::Decided::Closed
    ));
    assert!(case.script.lock().unwrap().calls.is_empty());
    Ok(())
}

#[tokio::test]
async fn gateway_owned_ambiguous_write_never_requeues_or_resends() -> TestResult {
    let case = Case::new(false).await?;
    case.script.lock().unwrap().ambiguous = true;
    case.call(true).await?;
    let f = &case.f;
    assert_eq!(
        f.snapshot(case.claim.fence.run_id).await?.status,
        "needs_attention"
    );
    assert_eq!(recover_expired_runs(&f.pool, Some(f.app)).await?, 0);
    case.check_call(true);
    Ok(())
}

#[tokio::test]
async fn policy_revocation_before_search_hides_denied_tools_and_never_grants_new_rights()
-> TestResult {
    let case = Case::new(false).await?;
    let gateway = case.prepare(&case.claim).await?;
    query("UPDATE mcp_server_policy SET user_catalog_rules=$2 WHERE application_id=$1")
        .bind(case.f.app.0)
        .bind(json!({"read":[{"prefix":"records."}]}))
        .execute(&case.f.pool)
        .await?;
    let provider = ProviderScript::new(
        &Catalog::default().with_discovery(true)?,
        [
            Ok(turn(&[("find", "search_tools", json!({"limit":1}))])),
            Ok(turn(&[
                (
                    "stale",
                    "call_tool",
                    json!({"ref":case.reference(true),"arguments_json":"{}"}),
                ),
                (
                    "bad",
                    "call_tool",
                    json!({"ref":case.reference(false),"arguments_json":"{\"bad\":true}"}),
                ),
            ])),
            Ok(Message::assistant().with_text("done")),
        ],
    );
    case.run(&case.claim, &gateway, &provider).await?;
    let responses = provider.responses.lock().unwrap();
    let page: Value = serde_json::from_str(&responses[0][0].2)?;
    assert_eq!(page["tools"][0]["name"], "records.get");
    assert_eq!(page["next_cursor"], Value::Null);
    assert!(responses[1][0].2.contains("Tool unavailable"));
    assert!(responses[1][1].2.contains("Invalid tool input"));
    assert!(case.script.lock().unwrap().calls.is_empty());
    Ok(())
}

#[tokio::test]
async fn expired_grant_and_changed_digest_after_approval_prevent_resume_without_relisting()
-> TestResult {
    let case = Case::new(true).await?;
    case.call(true).await?;
    answer_write(
        &case.f,
        case.claim.fence.run_id,
        AnswerRunInputRequest::Approve,
    )
    .await?;
    let resumed = case.f.claim().await?;
    case.script.lock().unwrap().expired = true;
    assert!(case.prepare(&resumed).await.is_err());
    case.script.lock().unwrap().expired = false;
    case.script.lock().unwrap().changed = true;
    assert!(
        matches!(Gateways::default().prepare(&case.f.pool,resumed.fence,None).await,Err(RunError::Failed(failure)) if matches!(failure.code,patina_contracts::v1::FailureCode::ToolContractChanged))
    );
    let script = case.script.lock().unwrap();
    assert!(script.calls.is_empty());
    assert_eq!(script.listed, 1);
    Ok(())
}

#[tokio::test]
async fn recovery_rejects_a_missing_pin_instead_of_discovering_static_tools() -> TestResult {
    let case = Case::new(false).await?;
    let f = &case.f;
    let run = case.claim.fence;
    let _gateway = case.prepare(&case.claim).await?;
    patina_store::execution::release_for_recovery(&f.pool, run).await?;
    assert_eq!(recover_expired_runs(&f.pool, Some(f.app)).await?, 1);
    let retry = f.claim().await?;
    assert!(retry.fence.fence > run.fence);
    let gateway = case.prepare(&retry).await?;
    let catalog = gateway.catalog().map_err(|_| "catalog")?;
    assert!(
        catalog
            .deferred()
            .any(|(_, target)| target.reference == case.reference(false))
    );
    query("DELETE FROM run_user_gateway_catalog WHERE application_id=$1 AND run_id=$2 AND tenant_id='tenant' AND actor_id='actor'")
        .bind(f.app.0).bind(run.run_id.0).execute(&f.pool).await?;
    assert!(case.prepare(&retry).await.is_err());
    assert_eq!(case.script.lock().unwrap().listed, 1);
    Ok(())
}

#[tokio::test]
async fn adding_a_write_on_followup_preserves_read_reference_internal_name_and_provider_prefix()
-> TestResult {
    let case = Case::with_offer(false, Some(READ)).await?;
    let reference = case.reference(false);
    let name = format!("mcp_user_{}", &reference[..54]);
    let before = case.call(false).await?;
    let events = case.f.events(case.claim.fence.run_id).await?;
    assert!(
        events
            .iter()
            .any(|(_, kind, v)| kind == "tool.requested" && v["name"] == name)
    );
    case.script.lock().unwrap().offer = None;
    Case::admit(&case.f, case.claim.session_id, "followup", OFFER).await?;
    let next = case.f.claim().await?;
    let gateway = case.prepare(&next).await?;
    let catalog = gateway.catalog().map_err(|_| "catalog")?;
    assert_eq!(
        catalog.get(&name).unwrap().remote().unwrap().reference,
        reference
    );
    assert!(
        catalog
            .deferred()
            .any(|(_, t)| t.reference == case.reference(true))
    );
    let after = ProviderScript::new(
        &Catalog::default().with_discovery(true)?,
        [Ok(Message::assistant().with_text("done"))],
    );
    case.run(&next, &gateway, &after).await?;
    let before = before.prompts.lock().unwrap();
    let after = after.prompts.lock().unwrap();
    assert_eq!(before.len(), 3);
    assert!(after[0].wire.starts_with(&before[2].wire));
    assert!(!String::from_utf8_lossy(&after[0].wire).contains("write-sentinel"));
    Ok(())
}

#[tokio::test]
async fn changed_catalog_while_waiting_closes_the_approval_without_dispatch() -> TestResult {
    let case = Case::new(true).await?;
    case.call(true).await?;
    let run = case.claim.fence.run_id;
    let f = &case.f;
    let input = query_scalar(
        "SELECT id FROM run_input WHERE application_id=$1 AND run_id=$2 AND state='open'",
    )
    .bind(f.app.0)
    .bind(run.0)
    .fetch_one(&f.pool)
    .await?;
    case.script.lock().unwrap().changed = true;
    assert!(matches!(
        patina_store::run_inputs::answer(
            &f.pool,
            f.scope(),
            run,
            input,
            &AnswerRunInputRequest::Approve
        )
        .await?,
        patina_store::run_inputs::Decided::Closed
    ));
    assert!(case.script.lock().unwrap().calls.is_empty());
    Ok(())
}

#[tokio::test]
async fn revoked_after_resolution_stops_both_effects_before_tools_call() -> TestResult {
    let case = Case::new(false).await?;
    let gateway = case.prepare(&case.claim).await?;
    let catalog = gateway.catalog().map_err(|_| "catalog")?;
    case.script.lock().unwrap().changed = true;
    let tools = RunTools {
        gateway: Some(&gateway),
        reporting: None,
        workspace: None,
        external: None,
        platform: None,
        skills: None,
        delivery: None,
    };
    let cancel = CancellationToken::new();
    for (definition, _) in catalog.deferred() {
        let context = DispatchContext::new(&cancel).with_tool_call_id(Uuid::now_v7());
        let result = tools
            .dispatch(definition.name(), &json!({}), &context)
            .await;
        assert!(
            matches!(result,DispatchOutcome::RejectedWithMessage(message) if message=="The gateway catalog changed.")
        );
        assert!(!context.was_sent());
    }
    assert_eq!(catalog.deferred().count(), 2);
    assert!(case.script.lock().unwrap().calls.is_empty());
    Ok(())
}
