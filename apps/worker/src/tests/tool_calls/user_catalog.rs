// file-length-exemption: User catalog tests use one scripted listing server to change permissions between discovery and dispatch.
use super::*;
use crate::gateway::{GatewayTools, Gateways, RunTools};
use crate::tests::subscription::{Server, response};
use hyper::StatusCode;
use patina_contracts::v1::{AnswerRunInputRequest, RotateGatewayGrant};
use patina_store::{gateway, runs::RequestedTools};
use patina_tools::mcp::user_catalog::CatalogCache;
use sha2::{Digest, Sha256};
use std::fmt::Write;

const OTHER: &str = "8f30ef543db6210b2c246e0ab16538057a489100630a9304649183fc51e80ce7";
const OFFER: &str = "ae9c1f0eccd9a8d129447bb468e56f5edee94e7dee9bd8eab323e5da1ae16b44";
const READ: &str = "08bfd7525b4d8fc9f3f303bccf430f2960bc73889c05507a32b56dcca216968c";
const WRITE: &str = "f4e17adb56f0d0500ba9c1a062b1655fda97d841c01700d9bda95a5829da30b0";

const REVISED_READ: &str = "eb9592dbb5df276f048a54ccff1c40ccb1c82ab07d9b092400588497eca86d0e";
const REVISED_WRITE: &str = "c917bc7878505860b9d494589372f7db6511a17f1f0ca6ad5f47997f8986017c";
const EMPTY: &str = "da23bd47c0d14802ad66f6fe88e63dd5f37e34c7e448f8cf0f3c6ae543bb6ba7";

#[derive(Default)]
struct Script {
    offer: Option<&'static str>,
    listed: usize,
    rate_limited: usize,
    after_call: Option<&'static str>,
    confirmations: usize,
    races: usize,
    expired: bool,
    ambiguous: bool,
    calls: Vec<(Value, Option<Value>)>,
}

impl Script {
    fn list(&mut self, meta: &Value) -> Value {
        if meta["scope"]["actorId"] == "other" {
            let tools = ["records.get","records.other"].map(|name|json!({
                "name":name,"description":"other reader","inputSchema":{"type":"object","additionalProperties":false},
                "_meta":{"patina/gateway":{"sourceId":"records","connectionId":"two","authorizationRevision":"v1","effect":"read"}}
            }));
            let confirm = meta["confirmOnly"] == true;
            return json!({"tools":if confirm {json!([])} else {json!(tools)},
                "_meta":{"patina/gateway":{"confirmed":confirm,"catalogDigest":OTHER}}});
        }
        assert_eq!(meta["scope"]["actorId"], "actor");
        assert_eq!(meta["scope"]["tenantId"], "tenant");
        let digest = self.offer.unwrap_or(OFFER);
        if meta["confirmOnly"] == true {
            self.confirmations += 1;
            return json!({"tools":[],"_meta":{"patina/gateway":{"confirmed":true,"catalogDigest":digest}}});
        }
        self.listed += 1;
        let digest = if self.races > 0 {
            self.races -= 1;
            OFFER
        } else {
            digest
        };
        let offered = [
            ("records.get", "read-sentinel", "read"),
            ("records.secret", "deny-sentinel", "read"),
            ("records.set-private-731", "write-sentinel", "write"),
        ];
        let tools = offered.map(|(name,description,effect)| {
            let mut schema=json!({"type":"object","additionalProperties":false});
            if effect=="write" {
                schema["title"]=json!("schema-sentinel-731");
                schema["properties"]=json!({"note":{"type":"string"},"values":{"type":"array","items":{"type":"integer"}}});
            }
            let revision = match (digest, effect) {
                (REVISED_READ, "read") if name == "records.get" => "v2",
                (REVISED_WRITE, "write") => "v2",
                _ => "v1",
            };
            json!({
                "name":name,"description":description,"inputSchema":schema,
                "_meta":{"patina/gateway":{"sourceId":"records","connectionId":"one","authorizationRevision":revision,"effect":effect}}
            })
        });
        let tools: Vec<_> = tools
            .into_iter()
            .filter(|t| match digest {
                READ => t["name"] == "records.get",
                WRITE => t["name"] == "records.set-private-731",
                EMPTY => false,
                _ => true,
            })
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
                    Some("tools/list") if script.rate_limited > 0 => {
                        script.rate_limited -= 1;
                        let mut reply =
                            response(StatusCode::TOO_MANY_REQUESTS, "application/json", "");
                        reply
                            .headers_mut()
                            .insert("retry-after", "120".parse().unwrap());
                        return reply;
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
                        if let Some(next) = script.after_call.take() {
                            script.offer = Some(next);
                        }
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
            .bind(f.app.0).bind(generation).bind(json!({"read":[{"prefix":"records."}],"deny":[{"exact":"records.secret"}],"write":[{"exact":"records.set-private-731"}]}))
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
            ("records.set-private-731", "write", WRITE)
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
        provider: &dyn Provider,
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
                    json!({"ref":self.reference(write),"arguments_json":if write {r#"{"note":"argument-sentinel-731"}"#} else {"{}"}}),
                )])),
                Ok(Message::assistant().with_text("done")),
            ],
        );
        self.run(&self.claim, &gateway, &provider).await?;
        Ok(provider)
    }

    pub(crate) fn check_call(&self, write: bool) {
        self.check_current_call(write, OFFER, 1);
    }

    fn check_current_call(&self, write: bool, digest: &str, listings: usize) {
        let script = self.script.lock().unwrap();
        assert_eq!(script.listed, listings);
        let [(params, claims)] = script.calls.as_slice() else {
            panic!("expected exactly one dispatch")
        };
        assert_eq!(
            params["name"],
            if write {
                "records.set-private-731"
            } else {
                "records.get"
            }
        );
        let metadata = &params["_meta"]["patina/gateway"];
        assert_eq!(metadata["sourceId"], "records");
        assert_eq!(metadata["connectionId"], "one");
        assert_eq!(metadata["authorizationRevision"], "v1");
        assert_eq!(metadata["catalogDigest"], digest);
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
            assert_eq!(claims["tool"], "records.set-private-731");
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
async fn adding_a_tool_keeps_the_prompt_prefix_and_only_the_pinned_read_can_run() -> TestResult {
    let case = Case::with_offer(false, Some(READ)).await?;
    let gateway = case.prepare(&case.claim).await?;
    {
        let mut script = case.script.lock().unwrap();
        assert_eq!((script.confirmations, script.listed), (1, 1));
        script.after_call = Some(OFFER);
    }
    let read = json!({"ref":case.reference(false),"arguments_json":"{}"});
    let provider = ProviderScript::new(
        &Catalog::default().with_discovery(true)?,
        [
            Ok(turn(&[("find", "search_tools", json!({}))])),
            Ok(turn(&[("first", "call_tool", read.clone())])),
            Ok(turn(&[("again", "search_tools", json!({}))])),
            Ok(turn(&[
                (
                    "new",
                    "call_tool",
                    json!({"ref":case.reference(true),"arguments_json":"{}"}),
                ),
                ("second", "call_tool", read),
            ])),
            Ok(Message::assistant().with_text("done")),
        ],
    );
    case.run(&case.claim, &gateway, &provider).await?;
    assert_eq!(
        case.f.snapshot(case.claim.fence.run_id).await?.status,
        "succeeded"
    );
    let responses = provider.responses.lock().unwrap();
    let page: Value = serde_json::from_str(&responses[0][0].2)?;
    assert_eq!(page["tools"].as_array().unwrap().len(), 1);
    assert_eq!(page["tools"][0]["ref"], case.reference(false));
    assert_eq!(responses[0][0].2, responses[2][0].2);
    assert_eq!(responses[3][0].2, crate::agent::UNAVAILABLE);
    let prompts = provider.prompts.lock().unwrap();
    assert_eq!(prompts.len(), 5);
    for pair in prompts.windows(2) {
        assert!(pair[1].wire.starts_with(&pair[0].wire));
        assert!(pair[1].messages.starts_with(&pair[0].messages));
    }
    let script = case.script.lock().unwrap();
    assert_eq!(script.calls.len(), 2);
    for ((params, signed), digest) in script.calls.iter().zip([READ, OFFER]) {
        assert_eq!(params["name"], "records.get");
        assert_eq!(params["arguments"], json!({}));
        assert!(signed.is_none());
        let metadata = &params["_meta"]["patina/gateway"];
        assert_eq!(metadata["catalogDigest"], digest);
        assert_eq!(metadata["definitionDigest"], READ);
    }
    assert_eq!(script.listed, 3);
    Ok(())
}

#[tokio::test]
async fn removing_or_revising_a_read_redacts_replay_and_keeps_the_pinned_write() -> TestResult {
    for digest in [WRITE, REVISED_READ] {
        let case = Case::new(false).await?;
        let gateway = case.prepare(&case.claim).await?;
        case.script.lock().unwrap().after_call = Some(digest);
        let read = json!({"ref":case.reference(false),"arguments_json":"{}"});
        let provider = ProviderScript::new(
            &Catalog::default().with_discovery(true)?,
            [
                Ok(turn(&[("find", "search_tools", json!({}))])),
                Ok(turn(&[("first", "call_tool", read.clone())])),
                Ok(turn(&[
                    ("stale", "call_tool", read),
                    (
                        "live",
                        "call_tool",
                        json!({"ref":case.reference(true),"arguments_json":"{}"}),
                    ),
                ])),
                Ok(Message::assistant().with_text("done")),
            ],
        );
        case.run(&case.claim, &gateway, &provider).await?;
        assert_eq!(
            case.f.snapshot(case.claim.fence.run_id).await?.status,
            "succeeded"
        );
        let prompts = provider.prompts.lock().unwrap();
        assert!(String::from_utf8_lossy(&prompts[1].wire).contains("read-sentinel"));
        for prompt in &prompts[2..] {
            let wire = String::from_utf8_lossy(&prompt.wire);
            assert!(!wire.contains("read-sentinel"));
            assert!(wire.contains("write-sentinel"));
        }
        assert_eq!(
            provider.responses.lock().unwrap()[2][0].2,
            crate::agent::UNAVAILABLE
        );
        let script = case.script.lock().unwrap();
        let [(read, None), (write, Some(claims))] = script.calls.as_slice() else {
            panic!("expected one read followed by one signed write");
        };
        assert_eq!(read["name"], "records.get");
        assert_eq!(read["_meta"]["patina/gateway"]["catalogDigest"], OFFER);
        assert_eq!(write["name"], "records.set-private-731");
        let metadata = &write["_meta"]["patina/gateway"];
        assert_eq!(metadata["catalogDigest"], digest);
        assert_eq!(metadata["definitionDigest"], WRITE);
        assert_eq!(claims["metadata"], *metadata);
    }
    Ok(())
}

#[tokio::test]
async fn provider_retry_rebuilds_a_revoked_page_under_the_same_decision() -> TestResult {
    use patina_providers::{ApiKey, ApiKeyProvider, build_worker_api_key_provider_at};

    let case = Case::new(false).await?;
    let search = oi_kit_provider_types::formats::openai_responses::responses_api_to_message(
        &serde_json::from_value(json!({
            "id":"resp_search","object":"response","model":"scripted","status":"completed",
            "output":[
                {"type":"reasoning","id":"rs_1","summary":[],"encrypted_content":"opaque-retry"},
                {"type":"function_call","id":"fc_1","call_id":"find","name":"search_tools","arguments":"{}"}
            ]
        }))?,
    ).unwrap();
    let history = ProviderScript::new(
        &Catalog::default().with_discovery(true)?,
        [Ok(search), Ok(Message::assistant().with_text("done"))],
    );
    let gateway = case.prepare(&case.claim).await?;
    case.run(&case.claim, &gateway, &history).await?;
    query("UPDATE application SET root_max_model_attempts=2,root_max_model_turns=1 WHERE id=$1")
        .bind(case.f.app.0)
        .execute(&case.f.pool)
        .await?;
    Case::admit(&case.f, case.claim.session_id, "retry", OFFER).await?;
    let claim = case.f.claim().await?;
    let gateway = case.prepare(&claim).await?;
    let requests = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&requests);
    let script = Arc::clone(&case.script);
    let server = Server::start(move |_, body| {
        let mut captured = captured.lock().unwrap();
        let request: Value = serde_json::from_slice(&body).unwrap();
        let rejected = request["input"].as_array().unwrap().iter().any(|item| item["type"] == "reasoning");
        captured.push(request);
        if rejected {
            script.lock().unwrap().offer = Some(WRITE);
            response(StatusCode::BAD_REQUEST, "application/json",
                r#"{"error":{"type":"invalid_request_error","message":"encrypted content could not be verified"}}"#)
        } else {
            crate::tests::subscription::success_response()
        }
    }).await;
    let provider = build_worker_api_key_provider_at(
        ApiKeyProvider::OpenAi,
        &server.base,
        ApiKey::new("fixture"),
    )?;
    case.run(&claim, &gateway, provider.as_ref()).await?;
    assert_eq!(
        case.f.snapshot(claim.fence.run_id).await?.status,
        "succeeded"
    );
    let attempts: Vec<(Uuid, i64, String)> = sqlx::query_as(
        "SELECT decision_id,provider_attempt_number,state FROM execution_charge
         WHERE application_id=$1 AND run_id=$2 AND provider_attempt_number IS NOT NULL
         ORDER BY provider_attempt_number",
    )
    .bind(case.f.app.0)
    .bind(claim.fence.run_id.0)
    .fetch_all(&case.f.pool)
    .await?;
    let decision = attempts[0].0;
    assert_eq!(
        attempts,
        [
            (decision, 1, "void".into()),
            (decision, 2, "measured".into())
        ]
    );
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    let first = requests[0]["input"].as_array().unwrap();
    assert!(
        first
            .iter()
            .any(|item| item["type"] == "reasoning" && item["encrypted_content"] == "opaque-retry")
    );
    assert!(requests[0].to_string().contains("read-sentinel"));
    let accepted = &requests[1]["input"];
    assert!(
        accepted
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item["type"] != "reasoning")
    );
    let wire = accepted.to_string();
    assert!(!wire.contains("opaque-retry"));
    assert!(!wire.contains("read-sentinel"));
    assert!(wire.contains("write-sentinel"));
    assert!(wire.contains("fc_1"));
    Ok(())
}

#[tokio::test]
async fn mismatched_content_is_refused_and_only_racing_listings_are_retried() -> TestResult {
    for (offer, races, pairs) in [(OTHER, 0, 1), (READ, 4, 3), (READ, 1, 2)] {
        let case = Case::new(false).await?;
        {
            let mut script = case.script.lock().unwrap();
            script.offer = Some(offer);
            script.races = races;
        }
        let result = Gateways::default()
            .prepare(&case.f.pool, case.claim.fence, None)
            .await;
        if races == 1 {
            let gateway = result
                .map_err(|_| "retry failed")?
                .ok_or("missing gateway")?;
            let catalog = gateway.catalog().map_err(|_| "catalog")?;
            assert_eq!(
                catalog
                    .deferred()
                    .map(|(_, t)| t.reference.clone())
                    .collect::<Vec<_>>(),
                [case.reference(false)]
            );
        } else {
            assert!(
                matches!(result, Err(RunError::Failed(failure)) if matches!(failure.code, patina_contracts::v1::FailureCode::ToolGatewayUnavailable))
            );
        }
        let script = case.script.lock().unwrap();
        assert_eq!((script.confirmations, script.listed), (pairs, pairs + 1));
        assert!(script.calls.is_empty());
    }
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
    case.script.lock().unwrap().offer = Some(WRITE);
    let input = private_approval(&case).await?;
    answer_write(&case.f, id, AnswerRunInputRequest::Approve).await?;
    let retained:bool=query_scalar("SELECT EXISTS(SELECT FROM gateway_approval_arguments WHERE (application_id,run_id,input_id)=($1,$2,$3))")
        .bind(case.f.app.0).bind(id.0).bind(input).fetch_one(&case.f.pool).await?;
    assert!(!retained);
    assert_private_projections(&case, input).await?;
    let resumed = case.f.claim().await?;
    assert!(resumed.resumed && resumed.fence.fence > case.claim.fence.fence);
    let gateway = case.prepare(&resumed).await?;
    case.run(&resumed, &gateway, &provider).await?;
    // Admission, detail, approval, preparation/dispatch and the separate provider worker.
    case.check_current_call(true, WRITE, 5);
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
        "SELECT id FROM run_input WHERE application_id=$1 AND run_id=$2 AND state='closed' AND resolution='revoked'",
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
    for (_, _, message) in &responses[1] {
        assert!(!message.contains("records.") && !message.contains("-sentinel"));
    }
    assert!(case.script.lock().unwrap().calls.is_empty());
    Ok(())
}

#[tokio::test]
async fn expired_grant_refuses_resume_but_removal_after_approval_settles_without_sending()
-> TestResult {
    let case = Case::new(true).await?;
    let provider = case.call(true).await?;
    let run = case.claim.fence.run_id;
    answer_write(&case.f, run, AnswerRunInputRequest::Approve).await?;
    let resumed = case.f.claim().await?;
    case.script.lock().unwrap().expired = true;
    assert!(case.prepare(&resumed).await.is_err());
    assert_eq!(case.script.lock().unwrap().listed, 1);
    case.script.lock().unwrap().expired = false;
    case.script.lock().unwrap().offer = Some(READ);
    let gateway = case.prepare(&resumed).await?;
    case.run(&resumed, &gateway, &provider).await?;
    assert_eq!(case.f.snapshot(run).await?.status, "succeeded");
    assert_eq!(
        provider.responses.lock().unwrap().last().unwrap()[0].2,
        crate::agent::UNAVAILABLE
    );
    let script = case.script.lock().unwrap();
    assert!(script.calls.is_empty());
    assert_eq!(script.listed, 3);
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
async fn revised_write_while_waiting_closes_the_approval_without_dispatch() -> TestResult {
    let logs = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_writer(TestLog(logs.clone()))
        .with_max_level(tracing::Level::DEBUG)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let case = Case::new(true).await?;
    let provider = case.call(true).await?;
    let run = case.claim.fence.run_id;
    let f = &case.f;
    let input = query_scalar(
        "SELECT id FROM run_input WHERE application_id=$1 AND run_id=$2 AND state='open'",
    )
    .bind(f.app.0)
    .bind(run.0)
    .fetch_one(&f.pool)
    .await?;
    case.script.lock().unwrap().offer = Some(REVISED_WRITE);
    let detail = patina_store::run_inputs::application_detail(&f.pool, f.scope(), run, input)
        .await?
        .ok_or("input")?;
    assert!(detail.catalog_approval.is_none());
    let text = String::from_utf8(logs.lock().unwrap().clone())?;
    assert!(text.contains("gateway approval refused"));
    assert!(!text.contains("records.") && !text.contains("-sentinel"));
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
    assert_eq!(case.script.lock().unwrap().listed, 3);
    let resumed = f.claim().await?;
    let gateway = case.prepare(&resumed).await?;
    case.run(&resumed, &gateway, &provider).await?;
    assert_eq!(f.snapshot(run).await?.status, "succeeded");
    assert_eq!(
        provider.responses.lock().unwrap().last().unwrap()[0].2,
        crate::agent::UNAVAILABLE
    );
    assert!(case.script.lock().unwrap().calls.is_empty());
    Ok(())
}

#[tokio::test]
async fn revoked_after_resolution_stops_both_effects_before_tools_call() -> TestResult {
    let case = Case::new(false).await?;
    let gateway = case.prepare(&case.claim).await?;
    let catalog = gateway.catalog().map_err(|_| "catalog")?;
    case.script.lock().unwrap().offer = Some(EMPTY);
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
            matches!(result,DispatchOutcome::RejectedWithMessage(message) if message==crate::agent::UNAVAILABLE)
        );
        assert!(!context.was_sent());
    }
    assert_eq!(catalog.deferred().count(), 2);
    let script = case.script.lock().unwrap();
    assert_eq!((script.confirmations, script.listed), (3, 2));
    assert!(script.calls.is_empty());
    Ok(())
}

async fn private_approval(case: &Case) -> TestResult<Uuid> {
    use patina_store::run_inputs::application_detail;
    let f = &case.f;
    let run = case.claim.fence.run_id;
    let id = query_scalar(
        "SELECT id FROM run_input WHERE application_id=$1 AND run_id=$2 AND state='open'",
    )
    .bind(f.app.0)
    .bind(run.0)
    .fetch_one(&f.pool)
    .await?;
    let scope = f.scope();
    for foreign in [
        patina_store::sessions::ActorScope {
            actor_id: "other",
            ..scope
        },
        patina_store::sessions::ActorScope {
            tenant_id: "other",
            ..scope
        },
        patina_store::sessions::ActorScope {
            application_id: patina_contracts::ApplicationId(Uuid::now_v7()),
            ..scope
        },
    ] {
        assert!(
            application_detail(&f.pool, foreign, run, id)
                .await?
                .is_none()
        );
    }
    let detail = application_detail(&f.pool, scope, run, id)
        .await?
        .ok_or("application input")?;
    assert_eq!(detail.application_only, Some(true));
    assert_eq!(
        serde_json::to_value(detail.catalog_approval)?,
        json!({
            "tool":"records.set-private-731","sourceId":"records","connectionId":"one",
            "authorizationRevision":"v1","definitionDigest":WRITE,"arguments":{"note":"argument-sentinel-731"}
        })
    );
    let gateway::user_catalog::CatalogOutcome::Found(settings) =
        gateway::user_catalog::settings(&f.pool, f.app, None).await?
    else {
        return Err("missing settings".into());
    };
    assert_eq!((settings.recent_runs, settings.recent_waiting), (1, 1));
    assert_private_projections(case, id).await?;
    Ok(id)
}

async fn assert_private_projections(case: &Case, id: Uuid) -> TestResult {
    use patina_store::{
        admin::live,
        events::{EventAccess, list_run_events_with_access},
        evidence::{Access, tree},
        run_inputs,
    };
    let f = &case.f;
    let run = case.claim.fence.run_id;
    let detail = run_inputs::detail(&f.pool, f.scope(), run, id)
        .await?
        .ok_or("operator input")?;
    assert!(detail.catalog_approval.is_none());
    let mut views = vec![serde_json::to_string(&detail)?];
    for access in [EventAccess::Operator, EventAccess::Application] {
        let events = list_run_events_with_access(&f.pool, f.app, access, run, 0, 1000).await?;
        assert!(events.iter().any(|e| e.r#type == "input.requested"));
        views.push(format!("{events:?}"));
    }
    for access in [Access::Actor(f.scope()), Access::Operator(f.app)] {
        views.push(serde_json::to_string(
            &tree(&f.pool, access, run.0)
                .await?
                .ok_or("execution tree")?,
        )?);
    }
    let records:Vec<String>=query_scalar("SELECT to_jsonb(i)::text FROM run_input i WHERE application_id=$1 AND run_id=$2
        UNION ALL SELECT to_jsonb(o)::text FROM gateway_operation o WHERE application_id=$1 AND run_id=$2
        UNION ALL SELECT to_jsonb(a)::text FROM gateway_approval_arguments a WHERE application_id=$1 AND run_id=$2
        UNION ALL SELECT to_jsonb(t)::text FROM run_tool_evidence t WHERE application_id=$1 AND run_id=$2")
        .bind(f.app.0).bind(run.0).fetch_all(&f.pool).await?;
    views.extend(records);
    // The board is global and capped, so a full database can push this run off it.
    let board = live::board(&f.pool).await?;
    let row = board.runs.iter().find(|r| r.run_id == run);
    assert!(row.is_some() || board.truncated);
    views.push(serde_json::to_string(&row)?);
    for view in views {
        assert!(!view.contains("records.") && !view.contains("-sentinel"));
    }
    Ok(())
}

struct TestLog(Arc<Mutex<Vec<u8>>>);
impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for TestLog {
    type Writer = Self;
    fn make_writer(&'a self) -> Self {
        Self(self.0.clone())
    }
}
impl std::io::Write for TestLog {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn private_pages_redact_request_and_stream_failure_details() -> TestResult {
    for (search, stream_errors) in [(true, false), (true, true), (false, false)] {
        let case = Case::new(false).await?;
        let gateway = case.prepare(&case.claim).await?;
        let error = ProviderError::Http {
            status: StatusCode::BAD_REQUEST,
            error_type: Some("private-type".into()),
            error_code: Some("private-code".into()),
            message: Some("read-sentinel".into()),
            source: Box::new(ProviderError::RequestFailed("read-sentinel".into())),
        };
        let mut provider = ProviderScript::new(
            &Catalog::default().with_discovery(true)?,
            search
                .then(|| Ok(turn(&[("find", "search_tools", json!({}))])))
                .into_iter()
                .chain([Err(error)]),
        );
        provider.stream_errors = stream_errors;
        case.run(&case.claim, &gateway, &provider).await?;
        let detail: Value =
            query_scalar("SELECT provider_detail FROM run WHERE application_id=$1 AND id=$2")
                .bind(case.f.app.0)
                .bind(case.claim.fence.run_id.0)
                .fetch_one(&case.f.pool)
                .await?;
        assert_eq!(detail["httpStatus"], 400);
        for key in ["message", "errorCode", "errorType"] {
            assert_eq!(detail.get(key).is_none(), search);
        }
    }
    Ok(())
}

#[tokio::test]
async fn standalone_confirmation_shares_retry_after_with_the_next_search() -> TestResult {
    let case = Case::new(false).await?;
    let gateway = case.prepare(&case.claim).await?;
    case.script.lock().unwrap().rate_limited = 1;
    let provider = ProviderScript::new(
        &Catalog::default().with_discovery(true)?,
        [
            Ok(turn(&[("first", "search_tools", json!({}))])),
            Ok(turn(&[(
                "again",
                "search_tools",
                json!({"query":"records.get"}),
            )])),
            Ok(Message::assistant().with_text("done")),
        ],
    );
    case.run(&case.claim, &gateway, &provider).await?;
    let replies = provider.responses.lock().unwrap();
    assert_eq!(replies.len(), 2);
    for reply in replies.iter() {
        assert!(reply[0].2.contains("Tool discovery unavailable"));
    }
    Ok(())
}

#[tokio::test]
async fn forwarded_write_rejects_unsafe_integers_before_parking() -> TestResult {
    let case = Case::new(true).await?;
    let gateway = case.prepare(&case.claim).await?;
    let catalog = gateway.catalog().map_err(|_| "catalog")?;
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
    let (definition, _) = catalog
        .deferred()
        .find(|(d, _)| d.mutates())
        .ok_or("write")?;
    for (number, safe) in [
        (9_007_199_254_740_992_i64, false),
        (-9_007_199_254_740_992, false),
        (9_007_199_254_740_991, true),
    ] {
        let context = DispatchContext::new(&cancel).with_tool_call_id(Uuid::now_v7());
        let arguments = json!({"values":[number]});
        assert!(definition.accepts(&arguments));
        let result = tools
            .dispatch(definition.name(), &arguments, &context)
            .await;
        if safe {
            assert!(matches!(result, DispatchOutcome::Parked(_)));
        } else {
            assert!(
                matches!(result,DispatchOutcome::RejectedWithMessage(message) if message=="Invalid tool input.")
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn two_users_cannot_exchange_references_or_cursors_and_send_identical_declarations()
-> TestResult {
    let case = Case::new(false).await?;
    let f = &case.f;
    let scope = ActorScope {
        actor_id: "other",
        ..f.scope()
    };
    let CreateSessionOutcome::Created(session) =
        create_session(&f.pool, scope, &f.profile, 1, None).await?
    else {
        return Err("second session".into());
    };
    Case::admit(f, session.id, "other", OTHER).await?;
    let other = f.claim().await?;
    let first = case.prepare(&case.claim).await?;
    let second = case.prepare(&other).await?;
    let page = |gateway: &GatewayTools<'_>| -> TestResult<Value> {
        let catalog = gateway.catalog().map_err(|_| "catalog")?;
        let page = patina_tools::mcp::discovery::search(
            catalog.deferred(),
            &json!({"limit":1}),
            4096,
            &std::collections::BTreeMap::new(),
        )?;
        Ok(serde_json::from_str(&page)?)
    };
    let a = page(&first)?;
    let b = page(&second)?;
    for result in [&a, &b] {
        assert_eq!(result["tools"][0]["name"], "records.get");
        assert!(result["next_cursor"].is_string());
    }
    assert_ne!(a["tools"][0]["description"], b["tools"][0]["description"]);
    let mut declarations = Vec::new();
    for (claim, gateway, own, foreign) in [(&case.claim, &first, &a, &b), (&other, &second, &b, &a)]
    {
        let provider = ProviderScript::new(
            &Catalog::default().with_discovery(true)?,
            [
                Ok(turn(&[("browse", "search_tools", json!({"limit":1}))])),
                Ok(turn(&[(
                    "next",
                    "search_tools",
                    json!({"cursor":foreign["next_cursor"]}),
                )])),
                Ok(turn(&[(
                    "call",
                    "call_tool",
                    json!({"ref":foreign["tools"][0]["ref"],"arguments_json":"{}"}),
                )])),
                Ok(Message::assistant().with_text("done")),
            ],
        );
        case.run(claim, gateway, &provider).await?;
        let replies = provider.responses.lock().unwrap();
        assert_eq!(serde_json::from_str::<Value>(&replies[0][0].2)?, *own);
        assert!(replies[1][0].2.contains("Invalid or stale cursor"));
        assert!(replies[2][0].2.contains("Tool unavailable"));
        for prompt in provider.prompts.lock().unwrap().iter() {
            let mut wire = serde_json::Deserializer::from_slice(&prompt.wire).into_iter::<Value>();
            let tools = wire.next().ok_or("missing declarations")??;
            assert!(tools.as_array().is_some_and(|t| !t.is_empty()));
            declarations.push(prompt.wire[..wire.byte_offset()].to_vec());
        }
    }
    assert!(declarations.windows(2).all(|pair| pair[0] == pair[1]));
    assert!(case.script.lock().unwrap().calls.is_empty());
    Ok(())
}
