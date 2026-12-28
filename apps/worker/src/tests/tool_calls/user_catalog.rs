use super::*;
use crate::gateway::{GatewayTools, Gateways, RunTools};
use crate::tests::subscription::{Server, response};
use hyper::StatusCode;
use patina_contracts::v1::{AnswerRunInputRequest, RotateGatewayGrant};
use patina_store::{gateway, runs::RequestedTools};
use patina_tools::mcp::user_catalog::CatalogCache;
use sha2::{Digest, Sha256};
use std::fmt::Write;

mod discovery;
mod privacy;
mod revocation;
mod writes;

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
