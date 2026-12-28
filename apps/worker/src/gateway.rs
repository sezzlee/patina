use std::{
    collections::HashMap,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use patina_contracts::{ApplicationId, v1::FailureCode};
use patina_store::{
    execution::RunFence,
    gateway::{
        self,
        catalog::{self, PinOutcome},
        user_catalog::BoundTool,
    },
};
use patina_tools::{
    DispatchOutcome, ToolOutput,
    mcp::{self, GatewayError, Session, user_catalog::CatalogCache},
};
use sqlx::PgPool;
use tokio::{
    sync::Semaphore,
    time::{Instant, sleep_until, timeout_at},
};
use uuid::Uuid;

use crate::delivery::fit_result;
use crate::run_error::{RunError, failure};

mod application;
mod dispatch;
pub(crate) mod external;
pub(crate) mod platform;
pub(crate) mod progress;
pub(crate) mod tasks;
mod writes;

pub(crate) use application::GatewayTools;
use application::{RemoteTool, confirmed, dispatch_failure, user_tools, validate_direct_result};
pub(crate) use dispatch::RunTools;
pub(crate) use external::ExternalTools;

#[derive(Default)]
pub(crate) struct Gateways {
    catalogs: Arc<CatalogCache>,
    applications: Mutex<HashMap<ApplicationId, Arc<ServerLimit>>>,
    external: Mutex<HashMap<Uuid, Arc<external::ExternalLimit>>>,
    lists: Arc<external::ToolLists>,
    discoveries: external::DiscoverySlots,
}

struct ServerLimit {
    permits: Semaphore,
    cooldown: Mutex<Instant>,
}

pub(crate) fn call_deadline(run: Option<Instant>, timeout: Duration) -> Instant {
    let end = Instant::now() + timeout;
    run.map_or(end, |at| end.min(at))
}

impl Gateways {
    fn limit(&self, app: ApplicationId) -> Arc<ServerLimit> {
        self.applications
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(app)
            .or_insert_with(|| Arc::new(ServerLimit::new(4)))
            .clone()
    }

    pub(crate) async fn confirmed_tools(
        &self,
        pool: &PgPool,
        run: RunFence,
        grant: &mut gateway::LiveGateway,
        deadline: Option<Instant>,
        timeout: Duration,
    ) -> Result<Vec<BoundTool>, RunError> {
        self.limit(run.application_id)
            .run(
                call_deadline(deadline, timeout),
                confirmed(pool, run, grant, &self.catalogs),
            )
            .await
            .map_err(|e| {
                if matches!(e, GatewayError::CatalogChanged) {
                    contract_changed()
                } else {
                    unavailable()
                }
            })
    }

    pub(crate) async fn prepare<'a>(
        &self,
        pool: &'a PgPool,
        run: RunFence,
        deadline: impl Into<Option<Instant>>,
    ) -> Result<Option<GatewayTools<'a>>, RunError> {
        let deadline = deadline.into();
        let inputs = catalog::inputs(pool, run)
            .await
            .map_err(|_| RunError::Store)?;
        if !inputs.permits_gateway() {
            return Ok(None);
        }
        let mut grant = gateway::live_gateway(pool, run)
            .await
            .map_err(|_| unavailable())?
            .ok_or_else(unavailable)?;
        let limit = self.limit(run.application_id);
        let timeout =
            Duration::from_secs(u64::try_from(inputs.timeout_seconds).map_err(|_| unavailable())?);
        let tools = if grant.catalog.is_some() {
            let eligible = self
                .confirmed_tools(pool, run, &mut grant, deadline, timeout)
                .await?;
            user_tools(eligible)?
        } else {
            let pinned = if let Some(tools) = catalog::pinned(pool, run, grant.registration)
                .await
                .map_err(|_| RunError::Store)?
            {
                tools
            } else {
                let tools = catalog::list_tools(pool, run.application_id)
                    .await
                    .map_err(|_| RunError::Store)?
                    .ok_or_else(unavailable)?;
                let names = mcp::model_names(
                    &grant.name,
                    tools
                        .iter()
                        .filter(|tool| tool.present)
                        .map(|tool| tool.original_name.as_str()),
                )
                .map_err(|_| unavailable())?;
                match catalog::pin(pool, run, grant.registration, &names)
                    .await
                    .map_err(|_| RunError::Store)?
                {
                    PinOutcome::Pinned(tools) => tools,
                    PinOutcome::ContractChanged => return Err(contract_changed()),
                    PinOutcome::Unavailable => return Err(unavailable()),
                }
            };
            pinned
                .into_iter()
                .map(|tool| {
                    let name = tool.definition["modelName"]
                        .as_str()
                        .ok_or_else(unavailable)?
                        .to_owned();
                    let definition =
                        serde_json::from_value(tool.definition).map_err(|_| unavailable())?;
                    Ok((
                        name,
                        RemoteTool {
                            user: None,
                            original_name: tool.original_name,
                            effect: tool.effect,
                            definition,
                        },
                    ))
                })
                .collect::<Result<_, RunError>>()?
        };
        let timeout = match inputs.step_timeout_ms {
            Some(ms) => timeout.min(Duration::from_millis(
                u64::try_from(ms).map_err(|_| unavailable())?,
            )),
            None => timeout,
        };
        Ok(Some(GatewayTools {
            catalogs: Arc::clone(&self.catalogs),
            scope: grant.catalog.map(|k| k.scope),
            server: grant.name,
            tenant: grant.tenant_id,
            actor: grant.actor_id,
            registration: grant.registration,
            pool,
            run,
            deadline,
            limit,
            tools,
            timeout,
        }))
    }
}

impl ServerLimit {
    fn new(size: usize) -> Self {
        Self {
            permits: Semaphore::new(size),
            cooldown: Mutex::new(Instant::now()),
        }
    }

    async fn run<T>(
        &self,
        deadline: Instant,
        work: impl Future<Output = Result<T, GatewayError>>,
    ) -> Result<T, GatewayError> {
        timeout_at(deadline, async {
            let _permit = self
                .permits
                .acquire()
                .await
                .map_err(|_| GatewayError::Transport)?;
            loop {
                let now = Instant::now();
                let cooldown = *self.cooldown.lock().unwrap_or_else(PoisonError::into_inner);
                if cooldown >= deadline {
                    return Err(GatewayError::RateLimited(None));
                }
                if cooldown <= now {
                    break;
                }
                sleep_until(cooldown).await;
            }
            let result = work.await;
            if let Err(GatewayError::RateLimited(Some(retry))) = &result {
                let until = Instant::now() + (*retry).min(Duration::from_hours(24 * 365));
                let mut cooldown = self.cooldown.lock().unwrap_or_else(PoisonError::into_inner);
                *cooldown = (*cooldown).max(until);
            }
            result
        })
        .await
        .map_err(|_| GatewayError::Transport)?
    }
}

pub(crate) fn unavailable() -> RunError {
    RunError::Failed(failure(
        FailureCode::ToolGatewayUnavailable,
        "The application tool gateway is unavailable.",
    ))
}

pub(crate) fn contract_changed() -> RunError {
    RunError::Failed(failure(
        FailureCode::ToolContractChanged,
        "The gateway tool contract changed.",
    ))
}

async fn close(session: Session) {
    let _ = tokio::time::timeout(Duration::from_millis(100), session.close()).await;
}

pub(crate) const UNAVAILABLE: &str = "Tool unavailable. Search again with search_tools.";

fn gateway_failure(error: &GatewayError) -> DispatchOutcome {
    if matches!(
        error,
        GatewayError::Policy | GatewayError::Signing | GatewayError::CatalogChanged
    ) {
        return DispatchOutcome::RejectedWithMessage(error.to_string());
    }
    DispatchOutcome::Failed(ToolOutput::text(error.to_string(), None))
}

#[cfg(test)]
mod tests;
