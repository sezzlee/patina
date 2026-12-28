mod agents;
mod gateway;
mod leaves;
mod workflows;

use gateway::GatewayPolicy;
pub(crate) use leaves::{Leaf, leaves};
use workflows::CompiledWorkflow;

use super::{
    CatalogDefinition, Invalid, NotFound, Refusal, Refused, Result, StoreError, canonical_digest,
};
use patina_contracts::{
    ApplicationId,
    v1::{
        AgentDefinition, AgentSelector, CatalogIssue, DefinitionIdentity, ErrorCode,
        WorkflowDefinition, WorkflowSelector, storable_value,
    },
};
use serde_json::{Value, json};
use sqlx::{AssertSqlSafe, PgConnection, Postgres, Transaction, query, query_as, query_scalar};
use uuid::Uuid;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum AgentRole {
    Root,
    TeamMember,
    WorkflowStep,
    QueuedChild,
}

impl AgentRole {
    fn can_call_workflows(self) -> bool {
        match self {
            Self::Root | Self::TeamMember | Self::WorkflowStep => true,
            Self::QueuedChild => false,
        }
    }
}

struct Compiler<'a> {
    gateway_policy: Option<GatewayPolicy>,
    publishes_gateway_agent: bool,
    target_count: usize,
    requires_planning: bool,
    visiting: Vec<Named>,
    step_workflows: serde_json::Map<String, Value>,
    tx: &'a mut PgConnection,
    app: Uuid,
    issues: Option<Vec<CatalogIssue>>,
    remaining: usize,
    bodies: Vec<(&'static str, String)>,
    profiles: Vec<(String, i32)>,
}

pub(crate) struct Resolved<T> {
    pub id: Uuid,
    pub identity: DefinitionIdentity,
    pub body: T,
    pub targets: Value,
    pub has_step_workflows: bool,
    pub requires_planning: bool,
}
type Named = Option<(Uuid, i32)>;
fn exact(id: Uuid, n: u64) -> Result<Named> {
    Ok(Some((id, i32::try_from(n).map_err(|_| Refused(NotFound))?)))
}
fn identity(name: Named, digest: String) -> DefinitionIdentity {
    match name {
        Some((id, version)) => DefinitionIdentity::Catalog {
            id,
            version,
            digest,
        },
        None => DefinitionIdentity::Inline { digest },
    }
}

impl<'a> Compiler<'a> {
    fn new(tx: &'a mut PgConnection, app: ApplicationId) -> Self {
        Self {
            target_count: 0,
            gateway_policy: None,
            publishes_gateway_agent: false,
            requires_planning: false,
            visiting: vec![],
            step_workflows: serde_json::Map::new(),
            tx,
            app: app.0,
            issues: None,
            remaining: 2 * 1024 * 1024,
            bodies: vec![],
            profiles: vec![],
        }
    }
    // Validation uses a consistent read-only snapshot. Publication and admission
    // lock the exact dependencies until their pins are durable.
    fn lookup(&self, sql: &'static str, lock: &str) -> AssertSqlSafe<String> {
        AssertSqlSafe(if self.issues.is_some() {
            sql.to_owned()
        } else {
            format!("{sql} FOR SHARE{lock}")
        })
    }

    fn issue(&mut self, path: &str, reason: Refusal, message: &str) -> Result<()> {
        let Some(issues) = &mut self.issues else {
            return Err(Refused(reason));
        };
        let code = match reason {
            NotFound => ErrorCode::NotFound,
            Refusal::Unsupported => ErrorCode::UnsupportedCapability,
            Refusal::WorkersUpdating => ErrorCode::Unavailable,
            Refusal::AuthorityExceeded => ErrorCode::AuthorityExceeded,
            _ => ErrorCode::InvalidRequest,
        };
        issues.push(CatalogIssue {
            path: path.into(),
            code,
            message: message.into(),
        });
        Ok(())
    }

    fn dependency<T>(&mut self, result: Result<T>, path: &str) -> Result<Option<T>> {
        match result {
            Ok(value) => Ok(Some(value)),
            Err(Refused(reason)) => {
                let message = match reason {
                    NotFound => "Dependency unavailable.",
                    Refusal::AuthorityExceeded => "Gateway access unavailable.",
                    Refusal::Unsupported => "Incompatible dependency or profile settings.",
                    _ => "Invalid definition or dependency limit exceeded.",
                };
                self.issue(path, reason, message)?;
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    async fn load(&mut self, kind: &str, id: Uuid, n: i32) -> Result<(Value, String)> {
        query_as(
            self.lookup("SELECT d.body, e.name FROM catalog_entry e
             JOIN catalog_version v ON (v.application_id,v.entry_id)=(e.application_id,e.id)
             JOIN catalog_definition d ON (d.application_id,d.kind,d.digest)=(v.application_id,v.kind,v.definition_digest)
             WHERE e.application_id=$1 AND e.id=$2 AND e.kind=$3 AND v.version=$4
               AND e.archived_at IS NULL"," OF e"),
        )
        .bind(self.app).bind(id).bind(kind).bind(n)
        .fetch_optional(&mut *self.tx).await?.ok_or(Refused(NotFound))
    }

    async fn retain(&mut self, kind: &'static str, body: &Value) -> Result<String> {
        let size = serde_json::to_vec(body)?.len();
        if size > 262_144 || self.bodies.len() >= 256 || !storable_value(body) {
            return Err(Refused(Invalid));
        }
        self.remaining = self.remaining.checked_sub(size).ok_or(Refused(Invalid))?;
        let digest = canonical_digest(&format!("patina/{kind}/v1"), body)?;
        if self.issues.is_some() {
            self.bodies.push((kind, digest.clone()));
            return Ok(digest);
        }
        // A retention sweep may retire the final reference between the insert
        // and lock. Retry the insert if that row disappeared.
        loop {
            let inserted = query(
                "INSERT INTO catalog_definition(application_id,kind,format_version,digest,body)
                 VALUES($1,$2,1,$3,$4) ON CONFLICT DO NOTHING",
            )
            .bind(self.app)
            .bind(kind)
            .bind(&digest)
            .bind(body)
            .execute(&mut *self.tx)
            .await?;
            if inserted.rows_affected() == 1 {
                break;
            }
            let same = query_scalar::<_, bool>(
                "SELECT body=$4 FROM catalog_definition
                 WHERE application_id=$1 AND kind=$2 AND digest=$3 FOR KEY SHARE",
            )
            .bind(self.app)
            .bind(kind)
            .bind(&digest)
            .bind(body)
            .fetch_optional(&mut *self.tx)
            .await?;
            match same {
                Some(true) => break,
                Some(false) => return Err(StoreError::InvalidPolicy.into()),
                None => (),
            }
        }
        self.bodies.push((kind, digest.clone()));
        Ok(digest)
    }

    fn add_step_workflows(&mut self, manifest: &mut Value) {
        if !self.step_workflows.is_empty() {
            manifest["stepWorkflows"] = Value::Object(std::mem::take(&mut self.step_workflows));
        }
    }

    async fn snapshot(&mut self, root: &DefinitionIdentity, targets: &Value) -> Result<Uuid> {
        let mut manifest = json!({"formatVersion":1,"root":root,"targets":targets,"profiles":self.profiles,"definitions":self.bodies});
        self.add_step_workflows(&mut manifest);
        if self.requires_planning {
            manifest["requiresPlanning"] = json!(true);
        }
        let digest = canonical_digest("patina/snapshot/v1", &manifest)?;
        let id: Uuid = query_scalar(
            "INSERT INTO execution_snapshot(application_id,digest,manifest) VALUES($1,$2,$3) RETURNING id",
        )
        .bind(self.app).bind(digest).bind(manifest).fetch_one(&mut *self.tx).await?;
        for (kind, digest) in &self.bodies {
            query(
                "INSERT INTO execution_snapshot_definition VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING",
            )
            .bind(self.app)
            .bind(id)
            .bind(kind)
            .bind(digest)
            .execute(&mut *self.tx)
            .await?;
        }
        for (profile, rev) in &self.profiles {
            query(
                "INSERT INTO execution_snapshot_profile VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING",
            )
            .bind(self.app)
            .bind(id)
            .bind(profile)
            .bind(rev)
            .execute(&mut *self.tx)
            .await?;
        }
        Ok(id)
    }
}

pub(crate) struct Completed {
    pub(crate) digest: String,
    pub(crate) body: CatalogDefinition,
}

pub(crate) struct Validation {
    pub(crate) completed: Option<Completed>,
    pub(crate) issues: Vec<CatalogIssue>,
}

impl Compiler<'_> {
    async fn compile(&mut self, definition: CatalogDefinition) -> Result<Completed> {
        let compiled = match definition {
            CatalogDefinition::Agent(definition) => {
                let (body, _, digest, _) = self
                    .root_agent(&AgentSelector::Inline { definition }, AgentRole::Root)
                    .await?;
                Completed {
                    digest,
                    body: CatalogDefinition::Agent(Box::new(body)),
                }
            }
            CatalogDefinition::Workflow(definition) => {
                let workflow = self
                    .workflow(
                        &WorkflowSelector::Inline { definition },
                        "/definition",
                        false,
                    )
                    .await?;
                Completed {
                    digest: workflow.digest,
                    body: CatalogDefinition::Workflow(serde_json::from_value(workflow.completed)?),
                }
            }
        };
        if self.publishes_gateway_agent {
            let registration = self.gateway_policy().await.map(|_| ());
            self.dependency(registration, "/definition")?;
        }
        if !self.step_workflows.is_empty()
            && !crate::execution::fleet::nested_workflow_fleet_ready(self.tx).await?
        {
            self.issue(
                "/definition",
                Refusal::WorkersUpdating,
                "The worker fleet is not ready for workflow calls from agent steps.",
            )?;
        }
        Ok(compiled)
    }
}

pub(super) async fn prepare_publication(
    tx: &mut PgConnection,
    app: ApplicationId,
    definition: CatalogDefinition,
) -> Result<Completed> {
    Compiler::new(tx, app).compile(definition).await
}

pub(crate) async fn validate_in(
    tx: &mut Transaction<'_, Postgres>,
    app: ApplicationId,
    definition: CatalogDefinition,
) -> Result<Validation> {
    query_scalar::<_, Uuid>("SELECT id FROM application WHERE id=$1")
        .bind(app.0)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(Refused(NotFound))?;
    let path = match &definition {
        CatalogDefinition::Agent(_) => "/definition/profile",
        CatalogDefinition::Workflow(_) => "/definition",
    };
    let mut c = Compiler::new(tx, app);
    c.issues = Some(vec![]);
    let compiled = c.compile(definition).await;
    let completed = c.dependency(compiled, path)?;
    let issues = c.issues.unwrap_or_default();
    Ok(Validation {
        completed: if issues.is_empty() { completed } else { None },
        issues,
    })
}

pub(crate) async fn resolve_agent(
    tx: &mut PgConnection,
    app: ApplicationId,
    selector: &AgentSelector,
    role: AgentRole,
) -> Result<Resolved<AgentDefinition>> {
    if !super::workers_compatible(tx).await? {
        return Err(Refused(Refusal::WorkersUpdating));
    }
    let mut c = Compiler::new(tx, app);
    let (body, identity, _, targets) = Box::pin(c.root_agent(selector, role)).await?;
    let has_step_workflows = !c.step_workflows.is_empty();
    let id = c.snapshot(&identity, &targets).await?;
    Ok(Resolved {
        id,
        identity,
        body,
        targets,
        has_step_workflows,
        requires_planning: c.requires_planning,
    })
}
pub(crate) async fn resolve_workflow(
    tx: &mut PgConnection,
    app: ApplicationId,
    selector: &WorkflowSelector,
) -> Result<Resolved<WorkflowDefinition>> {
    if !super::workers_compatible(tx).await? {
        return Err(Refused(Refusal::WorkersUpdating));
    }
    let mut c = Compiler::new(tx, app);
    let CompiledWorkflow {
        body,
        pin: identity,
        targets,
        ..
    } = Box::pin(c.workflow(selector, "/definition", false)).await?;
    let has_step_workflows = !c.step_workflows.is_empty();
    let id = c.snapshot(&identity, &targets).await?;
    Ok(Resolved {
        id,
        identity,
        body,
        targets,
        has_step_workflows,
        requires_planning: c.requires_planning,
    })
}

// Expand catalog references without retaining a snapshot or taking row locks.
pub(crate) async fn preview(
    tx: &mut PgConnection,
    app: ApplicationId,
    kind: &str,
    body: Value,
) -> Result<Value> {
    let mut c = Compiler::new(tx, app);
    c.issues = Some(vec![]);
    let mut result = if kind == "agent" {
        let (agent, _, _, targets) = c
            .root_agent(
                &AgentSelector::Inline {
                    definition: serde_json::from_value(body)?,
                },
                AgentRole::Root,
            )
            .await?;
        json!({"caller":agent,"targets":targets})
    } else {
        let plan = c
            .workflow(
                &WorkflowSelector::Inline {
                    definition: serde_json::from_value(body)?,
                },
                "/definition",
                false,
            )
            .await?;
        json!({"targets":[{"body":plan.body,"targets":plan.targets,"digest":plan.digest}]})
    };
    if c.issues.as_ref().is_some_and(|i| !i.is_empty()) {
        return Err(Refused(Invalid));
    }
    c.add_step_workflows(&mut result);
    Ok(result)
}
