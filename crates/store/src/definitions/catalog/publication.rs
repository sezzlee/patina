//! A review is stateless. Recreate the candidate and check its binding before publishing.
use std::collections::BTreeSet;

use chrono::Utc;
use patina_contracts::{
    ApplicationId,
    v1::{
        CatalogDefinition, MAX_WORKFLOW_INVOCATIONS, PlanPublicationPreview, PlanTarget,
        PreviewPlanPublication, PublicationDestination, PublicationIssue,
        PublicationIssueCode as Code, PublicationMapping, PublicationSchemaChange, PublicationSlot,
        TemplatePart, WorkflowDefinition,
    },
};
use patina_runtime::workflow::{canonical_digest, publication::PublicationError};
use sqlx::{PgConnection, PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use super::{
    Refusal, Refused, Result, StoreError,
    plan_source::{self, Source, SourceAccess},
    read_version, validate_in, validate_name,
};
use crate::{gateway::GrantKey, run::evidence::Access, session::sessions::ActorScope};

mod publish;
pub use publish::{publish, receipt};

const COMPILER_VERSION: u32 = 1;
const REVIEW_SECONDS: i64 = 900;

fn source_digest(source: &Source) -> Result<String> {
    let pins: Vec<_> = source
        .projection
        .slots()
        .map(|(slot, pin)| (slot, pin.id, pin.version, &pin.digest))
        .collect();
    Ok(canonical_digest(
        "patina/plan-publication/source/v1",
        &(&source.revision_digest, pins),
    )?)
}

pub struct PreviewBinding<'a> {
    pub scope: ActorScope<'a>,
    pub root: Uuid,
    pub plan: Uuid,
    pub source: &'a Source,
    pub request: &'a PreviewPlanPublication,
    pub definition_digest: &'a str,
    pub schema_change: &'a PublicationSchemaChange,
}

impl PreviewBinding<'_> {
    fn context(&self) -> Result<String> {
        Ok(canonical_digest(
            "patina/plan-publication/approve/v1",
            &(
                self.scope.application_id.0,
                self.scope.tenant_id,
                self.scope.actor_id,
                self.root,
                self.plan,
                source_digest(self.source)?,
                COMPILER_VERSION,
                self.request,
                self.definition_digest,
                self.schema_change,
            ),
        )?)
    }

    fn issue(&self, now: i64) -> Result<String> {
        let key = GrantKey::configured()?.ok_or(StoreError::GatewaySecret)?;
        Ok(key.seal(
            &(now + REVIEW_SECONDS).to_string(),
            self.context()?.as_bytes(),
        )?)
    }

    /// Supply only the recomputed source, candidate and schema comparison.
    pub fn verify(&self, token: &str, now: i64) -> Result<bool> {
        let key = GrantKey::configured()?.ok_or(StoreError::GatewaySecret)?;
        Ok(key
            .open(token, self.context()?.as_bytes())
            .ok()
            .and_then(|expiry| expiry.parse::<i64>().ok())
            .is_some_and(|expiry| now < expiry))
    }
}

pub async fn preview(
    pool: &PgPool,
    access: Access<'_>,
    root: Uuid,
    plan: Uuid,
    request: PreviewPlanPublication,
) -> Result<PlanPublicationPreview> {
    if request.revision < 1 {
        return Err(Refused(Refusal::Invalid));
    }
    let (app, actor) = match access {
        Access::Actor(scope) => (scope.application_id, Some(scope)),
        Access::Operator(app) => (app, None),
    };
    let mut tx = pool.begin().await?;
    query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let source = plan_source::read(
        &mut tx,
        SourceAccess::Preview(access),
        root,
        plan,
        request.revision,
    )
    .await
    .map_err(|e| match e {
        Refused(Refusal::Conflict) => Refused(Refusal::SourceConflict),
        other => other,
    })?;
    let mut response = discovery(&source, request.revision);
    let Some(destination) = &request.destination else {
        if !request.templates.is_empty()
            || request.parameters.is_some()
            || request.max_invocations.is_some()
        {
            response.issues.push(issue(Code::MissingDestination));
        }
        return Ok(response);
    };
    let previous = check_destination(&mut tx, app, destination).await?;
    let workflow = match compile(&source, &request) {
        Ok(candidate) => candidate,
        Err(problem) => {
            response.issues.push(problem);
            return Ok(response);
        }
    };
    let validation = validate_in(
        &mut tx,
        app,
        CatalogDefinition::Workflow(Box::new(workflow)),
    )
    .await?;
    tx.commit().await?;
    let Some(completed) = validation.completed else {
        response.issues.push(issue(Code::DependencyUnavailable));
        return Ok(response);
    };
    let CatalogDefinition::Workflow(candidate) = &completed.body else {
        return Err(StoreError::LedgerInvariant.into());
    };
    let change = schema_change(previous.as_deref(), candidate);
    if let Some(scope) = actor {
        response.preview_token = Some(
            PreviewBinding {
                scope,
                root,
                plan,
                source: &source,
                request: &request,
                definition_digest: &completed.digest,
                schema_change: &change,
            }
            .issue(Utc::now().timestamp())?,
        );
    }
    response.valid = true;
    response.destination = request.destination;
    response.schema_change = Some(change);
    response.resolved = Some(completed.body);
    response.definition_digest = Some(completed.digest);
    Ok(response)
}

fn discovery(source: &Source, revision: i64) -> PlanPublicationPreview {
    let slots: Vec<_> = source
        .projection
        .positions()
        .map(|(stage, position, slot, pin)| PublicationSlot {
            slot,
            stage,
            position,
            agent: PlanTarget {
                id: pin.id,
                version: pin.version,
            },
        })
        .collect();
    PlanPublicationPreview {
        valid: false,
        revision,
        compiler_version: COMPILER_VERSION,
        direct_invocations: slots.len(),
        slots,
        nested_workflows: source.nested_workflows,
        output_schema: source.projection.output_schema(),
        issues: vec![],
        resolved: None,
        definition_digest: None,
        preview_token: None,
        schema_change: None,
        destination: None,
    }
}

async fn check_destination(
    tx: &mut PgConnection,
    app: ApplicationId,
    destination: &PublicationDestination,
) -> Result<Option<Box<WorkflowDefinition>>> {
    match destination {
        PublicationDestination::Create { name, display_name } => {
            validate_name(name, display_name)?;
            let taken: bool = query_scalar(
                "SELECT EXISTS(SELECT FROM catalog_entry
                 WHERE application_id=$1 AND kind='workflow' AND name=$2)",
            )
            .bind(app.0)
            .bind(name)
            .fetch_one(tx)
            .await?;
            if taken {
                return Err(Refused(Refusal::Conflict));
            }
            Ok(None)
        }
        PublicationDestination::Version {
            entry_id,
            expected_latest_version,
        } => {
            let (head, archived): (i32, bool) = query_as(
                "SELECT latest_version, archived_at IS NOT NULL FROM catalog_entry
                 WHERE application_id=$1 AND id=$2 AND kind='workflow'",
            )
            .bind(app.0)
            .bind(entry_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(Refused(Refusal::NotFound))?;
            if archived {
                return Err(Refused(Refusal::Archived));
            }
            if i32::try_from(expected_latest_version.get()) != Ok(head) {
                return Err(Refused(Refusal::Conflict));
            }
            let CatalogDefinition::Workflow(previous) =
                read_version(tx, app, *entry_id, head).await?.body
            else {
                return Err(StoreError::LedgerInvariant.into());
            };
            Ok(Some(previous))
        }
    }
}

fn schema_change(
    previous: Option<&WorkflowDefinition>,
    candidate: &WorkflowDefinition,
) -> PublicationSchemaChange {
    // Arbitrary JSON Schema compatibility cannot be inferred from parameter names alone.
    let input_changed = previous.is_some_and(|old| old.input_schema != candidate.input_schema);
    let output_changed = previous.is_some_and(|old| old.output_schema != candidate.output_schema);
    PublicationSchemaChange {
        input_changed,
        output_changed,
        acknowledgment_required: input_changed || output_changed,
    }
}

fn compile(
    source: &Source,
    request: &PreviewPlanPublication,
) -> std::result::Result<WorkflowDefinition, PublicationIssue> {
    let parameters = request.parameters.clone().unwrap_or_else(|| {
        request
            .templates
            .iter()
            .flat_map(|task| &task.parts)
            .filter_map(|part| match part {
                TemplatePart::Input { name } => Some(name.clone()),
                _ => None,
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    });
    let mut candidate = source
        .projection
        .compile(&PublicationMapping {
            parameters,
            templates: request.templates.clone(),
        })
        .map_err(diagnostic)?;
    let limits = candidate
        .limits
        .as_mut()
        .ok_or_else(|| issue(Code::InvalidWorkflow))?;
    let direct = limits.max_invocations;
    let total = request.max_invocations.unwrap_or(direct);
    if (source.nested_workflows && !(direct + 1..=MAX_WORKFLOW_INVOCATIONS).contains(&total))
        || (!source.nested_workflows && total != direct)
    {
        return Err(issue(Code::InvalidInvocationLimit));
    }
    limits.max_invocations = total;
    Ok(candidate)
}

fn issue(code: Code) -> PublicationIssue {
    PublicationIssue { code, slot: None }
}

fn diagnostic(error: PublicationError) -> PublicationIssue {
    use PublicationError as E;
    let (code, slot) = match error {
        E::UnmappedTask(s) => (Code::UnmappedPrompt, s),
        E::DuplicateTemplate(s) => (Code::DuplicateTemplate, s),
        E::UnknownParameter(s) => (Code::UnknownParameter, s),
        E::UnknownResult(s) => (Code::UnknownResult, s),
        E::ResultNotEarlier(s) => (Code::ResultNotEarlier, s),
        E::HistoricalText(s) => (Code::HistoricalText, s),
        E::InvalidText(s) => (Code::InvalidText, s),
        E::StaticTemplate(s) => (Code::StaticTemplate, s),
        E::InvalidParameter => return issue(Code::InvalidParameter),
        E::UnusedParameter => return issue(Code::UnusedParameter),
        E::UnknownSlot => return issue(Code::UnknownSlot),
        E::BoundsExceeded => return issue(Code::BoundsExceeded),
        E::InvalidWorkflow
        | E::UnsupportedFormat
        | E::EmptyPlan
        | E::InvalidBinding(_)
        | E::DigestMismatch(_) => return issue(Code::InvalidWorkflow),
    };
    PublicationIssue {
        code,
        slot: Some(slot),
    }
}
