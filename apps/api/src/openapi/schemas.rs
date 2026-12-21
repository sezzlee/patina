use patina_contracts::{
    RunId, SessionId,
    v1::{
        AllocationPolicy, CreateSessionRequest, ErrorResponse, GatewayGrantAuthority,
        ReconcileAttemptUsage, ReconcileSubmissionRequest, Reconciliation, ReportUsageRequest,
        RotateGatewayGrant, RunAccepted, RunAccounting, RunEvent, RunMessageReceipt, RunResponse,
        SendRunMessageRequest, SessionDeletionReceipt, SessionFileList, SessionFileQuery,
        SessionResponse, SettlementPage, SettlementSnapshotPage, SubmitRunRequest, UsageRecord,
        WorkspaceAllocation,
    },
};
use serde_json::Value;
use utoipa::{
    ToSchema,
    openapi::{
        Components, ComponentsBuilder, Ref, RefOr, Schema,
        schema::{AdditionalProperties, Discriminator, Object},
        security::{Http, HttpAuthScheme, SecurityScheme},
    },
};

use super::operations::{ACCOUNTING_KEY, ALLOCATION_KEY, APPLICATION_KEY};

type Schemas = Vec<(String, RefOr<Schema>)>;

#[derive(Debug, thiserror::Error)]
#[error("unexpected derived OpenAPI schema for {0}")]
pub struct ExportError(&'static str);

pub(super) fn components() -> Result<Components, ExportError> {
    let mut components = ComponentsBuilder::new()
        .schemas_from_iter(wire_schemas())
        .security_scheme(APPLICATION_KEY, bearer("Application API key."))
        .security_scheme(
            ACCOUNTING_KEY,
            bearer("Workspace accounting bearer key (air_accounting_)."),
        )
        .security_scheme(
            ALLOCATION_KEY,
            bearer("Workspace allocation bearer key (air_allocation_)."),
        )
        .build();

    flatten_run_events(&mut components)?;
    flatten_workflow_nodes(&mut components)?;
    workflow_schemas(&mut components)?;
    let Some(RefOr::T(Schema::Object(submission))) =
        components.schemas.get_mut("SubmitWorkflowRequest")
    else {
        return Err(ExportError("SubmitWorkflowRequest"));
    };
    submission.properties.insert(
        "toolGateway".into(),
        Ref::from_schema_name("FencedGrant").into(),
    );
    for (name, tag) in [
        ("Gateway", "mode"),
        ("ExplicitAnswer", "source"),
        ("RunInput", "kind"),
        ("RunResult", "kind"),
        ("RunOutcome", "status"),
        ("AccountingState", "status"),
        ("Reconciliation", "type"),
        ("SessionDeletionReceipt", "type"),
        ("SettlementRecord", "type"),
        ("Measurement", "type"),
        ("UiStreamChunk", "type"),
        ("RunEvent", "type"),
    ] {
        name_union_branches(&mut components, name, tag)?;
    }
    Ok(components)
}

fn wire_schemas() -> Schemas {
    let mut schemas = Vec::new();
    macro_rules! register {
        ($($wire:ty),+ $(,)?) => {
            $(collect::<$wire>(&mut schemas);)+
        };
    }
    crate::catalog::schemas(&mut schemas);
    collect::<patina_contracts::v1::PublishPlan>(&mut schemas);
    collect::<patina_contracts::v1::PlanPublicationResult>(&mut schemas);
    register!(
        patina_contracts::v1::Team,
        patina_contracts::v1::CreateTeam,
        patina_contracts::v1::PublishTeamShare,
        AllocationPolicy,
        patina_contracts::v1::RunInputReceipt,
        patina_contracts::v1::AnswerRunInputRequest,
        patina_contracts::v1::RunInputDetail,
        patina_contracts::v1::InputSource,
        patina_contracts::v1::InputState,
        patina_contracts::v1::InputRequest,
        patina_contracts::v1::InputKind,
        patina_contracts::v1::InputResolution,
        patina_contracts::v1::ServerQuestion,
        patina_contracts::v1::Question,
        patina_contracts::v1::QuestionOption,
        patina_contracts::v1::QuestionAnswer,
        patina_contracts::v1::ExplicitAnswer,
        patina_contracts::v1::AnswerSource,
        patina_contracts::v1::PendingInput,
        patina_contracts::v1::WaitReason,
        patina_contracts::v1::ResumeRunRequest,
        patina_contracts::v1::ResumeRunReceipt,
        patina_contracts::v1::ResumeExecutionReceipt,
        patina_contracts::v1::LimitWait,
        patina_contracts::v1::LimitReason,
        CreateSessionRequest,
        ReportUsageRequest,
        UsageRecord,
        ErrorResponse,
        GatewayGrantAuthority,
        crate::jwks::Jwks,
        RotateGatewayGrant,
        ReconcileAttemptUsage,
        ReconcileSubmissionRequest,
        Reconciliation,
        patina_contracts::v1::ExecutionPlans,
        patina_contracts::v1::ExecutionPlan,
        patina_contracts::v1::PlanRevisions,
        patina_contracts::v1::PlanRevision,
        patina_contracts::v1::ExecutionTree,
        patina_contracts::v1::ExecutionResources,
        patina_contracts::v1::ExecutionRoots,
        RunAccepted,
        RunMessageReceipt,
        SendRunMessageRequest,
        RunAccounting,
        RunId,
        RunResponse,
        SessionDeletionReceipt,
        SessionFileList,
        SessionFileQuery,
        patina_contracts::v1::SetSkillDefaultRequest,
        patina_contracts::v1::ImportSkillRequest,
        patina_contracts::v1::ImportSkillLockRequest,
        patina_contracts::v1::SkillLockImportResponse,
        patina_contracts::v1::SyncSkillRequest,
        patina_contracts::v1::SkillList,
        patina_contracts::v1::SkillUploadResponse,
        patina_contracts::v1::SkillVersionList,
        SessionId,
        SessionResponse,
        SettlementPage,
        SettlementSnapshotPage,
        SubmitRunRequest,
        patina_contracts::WorkflowId,
        patina_contracts::v1::SubmitWorkflowRequest,
        patina_contracts::v1::FencedGrant,
        patina_contracts::v1::WorkflowPathSegment,
        patina_contracts::v1::WorkflowComparison,
        patina_contracts::v1::Workflow,
        patina_contracts::v1::WorkflowOutcome,
        patina_contracts::v1::ListWorkflowEventsResponse,
        patina_contracts::v1::ListWorkflowInvocationsResponse,
        WorkspaceAllocation,
        patina_contracts::v1::ProfileList,
        patina_contracts::v1::ConnectMcpServerRequest,
        patina_contracts::v1::ConfirmMcpConnectionRequest,
        patina_contracts::v1::McpConnection,
        patina_contracts::v1::McpPromptList,
        patina_contracts::v1::McpConnectionToolList,
        patina_contracts::v1::McpConnectionTool,
        patina_contracts::v1::McpToolPermission,
        patina_contracts::v1::SetMcpToolPermissionRequest,
        patina_contracts::v1::McpConnectionList,
        patina_contracts::v1::McpConnectionStarted,
        RunEvent,
    );
    crate::ui_projection::openapi_schemas(&mut schemas);
    schemas
}

pub(crate) fn collect<T: ToSchema>(schemas: &mut Schemas) {
    schemas.push((T::name().into_owned(), T::schema()));
    T::schemas(schemas);
}

fn bearer(description: &str) -> SecurityScheme {
    let mut scheme = Http::new(HttpAuthScheme::Bearer);
    scheme.description = Some(description.to_owned());
    SecurityScheme::Http(scheme)
}

pub(crate) fn flatten_workflow_nodes(components: &mut Components) -> Result<(), ExportError> {
    for (schema, kind) in [("WorkflowAgentNode", "agent"), ("WorkflowToolNode", "tool")] {
        let Some(RefOr::T(Schema::Object(mut agent))) = components.schemas.get(schema).cloned()
        else {
            return Err(ExportError(schema));
        };
        let Some(RefOr::T(Schema::OneOf(nodes))) = components.schemas.get_mut("WorkflowNode")
        else {
            return Err(ExportError("WorkflowNode"));
        };
        let branch = nodes
            .items
            .iter_mut()
            .find(|node| branch_tag(node, "kind") == Some(kind))
            .ok_or(ExportError("WorkflowNode agent"))?;
        let RefOr::T(Schema::AllOf(composite)) = branch else {
            return Err(ExportError("WorkflowNode agent composite"));
        };
        for item in &composite.items {
            if let RefOr::T(Schema::Object(tag)) = item {
                agent.properties.extend(tag.properties.clone());
                agent.required.extend(tag.required.clone());
            }
        }
        *branch = Schema::Object(agent).into();
    }
    Ok(())
}

fn workflow_schemas(components: &mut Components) -> Result<(), ExportError> {
    let Some(RefOr::T(Schema::OneOf(codes))) =
        components.schemas.get_mut("WorkflowInvocationFailureCode")
    else {
        return Err(ExportError("WorkflowInvocationFailureCode"));
    };
    let run = codes.items.iter_mut().find(|code| matches!(code, RefOr::T(Schema::Object(object)) if object.properties.contains_key("run")))
        .ok_or(ExportError("WorkflowInvocationFailureCode run"))?;
    *run = Ref::from_schema_name("FailureCode").into();
    Ok(())
}

fn flatten_run_events(components: &mut Components) -> Result<(), ExportError> {
    let schemas = &mut components.schemas;
    let Some(RefOr::T(Schema::AllOf(envelope))) = schemas.remove("RunEvent") else {
        return Err(ExportError("RunEvent"));
    };
    let base = envelope
        .items
        .into_iter()
        .find_map(|item| match item {
            RefOr::T(Schema::Object(object)) => Some(object),
            _ => None,
        })
        .ok_or(ExportError("RunEvent envelope"))?;
    let Some(RefOr::T(Schema::Object(profile))) = schemas.get("ProfileAttribution") else {
        return Err(ExportError("ProfileAttribution"));
    };
    let Some(RefOr::T(Schema::OneOf(mut bodies))) = schemas.get("EventBody").cloned() else {
        return Err(ExportError("EventBody"));
    };

    for body in &mut bodies.items {
        let RefOr::T(Schema::Object(object)) = body else {
            return Err(ExportError("EventBody branch"));
        };
        let tag = object_tag(object, "type").ok_or(ExportError("EventBody tag"))?;
        let shares_profile = matches!(tag, "run.started" | "usage.reported");
        let terminal = matches!(tag, "run.succeeded" | "run.failed" | "run.cancelled");
        object.properties.extend(base.properties.clone());
        object.required.extend(base.required.clone());
        if shares_profile {
            object.properties.extend(profile.properties.clone());
            object.required.extend(profile.required.clone());
        }
        if !terminal {
            object.properties.remove("contextTrimmed");
        }
    }
    schemas.insert("RunEvent".into(), Schema::OneOf(bodies).into());
    Ok(())
}

fn name_union_branches(
    components: &mut Components,
    name: &'static str,
    tag: &str,
) -> Result<(), ExportError> {
    let schemas = &mut components.schemas;
    let Some(RefOr::T(Schema::OneOf(mut union))) = schemas.remove(name) else {
        return Err(ExportError(name));
    };
    let mut mapping = Vec::new();
    for branch in &mut union.items {
        let value = branch_tag(branch, tag).ok_or(ExportError(name))?.to_owned();
        // Serde accepts extra fields on the unit Gateway::All variant.
        if (matches!(name, "RunInput" | "ExplicitAnswer") || (name == "Gateway" && value != "all"))
            && let RefOr::T(Schema::Object(object)) = branch
        {
            object.additional_properties = Some(Box::new(AdditionalProperties::FreeForm(false)));
        }
        let branch_name = format!("{name}{}", variant_name(&value));
        let reference = Ref::from_schema_name(&branch_name);
        mapping.push((value, reference.ref_location.clone()));
        schemas.insert(branch_name, std::mem::replace(branch, reference.into()));
    }
    union.discriminator = Some(Discriminator::with_mapping(tag, mapping));
    schemas.insert(name.into(), Schema::OneOf(union).into());
    Ok(())
}

fn object_tag<'a>(object: &'a Object, tag: &str) -> Option<&'a str> {
    let RefOr::T(Schema::Object(property)) = object.properties.get(tag)? else {
        return None;
    };
    property
        .enum_values
        .as_deref()?
        .first()
        .and_then(Value::as_str)
}

fn branch_tag<'a>(schema: &'a RefOr<Schema>, tag: &str) -> Option<&'a str> {
    match schema {
        RefOr::T(Schema::Object(object)) => object_tag(object, tag),
        RefOr::T(Schema::AllOf(composite)) => composite
            .items
            .iter()
            .find_map(|item| branch_tag(item, tag)),
        _ => None,
    }
}

fn variant_name(tag: &str) -> String {
    let mut name = String::new();
    for part in tag.split(['.', '_', '-']) {
        let mut characters = part.chars();
        if let Some(first) = characters.next() {
            name.push(first.to_ascii_uppercase());
            name.extend(characters);
        }
    }
    name
}
