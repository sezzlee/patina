use super::{
    Access, ActorScope, ApplicationId, COMPILER_VERSION, CatalogDefinition, GrantKey,
    PreviewBinding, PreviewPlanPublication, PublicationDestination, Refusal, Refused, Result,
    SourceAccess, StoreError, Utc, canonical_digest, compile, plan_source, read_version,
    schema_change,
};
use crate::definitions::catalog::{
    PendingPublication, PublicationStart, Publisher, RequestDigest, lock_publication,
};
use patina_contracts::v1::{
    CatalogKind, CatalogVersion, CreateCatalogEntry, PlanPublicationApproval,
    PlanPublicationReceipt, PlanPublicationResult, PublishPlan,
};
use sqlx::{PgConnection, PgPool, query, query_as, query_scalar, types::Json};
use uuid::Uuid;

struct ReceiptScope {
    app: ApplicationId,
    path: String,
    actor: Option<String>,
}

impl ReceiptScope {
    fn new(access: &Access<'_>, root: Uuid, plan: Uuid) -> Result<Self> {
        let (app, actor) = match access {
            Access::Actor(scope) => (
                scope.application_id,
                Some(canonical_digest(
                    "plan-receipt/actor/v1",
                    &(
                        scope.application_id.0,
                        root,
                        plan,
                        scope.tenant_id,
                        scope.actor_id,
                    ),
                )?),
            ),
            Access::Operator(app) => (*app, None),
        };
        Ok(Self {
            app,
            path: canonical_digest("plan-receipt/path/v1", &(app.0, root, plan))?,
            actor,
        })
    }

    async fn read(&self, tx: &mut PgConnection, id: Uuid) -> Result<PlanPublicationReceipt> {
        let Json(receipt) = query_scalar::<_, Json<PlanPublicationReceipt>>(
            "SELECT jsonb_build_object('id',r.id,'entryId',r.entry_id,'version',r.version,
                    'previousVersion',r.previous_version,'compilerVersion',r.compiler_version,
                    'approvedDefinitionDigest',r.approved_definition_digest,'mappingDigest',r.mapping_digest,
                    'publishedAt',r.published_at,'approvedBy',r.approved_by)
             FROM catalog_publication_receipt r JOIN catalog_plan_receipt_access a
               USING (application_id,entry_id,version)
             WHERE r.application_id=$1 AND r.id=$2 AND r.operation='plan_publication'
               AND a.path_digest=$3 AND ($4::text IS NULL OR a.actor_digest=$4)",
        )
        .bind(self.app.0)
        .bind(id)
        .bind(&self.path)
        .bind(&self.actor)
        .fetch_optional(tx)
        .await?
        .ok_or(Refused(Refusal::NotFound))?;
        Ok(receipt)
    }
}

pub async fn receipt(
    pool: &PgPool,
    access: Access<'_>,
    root: Uuid,
    plan: Uuid,
    id: Uuid,
) -> Result<PlanPublicationReceipt> {
    ReceiptScope::new(&access, root, plan)?
        .read(&mut *pool.acquire().await?, id)
        .await
}

struct Intent<'a> {
    scope: ActorScope<'a>,
    root: Uuid,
    plan: Uuid,
    request: PreviewPlanPublication,
    approval: PlanPublicationApproval,
    access: ReceiptScope,
}

pub async fn publish(
    pool: &PgPool,
    scope: ActorScope<'_>,
    root: Uuid,
    plan: Uuid,
    key: &str,
    body: PublishPlan,
) -> Result<PlanPublicationResult> {
    let PublishPlan {
        revision,
        destination,
        parameters,
        templates,
        max_invocations,
        approval,
    } = body;
    if revision < 1 || approval.preview_token.is_empty() || approval.preview_token.len() > 256 {
        return Err(Refused(Refusal::Invalid));
    }
    let intent = Intent {
        scope,
        root,
        plan,
        approval,
        request: PreviewPlanPublication {
            revision,
            destination: Some(destination),
            parameters,
            templates,
            max_invocations,
        },
        access: ReceiptScope::new(&Access::Actor(scope), root, plan)?,
    };
    let digest = canonical_digest(
        "plan-publication/request/v1",
        &(
            &intent.access.path,
            &intent.request,
            intent.approval.approved,
            intent.approval.acknowledge_schema_change,
        ),
    )?;
    let mut tx = pool.begin().await?;
    let (version, id) = match lock_publication(
        &mut tx,
        scope.application_id,
        key,
        Publisher::Application,
        RequestDigest::Plan(digest),
    )
    .await?
    {
        PublicationStart::Replay(version) => {
            let id = intent.replay(&mut tx, &version).await?;
            (version, id)
        }
        PublicationStart::Fresh(pending) => {
            let (version, context) = intent.append(pending).await?;
            let id = intent.record(&mut tx, &version, &context).await?;
            (version, id)
        }
    };
    let receipt = intent.access.read(&mut tx, id).await?;
    tx.commit().await?;
    Ok(PlanPublicationResult { version, receipt })
}

impl Intent<'_> {
    async fn replay(&self, tx: &mut PgConnection, version: &CatalogVersion) -> Result<Uuid> {
        let (id, context): (Uuid, String) = query_as(
            "SELECT r.id,a.approval_context FROM catalog_publication_receipt r
             JOIN catalog_plan_receipt_access a USING(application_id,entry_id,version)
             WHERE r.application_id=$1 AND r.entry_id=$2 AND r.version=$3
               AND a.path_digest=$4 AND a.actor_digest=$5",
        )
        .bind(self.access.app.0)
        .bind(version.entry_id)
        .bind(version.version)
        .bind(&self.access.path)
        .bind(&self.access.actor)
        .fetch_optional(tx)
        .await?
        .ok_or(Refused(Refusal::NotFound))?;
        // Authenticate the reviewed candidate, but expiry only gates new writes.
        let key = GrantKey::configured()?.ok_or(StoreError::GatewaySecret)?;
        if key
            .open(&self.approval.preview_token, context.as_bytes())
            .is_err()
        {
            return Err(Refused(Refusal::ApprovalConflict));
        }
        Ok(id)
    }

    async fn append(&self, pending: PendingPublication<'_>) -> Result<(CatalogVersion, String)> {
        if !self.approval.approved {
            return Err(Refused(Refusal::ApprovalConflict));
        }
        let source = plan_source::read(
            pending.tx,
            SourceAccess::Publish(self.scope),
            self.root,
            self.plan,
            self.request.revision,
        )
        .await
        .map_err(|error| match error {
            Refused(Refusal::Conflict) => Refused(Refusal::SourceConflict),
            other => other,
        })?;
        let workflow =
            compile(&source, &self.request).map_err(|_| Refused(Refusal::ApprovalConflict))?;
        let body = CatalogDefinition::Workflow(Box::new(workflow));
        let (entry, body, previous) = match self
            .request
            .destination
            .as_ref()
            .ok_or(Refused(Refusal::Invalid))?
        {
            PublicationDestination::Create { name, display_name } => {
                let create = CreateCatalogEntry {
                    name: name.clone(),
                    display_name: display_name.clone(),
                    body,
                };
                (pending.create_entry(&create).await?, create.body, None)
            }
            PublicationDestination::Version {
                entry_id,
                expected_latest_version,
            } => {
                let entry = pending
                    .lock_entry(
                        *entry_id,
                        CatalogKind::Workflow,
                        Some(*expected_latest_version),
                    )
                    .await?;
                let CatalogDefinition::Workflow(previous) =
                    read_version(entry.pending.tx, self.access.app, *entry_id, entry.latest)
                        .await?
                        .body
                else {
                    return Err(StoreError::LedgerInvariant.into());
                };
                (entry, body, Some(previous))
            }
        };
        // Ordinary catalog preparation locks and revalidates every pinned dependency and profile.
        let prepared = entry.prepare(body).await?;
        let completed = prepared.completed();
        let CatalogDefinition::Workflow(candidate) = &completed.body else {
            return Err(StoreError::LedgerInvariant.into());
        };
        let change = schema_change(previous.as_deref(), candidate);
        let binding = PreviewBinding {
            scope: self.scope,
            root: self.root,
            plan: self.plan,
            source: &source,
            request: &self.request,
            definition_digest: &completed.digest,
            schema_change: &change,
        };
        if (change.acknowledgment_required && !self.approval.acknowledge_schema_change)
            || !binding.verify(&self.approval.preview_token, Utc::now().timestamp())?
        {
            return Err(Refused(Refusal::ApprovalConflict));
        }
        let context = binding.context()?;
        Ok((prepared.append().await?, context))
    }

    async fn record(
        &self,
        tx: &mut PgConnection,
        version: &CatalogVersion,
        context: &str,
    ) -> Result<Uuid> {
        let mapping_digest = canonical_digest(
            "plan-publication/mapping/v1",
            &(
                &self.request.parameters,
                &self.request.templates,
                self.request.max_invocations,
            ),
        )?;
        let id: Uuid = query_scalar(
            "INSERT INTO catalog_publication_receipt
               (application_id,entry_id,version,operation,approved_definition_digest,
                previous_version,compiler_version,mapping_digest,published_at,approved_by)
             SELECT application_id,entry_id,version,'plan_publication',definition_digest,
                    nullif(version-1,0),$4,$5,published_at,published_by
             FROM catalog_version WHERE application_id=$1 AND entry_id=$2 AND version=$3 RETURNING id",
        )
        .bind(self.access.app.0)
        .bind(version.entry_id)
        .bind(version.version)
        .bind(i32::try_from(COMPILER_VERSION).map_err(|_| StoreError::LedgerInvariant)?)
        .bind(mapping_digest)
        .fetch_one(&mut *tx)
        .await?;
        query(
            "INSERT INTO catalog_plan_receipt_access
                (application_id,entry_id,version,path_digest,actor_digest,approval_context)
             VALUES ($1,$2,$3,$4,$5,$6)",
        )
        .bind(self.access.app.0)
        .bind(version.entry_id)
        .bind(version.version)
        .bind(&self.access.path)
        .bind(&self.access.actor)
        .bind(context)
        .execute(&mut *tx)
        .await?;
        query(
            "INSERT INTO catalog_publication_source(application_id,receipt_id,root_id,plan_id,revision)
             VALUES ($1,$2,$3,$4,$5)",
        )
        .bind(self.access.app.0)
        .bind(id)
        .bind(self.root)
        .bind(self.plan)
        .bind(self.request.revision)
        .execute(tx)
        .await?;
        Ok(id)
    }
}
