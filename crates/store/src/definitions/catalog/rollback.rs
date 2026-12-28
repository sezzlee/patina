use super::{
    CatalogKind, Invalid, NotFound, PublicationStart, Publisher, Refusal, Refused, Result,
    canonical_digest, lock_publication, read_version,
};
use patina_contracts::{
    ApplicationId,
    v1::{CatalogRollbackReceipt, CatalogRollbackResult, RollbackCatalogWorkflow},
};
use sqlx::{PgPool, Postgres, Transaction, query, query_scalar, types::Json};
use uuid::Uuid;

pub async fn rollback(
    pool: &PgPool,
    app: ApplicationId,
    id: Uuid,
    key: &str,
    author: Publisher,
    request: &RollbackCatalogWorkflow,
) -> Result<CatalogRollbackResult> {
    let mut tx = pool.begin().await?;
    let result = rollback_in(&mut tx, app, id, key, author, request).await?;
    tx.commit().await?;
    Ok(result)
}

pub(super) async fn rollback_in(
    tx: &mut Transaction<'_, Postgres>,
    app: ApplicationId,
    id: Uuid,
    key: &str,
    author: Publisher,
    request: &RollbackCatalogWorkflow,
) -> Result<CatalogRollbackResult> {
    if !request
        .expected_source_digest
        .strip_prefix("sha256:")
        .is_some_and(|hex| {
            hex.len() == 64
                && hex
                    .bytes()
                    .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
        })
    {
        return Err(Refused(Invalid));
    }
    let digest = canonical_digest("catalog-rollback/v1", &(id, request))?;
    let version =
        match lock_publication(tx, app, key, author, super::RequestDigest::Exact(digest)).await? {
            PublicationStart::Replay(version) => version,
            PublicationStart::Fresh(pending) => {
                let entry = pending
                    .lock_entry(
                        id,
                        CatalogKind::Workflow,
                        Some(request.expected_latest_version),
                    )
                    .await?;
                let source =
                    i32::try_from(request.source_version.get()).map_err(|_| Refused(NotFound))?;
                let historical = read_version(entry.pending.tx, app, id, source).await?;
                if source >= entry.latest || historical.digest != request.expected_source_digest {
                    return Err(Refused(Refusal::Conflict));
                }
                let prepared = entry.prepare(historical.body).await?;
                if prepared.completed().digest != historical.digest {
                    return Err(Refused(Refusal::Conflict));
                }
                let version = prepared.append().await?;
                query(
                    "INSERT INTO catalog_publication_receipt
                    (application_id,entry_id,version,operation,approved_definition_digest,
                     previous_version,rollback_source_version,published_at,approved_by)
                 SELECT application_id,entry_id,version,'rollback',definition_digest,
                        version-1,$4,published_at,published_by
                 FROM catalog_version WHERE application_id=$1 AND entry_id=$2 AND version=$3",
                )
                .bind(app.0)
                .bind(id)
                .bind(version.version)
                .bind(source)
                .execute(&mut **tx)
                .await?;
                version
            }
        };
    let Json(receipt) = query_scalar::<_, Json<CatalogRollbackReceipt>>(
        "SELECT jsonb_build_object('id',id,'previousVersion',previous_version,
                  'rollbackSourceVersion',rollback_source_version,
                  'approvedDefinitionDigest',approved_definition_digest)
         FROM catalog_publication_receipt
         WHERE application_id=$1 AND entry_id=$2 AND version=$3 AND operation='rollback'",
    )
    .bind(app.0)
    .bind(id)
    .bind(version.version)
    .fetch_one(&mut **tx)
    .await?;
    Ok(CatalogRollbackResult { version, receipt })
}
