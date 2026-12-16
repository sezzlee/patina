use patina_contracts::v1::{
    SESSION_FILE_MAX_BYTES, SESSION_FILES_MAX_BYTES, SessionFile, SessionFilePath,
};
use patina_store::{
    retention::delete_pending_session_batch,
    session_files::{
        FileRefusal, begin_session_file_write, list_session_files, next_session_file_cleanup,
        prepare_session_file_upload, session_file_prefix,
    },
    sessions::{RequestSessionDeletionOutcome, request_session_deletion},
};
use sqlx::{query, query_scalar};

use super::common::{Fixture, TestResult};

fn path(value: &str) -> TestResult<SessionFilePath> {
    Ok(SessionFilePath::try_from(value.to_owned())?)
}

#[tokio::test]
async fn session_files_quotas_and_scope() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let pool = &fixture.pool;
    let scope = fixture.scope("tenant");
    let session = fixture.session("tenant").await?;

    for name in ["a", "b"] {
        prepare_session_file_upload(pool, scope, session, path(name)?, SESSION_FILE_MAX_BYTES)
            .await?
            .map_err(|reason| format!("initial upload refused: {reason:?}"))?
            .record([1; 32])
            .await?
            .unwrap();
    }
    let oversized =
        prepare_session_file_upload(pool, scope, session, path("a")?, SESSION_FILE_MAX_BYTES + 1)
            .await?;
    assert_eq!(oversized.err(), Some(FileRefusal::FileBytes));
    let over_total = prepare_session_file_upload(pool, scope, session, path("c")?, 1).await?;
    assert_eq!(over_total.err(), Some(FileRefusal::TotalBytes));
    let conflict = prepare_session_file_upload(pool, scope, session, path("a/b")?, 1).await?;
    assert_eq!(conflict.err(), Some(FileRefusal::PathConflict("a".into())));
    let replacement =
        prepare_session_file_upload(pool, scope, session, path("b")?, SESSION_FILE_MAX_BYTES)
            .await?;
    let (file, old_key) = replacement
        .map_err(|reason| format!("replacement refused: {reason:?}"))?
        .record([2; 32])
        .await?
        .unwrap();
    assert!(old_key.is_some_and(|old| old != file.object_key));
    let listed = list_session_files(pool, scope, session)
        .await?
        .map_err(|reason| format!("list refused: {reason:?}"))?;
    let mut total = 0;
    for file in listed {
        total += usize::try_from(SessionFile::try_from(file)?.size)?;
    }
    assert_eq!(total, SESSION_FILES_MAX_BYTES);

    query(
        "INSERT INTO session_file (application_id, session_id, path, object_key, size, sha256, origin)
         SELECT $1, $2, 'empty-' || n, 'key-' || n, 0, $3, 'application'
         FROM generate_series(1, 198) AS g(n)",
    )
    .bind(fixture.id.0)
    .bind(session.0)
    .bind([0_u8; 32].as_slice())
    .execute(pool)
    .await?;
    let over_count = prepare_session_file_upload(pool, scope, session, path("c")?, 0).await?;
    assert_eq!(over_count.err(), Some(FileRefusal::Count));
    let wrong_scope = list_session_files(pool, fixture.scope("another-tenant"), session).await?;
    assert_eq!(wrong_scope.err(), Some(FileRefusal::NotFound));
    assert!(
        begin_session_file_write(pool, scope, session)
            .await?
            .map_err(|reason| format!("file write refused: {reason:?}"))?
            .remove(&path("a")?)
            .await?
            .is_ok()
    );
    assert!(
        prepare_session_file_upload(pool, scope, session, path("c")?, 1)
            .await?
            .is_ok()
    );
    Ok(())
}

#[tokio::test]
async fn session_files_deletion_waits_for_prefix_cleanup_even_without_file_rows() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let pool = &fixture.pool;
    let app = fixture.id;
    let scope = fixture.scope("tenant");
    let pending = fixture.session("tenant").await?;
    let legacy = fixture.session("tenant").await?;
    let unmarked = fixture.session("tenant").await?;
    let upload = prepare_session_file_upload(pool, scope, pending, path("unfinished")?, 1)
        .await?
        .map_err(|reason| format!("upload preparation refused: {reason:?}"))?;
    let prefix = session_file_prefix(app, pending);
    assert!(upload.object_key().starts_with(&prefix));
    drop(upload);
    query(
        "UPDATE session SET session_file_prefix_pending = NULL WHERE application_id = $1 AND id = $2",
    )
    .bind(app.0)
    .bind(legacy.0)
    .execute(pool)
    .await?;
    for session in [pending, legacy] {
        assert_eq!(
            request_session_deletion(pool, scope, session).await?,
            RequestSessionDeletionOutcome::Accepted
        );
    }
    assert!(!delete_pending_session_batch(pool, Some(app), 10, 10).await?);
    let cleanup = next_session_file_cleanup(pool, Some(app), None)
        .await?
        .ok_or("pending prefix was not selected")?;
    assert_eq!(cleanup.prefix(), prefix);
    // The worker can stall indefinitely in delete_prefix with this handle.
    let retry = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        request_session_deletion(pool, scope, pending),
    )
    .await??;
    assert_eq!(retry, RequestSessionDeletionOutcome::Accepted);
    drop(cleanup);
    assert!(!delete_pending_session_batch(pool, Some(app), 10, 10).await?);
    let cleanup = next_session_file_cleanup(pool, Some(app), None)
        .await?
        .ok_or("pending prefix was not selected for retry")?;
    assert_eq!(cleanup.prefix(), prefix);
    cleanup.finish().await?;
    let cleanup = next_session_file_cleanup(pool, Some(app), None)
        .await?
        .ok_or("legacy prefix was not selected")?;
    assert_eq!(cleanup.prefix(), session_file_prefix(app, legacy));
    cleanup.finish().await?;
    while delete_pending_session_batch(pool, Some(app), 10, 10).await? {}
    let remaining: Vec<uuid::Uuid> =
        query_scalar("SELECT id FROM session WHERE application_id = $1 AND id IN ($2, $3, $4)")
            .bind(app.0)
            .bind(pending.0)
            .bind(legacy.0)
            .bind(unmarked.0)
            .fetch_all(pool)
            .await?;
    assert_eq!(remaining, [unmarked.0]);
    Ok(())
}
