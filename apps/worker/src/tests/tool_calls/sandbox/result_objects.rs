use super::*;

#[tokio::test]
async fn session_files_cleanup_deletes_published_result_objects() -> TestResult {
    use patina_object_store::ObjectStore;
    use patina_store::{
        execution::{Finished, finish_run},
        retention::delete_pending_session_batch,
        run_results::{PublishResult, StageResult, publish, stage},
        run_steps::{StepKind, append},
        sessions::{RequestSessionDeletionOutcome, request_session_deletion},
    };
    let fixture = Fixture::new(None).await?;
    fixture.enqueue(60_000).await?;
    let claim = fixture.claim().await?;
    let (run, session) = (claim.fence, claim.session_id);
    let objects = MemoryObjects::default();
    let name = format!("{}-4294967297.stdout", run.run_id.0);
    let StageResult::Staged(key) = stage(&fixture.pool, run, session, &name, 1, &[1; 32]).await?
    else {
        return Err("result was not staged".into());
    };
    objects.put(&key, bytes::Bytes::from_static(b"x")).await?;
    assert_eq!(
        publish(&fixture.pool, run, session, &name).await?,
        PublishResult::Published
    );
    let intent:bool=query_scalar("SELECT EXISTS(SELECT FROM session_file_upload WHERE application_id=$1 AND session_id=$2 AND object_key=$3)")
        .bind(fixture.app.0).bind(session.0).bind(&key).fetch_one(&fixture.pool).await?;
    assert!(!intent);
    append(
        &fixture.pool,
        run,
        StepKind::ToolResult,
        &json!({"path": format!("@results/{name}")}),
    )
    .await?;
    finish_run(&fixture.pool, run, Finished::Cancelled).await?;
    assert_eq!(
        request_session_deletion(&fixture.pool, fixture.scope(), session).await?,
        RequestSessionDeletionOutcome::Accepted
    );
    let application = Some(fixture.app);
    assert!(!delete_pending_session_batch(&fixture.pool, application, 10, 10).await?);
    assert!(objects.get(&key).await?.is_some());
    crate::session_files::clean_prefixes(&fixture.pool, application, &objects, 10).await?;
    while delete_pending_session_batch(&fixture.pool, application, 10, 10).await? {}
    assert!(objects.get(&key).await?.is_none());
    let remains: bool =
        query_scalar("SELECT EXISTS (SELECT FROM session WHERE (application_id, id) = ($1, $2))")
            .bind(fixture.app.0)
            .bind(session.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert!(!remains);
    Ok(())
}

#[tokio::test]
async fn legacy_parked_results_are_readable_in_the_next_box() -> TestResult {
    use crate::parked_results::{ParkedResults, SavedResult, rewrite_paths};
    use patina_object_store::ObjectStore;

    let (fixture, claim) = claim_box_tool_run("full").await?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let objects = MemoryObjects::default();
    let cancellation = tokio_util::sync::CancellationToken::new();

    let old_path = format!("@results/{}-1.json", Uuid::now_v7());
    let key = format!(
        "sessions/{}/{}/results/{}/{}",
        fixture.app.0,
        claim.session_id.0,
        claim.fence.run_id.0,
        Uuid::now_v7()
    );
    objects
        .put(&key, gateway_result_fixture().into_bytes().into())
        .await?;
    let saved = [SavedResult {
        path: old_path.clone(),
        key,
    }];

    let (second, second_runner) =
        fake_box_tool_client_for(claim.fence, deadline, vec!["deliver_result"], false).await?;
    let second = tokio::sync::Mutex::new(second);
    let second_tools = patina_worker::box_tools::BoxTools::new(&second, deadline);
    let Ok(paths) = ParkedResults {
        tools: &second_tools,
        objects: &objects,
        cancellation: &cancellation,
    }
    .restore(&saved)
    .await
    else {
        return Err("the kept result was not delivered again".into());
    };
    let new_path = paths
        .get(&old_path)
        .ok_or("the old path was not restored")?;
    assert_ne!(new_path, &old_path);
    assert_eq!(
        objects.0.lock().unwrap().len(),
        1,
        "a second worker can restore after lease loss"
    );

    let mut message = json!({"content": [
        {"type": "text", "text": format!("{{\"path\":\"{old_path}\"}}")},
        {"type": "thinking", "thinking": old_path.clone(), "signature": "signed"},
    ]});
    rewrite_paths(&mut message, &paths);
    assert_eq!(
        message["content"][0]["text"],
        format!("{{\"path\":\"{new_path}\"}}")
    );
    assert_eq!(message["content"][1]["thinking"], old_path.as_str());
    second_runner.abort();
    Ok(())
}

#[tokio::test]
async fn late_result_put_is_cleaned_after_session_removal() -> TestResult {
    use patina_object_store::ObjectStore;
    use patina_store::{
        execution::release_for_recovery,
        retention::delete_pending_session_batch,
        run_results::{StageResult, stage},
        sessions::{RequestSessionDeletionOutcome, request_session_deletion},
    };
    let f = Fixture::new(None).await?;
    let id = f.enqueue(60_000).await?;
    let claim = f.claim().await?;
    let objects = MemoryObjects::default();
    let StageResult::Staged(key) = stage(
        &f.pool,
        claim.fence,
        claim.session_id,
        "result",
        1,
        &[1; 32],
    )
    .await?
    else {
        return Err("not staged".into());
    };
    request_run_cancel(&f.pool, f.scope(), id).await?;
    release_for_recovery(&f.pool, claim.fence).await?;
    recover_expired_runs(&f.pool, Some(f.app)).await?;
    assert_eq!(
        request_session_deletion(&f.pool, f.scope(), claim.session_id).await?,
        RequestSessionDeletionOutcome::Accepted
    );
    crate::session_files::clean_prefixes(&f.pool, Some(f.app), &objects, 10).await?;
    while delete_pending_session_batch(&f.pool, Some(f.app), 10, 10).await? {}
    assert_eq!(
        patina_store::sessions::find_session_deletion_receipt(&f.pool, f.scope(), claim.session_id)
            .await?,
        Some(patina_contracts::v1::SessionDeletionState::Removed)
    );
    objects.put(&key, bytes::Bytes::from_static(b"x")).await?;
    crate::session_files::clean_prefixes(&f.pool, Some(f.app), &objects, 10).await?;
    assert!(objects.get(&key).await?.is_none());
    Ok(())
}
