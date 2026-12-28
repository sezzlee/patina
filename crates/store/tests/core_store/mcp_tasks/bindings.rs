use super::*;

#[tokio::test]
async fn a_task_id_sealed_for_one_run_does_not_open_for_another() -> TestResult {
    let (
        Running {
            fixture,
            run,
            server,
        },
        _,
    ) = parked(4).await?;
    let session = fixture.session("thief").await?;
    submit(&fixture, session, "thief", &[selection(server, None)]).await?;
    let thief = claimed(&fixture).await?.fence;
    assert_eq!(
        park(&fixture.pool, thief, parking(server, Uuid::now_v7(), None)).await?,
        Parked::Parked
    );
    query(
        "UPDATE run_mcp_task SET sealed_task_id = (SELECT sealed_task_id FROM run_mcp_task
                                                   WHERE (application_id, run_id) = ($1, $2))
         WHERE (application_id, run_id) = ($1, $3)",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .bind(thief.run_id.0)
    .execute(&fixture.pool)
    .await?;
    let remaining = only_claim(&fixture, "a").await?;
    assert_eq!(remaining.run_id, run.run_id);
    assert_eq!(status(&fixture, thief).await?, "failed");
    Ok(())
}

#[tokio::test]
async fn a_claimed_task_reaches_its_server_only_at_the_address_it_was_created_at() -> TestResult {
    let (
        Running {
            fixture, server, ..
        },
        _,
    ) = parked(4).await?;
    let claim = only_claim(&fixture, "a").await?;
    let TaskServerLookup::Available(found) = task_server(&fixture.pool, &claim, "a").await? else {
        return Err("the claimed task should reach its server".into());
    };
    assert_eq!(found.url, "https://mcp.example.com/mcp");
    assert!(matches!(
        task_server(&fixture.pool, &claim, "b").await?,
        TaskServerLookup::Stale
    ));
    query("UPDATE mcp_server SET url = 'https://moved.example.com/mcp' WHERE (application_id, id) = ($1, $2)")
        .bind(fixture.id.0)
        .bind(server)
        .execute(&fixture.pool)
        .await?;
    assert!(matches!(
        task_server(&fixture.pool, &claim, "a").await?,
        TaskServerLookup::Stale
    ));
    Ok(())
}
