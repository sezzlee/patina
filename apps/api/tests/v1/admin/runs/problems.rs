use super::*;

async fn problems(router: &Router, filters: &str) -> TestResult<Value> {
    let path = format!("/admin/v1/problems?{filters}");
    let reply = call(router, request("GET", &path), None).await?;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.headers["cache-control"], "no-store");
    Ok(reply.json)
}

#[tokio::test]
async fn merged_problems_separate_applications_and_page_after_filtering_calls() -> TestResult {
    use patina_contracts::v1::ProblemCategory::{Environment, Other};
    use patina_store::workflows::{ReportProblemOutcome, report_problem};
    let f = Fixture::new().await?;
    let mut other = Fixture::new().await?;
    let original = claim(&other, submit_in_new_session(&other).await?).await?;
    query("INSERT INTO application_profile(application_id,profile_id) VALUES ($1,$2)")
        .bind(other.app)
        .bind(&f.profile)
        .execute(&f.pool)
        .await?;
    other.profile.clone_from(&f.profile);
    let router = admin(&f);
    let scope = format!("applicationId={}", f.app);
    let first = claim(&f, submit_in_new_session(&f).await?).await?;
    let second = claim(&f, submit_in_new_session(&f).await?).await?;
    let foreign = claim(&other, submit_in_new_session(&other).await?).await?;
    let sample = "<b>Straße closed</b>";
    for (run, path, category, message) in [
        (first, "a", Environment, "  <b>STRASSE\n  closed</b> "),
        (first, "a", Environment, "  <b>STRASSE\n  closed</b> "),
        (first, "b", Environment, "  <b>STRASSE\n  closed</b> "),
        (first, "c", Other, sample),
        (second, "a", Environment, sample),
        (original, "a", Environment, sample),
        (foreign, "a", Environment, sample),
    ] {
        assert!(matches!(
            report_problem(&f.pool, run, path, category, message.into()).await?,
            ReportProblemOutcome::Recorded
        ));
    }
    let all = problems(&router, "category=environment").await?;
    let matching: Vec<_> = all["problems"]
        .as_array()
        .ok_or("missing list")?
        .iter()
        .filter(|row| row["profileId"] == f.profile)
        .collect();
    assert_eq!(matching.len(), 2);
    assert_eq!(matching[0]["applicationId"], json!(other.app));
    assert_eq!(matching[0]["count"], 1);
    let profiles = problems(&router, &format!("applicationId={}", other.app)).await?;
    assert_eq!(
        profiles["problems"][1]["recentRunIds"],
        json!([original.run_id])
    );
    assert_ne!(profiles["problems"][1]["profileId"], f.profile);
    let page = problems(&router, &format!("{scope}&limit=1")).await?;
    let row = &page["problems"][0];
    assert_eq!(row["applicationId"], json!(f.app));
    assert_eq!(row["message"], sample);
    assert_eq!(row["count"], 3);
    assert_eq!(row["recentRunIds"], json!([second.run_id, first.run_id]));
    let before = page["nextBefore"].as_str().ok_or("missing cursor")?;
    let next = problems(&router, &format!("{scope}&before={before}&limit=1")).await?;
    assert_eq!(next["problems"][0]["category"], "other");
    assert!(next["nextBefore"].is_null());
    let last = row["lastSeen"].as_str().ok_or("missing lastSeen")?;
    let filter = format!("{scope}&category=environment");
    let older = problems(&router, &format!("{filter}&createdTo={last}")).await?;
    assert_eq!(older["problems"][0]["count"], 2);
    assert_eq!(older["problems"][0]["firstSeen"], row["firstSeen"]);
    let recent = problems(&router, &format!("{filter}&createdFrom={last}")).await?;
    assert_eq!(recent["problems"][0]["count"], 1);
    assert_eq!(recent["problems"][0]["firstSeen"], last);
    assert_eq!(
        recent["problems"][0]["recentRunIds"],
        json!([second.run_id])
    );
    Ok(())
}

#[tokio::test]
async fn problem_list_rejects_invalid_filters_and_application_keys() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    let path = "/admin/v1/problems";
    let reply = call(&router, f.request("GET", path), None).await?;
    assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
    for filter in [
        "category=unknown",
        "category=other&category=other",
        "applicationId=no",
        "limit=101",
        "before=not-a-cursor",
        "createdFrom=tomorrow",
        "createdFrom=2026-01-01T00:00:00Z&createdTo=2026-01-01T00:00:00Z",
    ] {
        let reply = call(&router, request("GET", &format!("{path}?{filter}")), None).await?;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{filter}");
    }
    Ok(())
}

#[tokio::test]
async fn purging_run_events_also_purges_problem_text() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    let scope = format!("applicationId={}", f.app);
    let id = submit_in_new_session(&f).await?;
    let fence = claim(&f, id).await?;
    patina_store::workflows::report_problem(
        &f.pool,
        fence,
        "report",
        patina_contracts::v1::ProblemCategory::Other,
        "sample".into(),
    )
    .await?;
    assert_eq!(problems(&router, &scope).await?["problems"][0]["count"], 1);
    finish_run(
        &f.pool,
        fence,
        Finished::Succeeded(RunResult::Text {
            text: "done".into(),
            citations: Vec::new(),
        }),
    )
    .await?;
    query(
        "UPDATE run SET finished_at=now()-interval '100 years' WHERE (application_id,id)=($1,$2)",
    )
    .bind(f.app)
    .bind(id)
    .execute(&f.pool)
    .await?;
    assert_eq!(
        patina_store::retention::purge_expired_run_events(&f.pool, Some(ApplicationId(f.app)), 1)
            .await?,
        1
    );
    assert_eq!(problems(&router, &scope).await?["problems"], json!([]));
    let retained: i64 = query_scalar(
        "SELECT count(message) FROM run_problem_call WHERE (application_id,run_id)=($1,$2)",
    )
    .bind(f.app)
    .bind(id)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(retained, 0);
    Ok(())
}
