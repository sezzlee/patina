use patina_contracts::{ApplicationId, RunId};
use patina_store::{
    execution::{LeaseState, WorkerRegistration, release_for_recovery},
    run_steps::{AppendStep, LoadSteps, load},
    runs::{AcceptRunOutcome, accept_run, accept_run_in_transaction},
    skills::{
        DefaultWrite, NewSkillFile, NewSkillVersion, PinRefusal, RUN_SKILLS_MAX, SharingWrite,
        SkillDeletion, SkillOwner, VersionWrite, delete_skill, list_skills, record_skill_result,
        record_skill_version, run_skill_file, run_skills, select_run_skills, set_default_version,
        set_shared_skill, skill_object_key, skill_usage,
    },
    test_support::claim_run,
};
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

use super::common::{Fixture, TestResult};

async fn upload(
    pool: &PgPool,
    owner: SkillOwner,
    name: &str,
    digest: u8,
    make_default: bool,
) -> TestResult<VersionWrite> {
    let files = [NewSkillFile {
        path: "SKILL.md",
        sha256: [digest; 32],
        size_bytes: 10,
    }];
    Ok(record_skill_version(
        pool,
        owner,
        &NewSkillVersion {
            name,
            description: &format!("{name} v{digest}"),
            manifest: &json!({}),
            source: &json!({"kind": "upload"}),
            sha256: [digest; 32],
            files: &files,
            make_default,
        },
    )
    .await?)
}

fn created(write: VersionWrite) -> TestResult<(Uuid, i32)> {
    match write {
        VersionWrite::Created { skill, version } => Ok((skill, version)),
        other => Err(format!("expected a new version, got {other:?}").into()),
    }
}

async fn run(fixture: &Fixture) -> TestResult<RunId> {
    let session = fixture.session("tenant").await?;
    let input = json!({"text": "hi"});
    let admission = fixture.admission(session, "skills", &[7; 32], &input);
    let AcceptRunOutcome::Accepted(accepted) = accept_run(&fixture.pool, &admission).await? else {
        return Err("expected an accepted run".into());
    };
    Ok(accepted.run.id)
}

async fn select(
    pool: &PgPool,
    app: ApplicationId,
    selection: &[String],
) -> TestResult<Result<(), PinRefusal>> {
    let mut tx = pool.begin().await?;
    let outcome = select_run_skills(&mut tx, app, Some(selection))
        .await?
        .map(drop);
    tx.rollback().await?;
    Ok(outcome)
}

#[tokio::test]
async fn deleting_a_skill_waits_for_an_in_flight_run_pin() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let pool = &fixture.pool;
    let owner = SkillOwner::Application(fixture.id);
    let (skill, _) = created(upload(pool, owner, "invoice", 1, true).await?)?;
    let session = fixture.session("tenant").await?;
    let input = json!({"text": "hi"});
    let admission = fixture.admission(session, "pin-race", &[7; 32], &input);
    let mut pin = pool.begin().await?;
    let AcceptRunOutcome::Accepted(_) = accept_run_in_transaction(&mut pin, &admission).await?
    else {
        return Err("expected an accepted run".into());
    };

    let deletion = delete_skill(pool, owner, skill);
    tokio::pin!(deletion);
    tokio::select! {
        result = &mut deletion => return Err(format!("delete completed before pin commit: {:?}", result?).into()),
        result = super::wait_for_row_waiters(&mut pin, 1) => result?,
    }
    pin.commit().await?;
    assert_eq!(deletion.await?, SkillDeletion::InUse);
    Ok(())
}

#[tokio::test]
async fn skill_versions_are_immutable_and_owned() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let other = Fixture::new(4, None).await?;
    let pool = &fixture.pool;
    let owner = SkillOwner::Application(fixture.id);

    let (skill, first) = created(upload(pool, owner, "report", 1, false).await?)?;
    assert_eq!(
        upload(pool, owner, "report", 1, false).await?,
        VersionWrite::Existing {
            skill,
            version: first
        }
    );
    let (same, second) = created(upload(pool, owner, "report", 2, false).await?)?;
    assert_eq!((same, first, second), (skill, 1, 2));
    assert!(
        upload(pool, owner, "Not-Valid", 3, false).await.is_err(),
        "the schema refuses names outside the standard"
    );

    let listed = list_skills(pool, owner).await?;
    assert_eq!(listed.len(), 1);
    assert_eq!(
        (listed[0].default_version, listed[0].latest_version),
        (None, Some(2))
    );

    let foreign = SkillOwner::Application(other.id);
    assert!(list_skills(pool, foreign).await?.is_empty());
    assert_eq!(
        set_default_version(pool, foreign, skill, Some(1)).await?,
        DefaultWrite::SkillNotFound
    );
    assert_eq!(
        set_default_version(pool, owner, skill, Some(9)).await?,
        DefaultWrite::VersionNotFound
    );
    assert_eq!(
        set_default_version(pool, owner, skill, Some(1)).await?,
        DefaultWrite::Saved
    );
    assert_eq!(
        delete_skill(pool, foreign, skill).await?,
        SkillDeletion::NotFound
    );
    assert_eq!(
        delete_skill(pool, owner, skill).await?,
        SkillDeletion::Deleted
    );
    assert!(list_skills(pool, owner).await?.is_empty());
    let missing = SkillOwner::Application(ApplicationId(Uuid::now_v7()));
    assert_eq!(
        upload(pool, missing, "gone", 1, true).await?,
        VersionWrite::OwnerNotFound
    );
    Ok(())
}

#[tokio::test]
async fn skill_usage_counts_first_loads_and_pins_in_their_own_windows() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let other = Fixture::new(4, None).await?;
    let pool = &fixture.pool;
    let owner = SkillOwner::Application(fixture.id);
    let name = "usage";
    let (skill, _) = created(upload(pool, owner, name, 1, true).await?)?;
    let late_load = run(&fixture).await?;
    let expired_load = run(&fixture).await?;
    let pin_only = run(&fixture).await?;

    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 4,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(pool, 60_000).await?;
    let mut claims = std::collections::HashMap::new();
    for _ in 0..3 {
        let claim = claim_run(pool, &worker, Some(fixture.id), 60_000, 120_000)
            .await?
            .ok_or("run was not claimed")?;
        claims.insert(claim.fence.run_id, claim.fence);
    }
    let payload = json!({"index": 0, "block": {"type": "toolResponse"}});
    let stale = claims[&pin_only];
    assert_eq!(release_for_recovery(pool, stale).await?, LeaseState::Active);
    assert_eq!(
        record_skill_result(pool, stale, name, &payload).await?,
        AppendStep::FenceLost
    );
    for id in [late_load, expired_load] {
        sqlx::query(
            "UPDATE run SET created_at = now() - interval '31 days'
             WHERE application_id = $1 AND id = $2",
        )
        .bind(fixture.id.0)
        .bind(id.0)
        .execute(pool)
        .await?;
        assert_eq!(
            record_skill_result(pool, claims[&id], name, &payload).await?,
            AppendStep::Committed
        );
        let LoadSteps::Active(steps) = load(pool, claims[&id]).await? else {
            return Err("expected a live claim".into());
        };
        assert!(
            steps
                .iter()
                .any(|step| step.kind == "tool_result" && step.payload == payload)
        );
    }
    sqlx::query(
        "UPDATE run_skill SET loaded_at = now() - interval '31 days'
         WHERE application_id = $1 AND run_id = $2 AND skill_id = $3",
    )
    .bind(fixture.id.0)
    .bind(expired_load.0)
    .bind(skill)
    .execute(pool)
    .await?;

    let initial = skill_usage(pool, owner, skill)
        .await?
        .ok_or("missing skill")?;
    assert_eq!(initial.len(), 1);
    assert_eq!((initial[0].pinned_runs, initial[0].loaded_runs), (1, 1));
    assert!(initial[0].last_loaded_at.is_some());
    for id in [late_load, expired_load] {
        assert_eq!(
            record_skill_result(pool, claims[&id], name, &payload).await?,
            AppendStep::Committed
        );
    }
    assert_eq!(skill_usage(pool, owner, skill).await?, Some(initial));

    created(upload(pool, owner, name, 2, true).await?)?;
    run(&fixture).await?;
    let versions = skill_usage(pool, owner, skill)
        .await?
        .ok_or("missing skill")?;
    assert_eq!(
        versions
            .iter()
            .map(|v| (
                v.version,
                v.pinned_runs,
                v.loaded_runs,
                v.last_loaded_at.is_some()
            ))
            .collect::<Vec<_>>(),
        [(2, 1, 0, false), (1, 1, 1, true)]
    );
    assert!(
        skill_usage(pool, SkillOwner::Application(other.id), skill)
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn runs_pin_the_skills_their_application_can_see() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let pool = &fixture.pool;
    let app = fixture.id;
    let owner = SkillOwner::Application(app);
    let suffix = Uuid::now_v7().simple().to_string();
    let shared = |label: &str| format!("{label}-{suffix}");

    let invoice = shared("invoice");
    let (own, _) = created(upload(pool, owner, &invoice, 1, true).await?)?;
    created(upload(pool, owner, "unpublished", 1, false).await?)?;
    let (hidden_by_own, _) = created(upload(pool, SkillOwner::Shared, &invoice, 9, true).await?)?;
    let (enabled, _) = created(upload(pool, SkillOwner::Shared, &shared("excel"), 1, true).await?)?;
    created(upload(pool, SkillOwner::Shared, &shared("disabled"), 1, true).await?)?;
    assert_eq!(
        set_shared_skill(pool, app, own, true).await?,
        SharingWrite::SkillNotFound
    );
    for skill in [hidden_by_own, enabled] {
        assert_eq!(
            set_shared_skill(pool, app, skill, true).await?,
            SharingWrite::Saved
        );
    }

    let all = run(&fixture).await?;
    created(upload(pool, owner, &invoice, 2, true).await?)?;
    let catalog = run_skills(pool, app, all).await?;
    let pinned: Vec<_> = catalog
        .iter()
        .map(|skill| (skill.name.as_str(), skill.version))
        .collect();
    assert_eq!(
        pinned,
        [(shared("excel").as_str(), 1), (invoice.as_str(), 1)]
    );
    assert_eq!(catalog[1].skill_id, own);
    assert_eq!(catalog[1].description, format!("{invoice} v1"));

    let file = run_skill_file(pool, app, all, &invoice, "SKILL.md")
        .await?
        .ok_or("pinned file missing")?;
    assert_eq!(file.object_key, skill_object_key(own, &[1; 32]));
    assert!(
        run_skill_file(pool, app, all, &invoice, "other.md")
            .await?
            .is_none()
    );
    let other = Fixture::new(4, None).await?;
    assert!(
        run_skill_file(pool, other.id, all, &invoice, "SKILL.md")
            .await?
            .is_none()
    );

    assert_eq!(
        select(pool, app, &["unpublished".to_owned()]).await?,
        Err(PinRefusal::Unknown("unpublished".into()))
    );
    let too_many: Vec<String> = (0..=RUN_SKILLS_MAX).map(|n| format!("s{n}")).collect();
    assert_eq!(
        select(pool, app, &too_many).await?,
        Err(PinRefusal::TooMany)
    );
    assert_eq!(
        select(pool, app, std::slice::from_ref(&invoice)).await?,
        Ok(())
    );

    let later = run(&fixture).await?;
    let catalog = run_skills(pool, app, later).await?;
    let invoice_version = catalog
        .iter()
        .find(|skill| skill.name == invoice)
        .map(|skill| skill.version);
    assert_eq!(invoice_version, Some(2));

    assert_eq!(
        delete_skill(pool, owner, own).await?,
        SkillDeletion::InUse,
        "an unfinished run pins it"
    );
    sqlx::query(
        "UPDATE run SET status = 'cancelled', finished_at = now() WHERE application_id = $1",
    )
    .bind(app.0)
    .execute(pool)
    .await?;
    assert_eq!(
        delete_skill(pool, owner, own).await?,
        SkillDeletion::Deleted,
        "finished runs do not hold a skill"
    );
    Ok(())
}

#[tokio::test]
async fn plugin_ownership_and_pins_protect_the_whole_installation() -> TestResult {
    use patina_contracts::admin::PluginSetup;
    use patina_store::{
        gateway::external,
        plugins::{self, PluginWrite},
    };
    let fixture = Fixture::new(4, None).await?;
    let pool = &fixture.pool;
    let app = fixture.id;
    let owner = SkillOwner::Application(app);
    let name = "finance:invoice";
    assert_eq!(
        patina_store::skills::ensure_skill(pool, owner, name).await?,
        None
    );
    let version = plugins::PluginVersion {
        name: "finance",
        marketplace: "example/catalog",
        repository: "example/tools",
        path: "",
        commit: &"a".repeat(40),
        description: None,
        version: None,
        unsupported: &[],
    };
    let mut tx = plugins::begin(pool, app, None, &version, &[], &[])
        .await?
        .map_err(|e| format!("{e:?}"))?;
    let skill = tx
        .skill(&NewSkillVersion {
            name,
            description: "Read invoices.",
            manifest: &json!({}),
            source: &json!({}),
            sha256: [1; 32],
            files: &[],
            make_default: true,
        })
        .await?
        .map_err(|e| format!("{e:?}"))?;
    let server = Uuid::now_v7();
    assert_eq!(
        tx.server(&plugins::Server {
            id: server,
            key: "pay",
            name: "pay",
            url: "https://example.com/mcp",
            headers: &[],
            status: PluginSetup::Enabled,
            redirect_uri: None,
            oauth: None
        })
        .await?,
        PluginWrite::Saved
    );
    tx.commit().await?;
    let plugin = plugins::list(pool, app, None)
        .await?
        .pop()
        .ok_or("missing plugin")?;
    let other = Fixture::new(4, None).await?;
    assert_eq!(
        plugins::uninstall(pool, other.id, &plugin).await?,
        PluginWrite::NotFound
    );
    assert_eq!(
        delete_skill(pool, owner, skill).await?,
        SkillDeletion::OwnedByPlugin
    );
    assert_eq!(
        external::delete_server(pool, app, server).await?,
        external::ServerDeletion::OwnedByPlugin
    );
    assert_eq!(
        upload(pool, owner, name, 2, true).await?,
        VersionWrite::ReservedName
    );
    let pinned = run(&fixture).await?;
    assert_eq!(run_skills(pool, app, pinned).await?[0].name, name);
    assert_eq!(
        plugins::uninstall(pool, app, &plugin).await?,
        PluginWrite::SkillInUse(name.into())
    );
    assert_eq!(plugins::list(pool, app, None).await?, [plugin]);
    Ok(())
}
