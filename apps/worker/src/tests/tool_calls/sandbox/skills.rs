use super::*;

#[tokio::test]
async fn skill_with_a_nul_body_returns_a_tool_error_without_counting_a_load() -> TestResult {
    use patina_object_store::ObjectStore as _;
    use patina_store::skills::{
        NewSkillFile, NewSkillVersion, SkillOwner, ensure_skill, record_skill_version, run_skills,
        skill_object_key, skill_usage,
    };
    use sha2::{Digest as _, Sha256};

    let fixture = Fixture::new(None).await?;
    let objects = super::MemoryObjects::default();
    let owner = SkillOwner::Application(fixture.app);
    let skill = ensure_skill(&fixture.pool, owner, "demo")
        .await?
        .ok_or("missing skill")?;
    let bytes = b"---\nname: demo\ndescription: Example skill\n---\nBad\0body";
    patina_tools::skill::SkillPackage::from_files([(
        "SKILL.md".into(),
        bytes::Bytes::from_static(bytes),
    )])?;
    let sha256 = Sha256::digest(bytes).into();
    objects
        .put(
            &skill_object_key(skill, &sha256),
            bytes::Bytes::from_static(bytes),
        )
        .await?;
    record_skill_version(
        &fixture.pool,
        owner,
        &NewSkillVersion {
            name: "demo",
            description: "Example skill",
            manifest: &json!({"name": "demo"}),
            source: &json!({"kind": "upload"}),
            sha256,
            files: &[NewSkillFile {
                path: "SKILL.md",
                sha256,
                size_bytes: i32::try_from(bytes.len())?,
            }],
            make_default: true,
        },
    )
    .await?;
    let run = fixture.enqueue(60_000).await?;
    let claim = fixture.claim().await?;
    let skills = crate::skills::SkillTools::new(
        &fixture.pool,
        Some(&objects),
        fixture.app,
        run,
        run_skills(&fixture.pool, fixture.app, run).await?,
        &claim.harness,
    )
    .ok_or("expected pinned skill")?;
    let catalog = crate::skills::SkillTools::catalog()?;
    let declaration = serde_json::to_string(&catalog.provider_tools())?;
    assert!(!declaration.contains("demo") && !declaration.contains("enum"));
    let tools = crate::gateway::RunTools {
        reporting: None,
        workspace: None,
        gateway: None,
        external: None,
        platform: None,
        skills: Some(&skills),
        delivery: None,
    };
    let provider = ProviderScript::new(
        &catalog,
        [
            Ok(turn(&[("skill-call", "skill", json!({"name":"demo"}))])),
            Ok(Message::assistant().with_text("done")),
        ],
    );
    let (provider_ref, catalog_ref, tools_ref) = (&provider, &catalog, &tools);
    fixture
        .worker()
        .supervise(&claim, &CancellationToken::new(), |agent| async move {
            agent
                .execute_with_tools(ModelSource::ApiKey(provider_ref), catalog_ref, tools_ref)
                .await
        })
        .await;
    assert_eq!(fixture.snapshot(run).await?.status, "succeeded");
    {
        let responses = provider.responses.lock().unwrap();
        assert!(responses[0][0].1);
        assert!(responses[0][0].2.contains("contains a NUL byte"));
    }
    assert_events(&fixture, run, &["failed"]).await?;
    let usage = skill_usage(&fixture.pool, owner, skill)
        .await?
        .ok_or("missing usage")?;
    assert_eq!(usage[0].loaded_runs, 0);
    Ok(())
}

async fn install_invoice_plugin(
    fixture: &Fixture,
    objects: &super::MemoryObjects,
) -> TestResult<(uuid::Uuid, [u8; 32])> {
    use patina_object_store::ObjectStore as _;
    use patina_store::{
        plugins,
        skills::{NewSkillFile, NewSkillVersion, skill_object_key},
    };
    use sha2::{Digest as _, Sha256};
    let mut tx = plugins::begin(
        &fixture.pool,
        fixture.app,
        None,
        &plugins::PluginVersion {
            name: "finance",
            marketplace: "example/catalog",
            repository: "example/tools",
            path: "",
            commit: &"a".repeat(40),
            description: None,
            version: None,
            unsupported: &[],
        },
        &[],
        &[],
    )
    .await?
    .unwrap();
    let files: Vec<_> = SKILL_FILES
        .iter()
        .map(|(path, bytes)| NewSkillFile {
            path,
            sha256: Sha256::digest(bytes).into(),
            size_bytes: i32::try_from(bytes.len()).unwrap(),
        })
        .collect();
    let skill = tx
        .skill(&NewSkillVersion {
            name: "finance:invoice",
            description: "Read invoices.",
            manifest: &json!({"name":"invoice"}),
            source: &json!({}),
            sha256: files[0].sha256,
            files: &files,
            make_default: true,
        })
        .await?
        .unwrap();
    for (file, (_, bytes)) in files.iter().zip(SKILL_FILES) {
        objects
            .put(
                &skill_object_key(skill, &file.sha256),
                bytes::Bytes::from_static(bytes),
            )
            .await?;
    }
    tx.commit().await?;
    Ok((skill, files[1].sha256))
}

#[tokio::test]
async fn rejected_plugin_skill_keeps_standalone_files_and_plugin_text_available() -> TestResult {
    use patina_object_store::ObjectStore as _;
    use patina_store::skills::{
        NewSkillFile, NewSkillVersion, SkillOwner, ensure_skill, record_skill_version, run_skills,
        skill_object_key,
    };
    use sha2::{Digest as _, Sha256};

    let fixture = Fixture::new(None).await?;
    let objects = super::MemoryObjects::default();
    install_invoice_plugin(&fixture, &objects).await?;
    let owner = SkillOwner::Application(fixture.app);
    let id = ensure_skill(&fixture.pool, owner, "invoice")
        .await?
        .ok_or("missing skill")?;
    let (path, bytes) = SKILL_FILES[0];
    let sha256 = Sha256::digest(bytes).into();
    objects
        .put(
            &skill_object_key(id, &sha256),
            bytes::Bytes::from_static(bytes),
        )
        .await?;
    record_skill_version(
        &fixture.pool,
        owner,
        &NewSkillVersion {
            name: "invoice",
            description: "Read invoices.",
            manifest: &json!({"name":"invoice"}),
            source: &json!({"kind":"upload"}),
            sha256,
            files: &[NewSkillFile {
                path,
                sha256,
                size_bytes: i32::try_from(bytes.len())?,
            }],
            make_default: true,
        },
    )
    .await?;
    let run = fixture.enqueue(60_000).await?;
    let fence = fixture.claim().await?.fence;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    let (client, runner) =
        fake_box_tool_client_for(fence, deadline, vec!["standalone", "reject_plugin"], false)
            .await?;
    let client = tokio::sync::Mutex::new(client);
    let tools = patina_worker::box_tools::BoxTools::new(&client, deadline);
    let harness = patina_contracts::admin::HarnessSettings::default();
    let mut skills = crate::skills::SkillTools::new(
        &fixture.pool,
        Some(&objects),
        fixture.app,
        run,
        run_skills(&fixture.pool, fixture.app, run).await?,
        &harness,
    )
    .ok_or("missing skills")?;
    let cancel = CancellationToken::new();
    skills.install(&tools, Some(deadline), &cancel).await;
    let listing = skills.pinned_listing();
    assert!(listing.contains("Skill scripts are unavailable for finance:invoice."));
    assert!(listing.contains("@skills/<name>/"));
    let context = patina_tools::DispatchContext::new(&cancel);
    let patina_tools::DispatchOutcome::Succeeded(text) = skills
        .dispatch("skill", &json!({"name":"finance:invoice"}), &context, None)
        .await
    else {
        return Err("plugin text unavailable".into());
    };
    assert!(text.model.contains("Read the invoice."));
    drop(client);
    runner.await?;
    patina_store::execution::finish_run(&fixture.pool, fence, Finished::Cancelled).await?;
    Ok(())
}

#[tokio::test]
async fn pinned_skill_files_are_sent_once_to_each_box() -> TestResult {
    use patina_object_store::ObjectStore as _;
    use patina_store::skills::{run_skills, skill_object_key};
    let fixture = Fixture::new(None).await?;
    let objects = super::MemoryObjects::default();
    let (skill, script_digest) = install_invoice_plugin(&fixture, &objects).await?;
    fixture.enqueue(60_000).await?;
    let claim = fixture.claim().await?;
    let fence = claim.fence;
    assert_eq!(
        patina_store::execution::renew_lease(&fixture.pool, fence, 30_000).await?,
        patina_store::execution::LeaseState::Active,
    );

    let all_paths: Vec<_> = SKILL_FILES.iter().map(|(path, _)| *path).collect();
    for available in [true, true, false] {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let paths = if available {
            all_paths.clone()
        } else {
            objects
                .delete(&skill_object_key(skill, &script_digest))
                .await?;
            vec!["SKILL.md"]
        };
        let (client, runner) = fake_box_tool_client_for(fence, deadline, paths, false).await?;
        let client = tokio::sync::Mutex::new(client);
        let tools = patina_worker::box_tools::BoxTools::new(&client, deadline);
        let harness = patina_contracts::admin::HarnessSettings::default();
        let mut skills = crate::skills::SkillTools::new(
            &fixture.pool,
            Some(&objects),
            fence.application_id,
            fence.run_id,
            run_skills(&fixture.pool, fence.application_id, fence.run_id).await?,
            &harness,
        )
        .ok_or("expected pinned skills")?;
        skills
            .install(
                &tools,
                Some(deadline),
                &tokio_util::sync::CancellationToken::new(),
            )
            .await;
        let cancellation = CancellationToken::new();
        let context = patina_tools::DispatchContext::new(&cancellation);
        let patina_tools::DispatchOutcome::Succeeded(listing) =
            skills.dispatch("skill", &json!({}), &context, None).await
        else {
            return Err("skill listing failed".into());
        };
        let description = listing.model;
        if available {
            assert!(description.contains("/run/patina/skills/<name>/"));
            assert!(description.contains("finance:invoice"));
            let patina_tools::DispatchOutcome::Succeeded(instructions) = skills
                .dispatch("skill", &json!({"name":"finance:invoice"}), &context, None)
                .await
            else {
                return Err("namespaced skill did not load".into());
            };
            assert!(instructions.model.contains("Read the invoice."));
        } else {
            assert!(
                description.contains("Skill text is available. Skill scripts are unavailable.")
            );
            assert!(!description.contains("/run/patina/skills/"));
        }
        drop(client);
        runner.await?;
    }
    assert_eq!(
        patina_store::execution::finish_run(&fixture.pool, fence, Finished::Cancelled).await?,
        patina_store::execution::FinishState::Finished,
    );
    Ok(())
}
