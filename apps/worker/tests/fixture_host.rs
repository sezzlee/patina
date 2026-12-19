use std::process::Command;

fn startup(host: Option<&str>) -> Result<String, Box<dyn std::error::Error>> {
    // No database, so neither binary can claim work or send provider requests.
    let mut command = Command::new(env!("CARGO_BIN_EXE_patina-worker"));
    command.env_clear();
    if let Some(value) = host {
        command.env("WORKER_EVAL_FIXTURE_HOST", value);
    }
    let output = command.output()?;
    assert!(!output.status.success());
    let mut log = String::from_utf8(output.stdout)?;
    log.push_str(&String::from_utf8(output.stderr)?);
    Ok(log)
}

#[test]
fn only_fixture_builds_read_the_fixture_host_at_startup() -> Result<(), Box<dyn std::error::Error>>
{
    let host = "http://fixture.invalid:18081";
    let configured = startup(Some(host))?;
    assert!(configured.contains("DATABASE_URL"));
    assert!(!configured.contains(host));
    if cfg!(feature = "eval-fixture") {
        assert_eq!(
            configured
                .matches("API-key provider calls go to a fixture host")
                .count(),
            1
        );
        for missing in [None, Some("")] {
            assert!(startup(missing)?.contains("WORKER_EVAL_FIXTURE_HOST"));
        }
    } else {
        assert_eq!(configured, startup(None)?);
        assert_eq!(configured, startup(Some(""))?);
        assert!(!configured.contains("fixture"));
    }
    Ok(())
}

#[test]
fn worker_ignores_retired_timing_settings() -> Result<(), Box<dyn std::error::Error>> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_patina-worker"));
    command
        .env_clear()
        .env("WORKER_EVAL_FIXTURE_HOST", "http://fixture.invalid:18081");
    for name in [
        "POLL",
        "WORKFLOW_POLL",
        "ADMISSION_SAMPLE",
        "ADMISSION_RAMP",
    ] {
        command.env(format!("WORKER_{name}_MS"), "invalid");
    }
    let output = command.output()?;
    assert!(String::from_utf8(output.stderr)?.contains("DATABASE_URL"));
    #[cfg(target_os = "linux")]
    {
        let output = command
            .env("WORKER_ADMISSION_MODE", "resource")
            .env("WORKER_RUN_MEMORY_MIB", "1")
            .output()?;
        let error = String::from_utf8(output.stderr)?;
        assert!(!error.contains("WORKER_ADMISSION_"), "{error}");
        assert!(
            error.contains("DATABASE_URL")
                || error.contains("Admission(Read)")
                || error.contains("Admission(MemoryBudget)"),
            "{error}"
        );
    }
    Ok(())
}
