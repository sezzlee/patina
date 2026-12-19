#[test]
fn api_ignores_retired_event_poll_setting() -> Result<(), Box<dyn std::error::Error>> {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_patina-api"))
        .env_clear()
        .env("DATABASE_URL", "postgres://localhost/test")
        .env(concat!("EVENT_", "POLL_MS"), "invalid")
        .env("ADMIN_API_KEY", "short")
        .output()?;
    assert!(!output.status.success());
    assert!(String::from_utf8(output.stdout)?.contains("ADMIN_API_KEY"));
    Ok(())
}
