//! Read-only preflight against schema 0150 or later. Includes optional split blockers without running migrations.
use std::process::ExitCode;

#[tokio::main]
async fn main() -> Result<ExitCode, Box<dyn std::error::Error>> {
    let pool = patina_store::connect(&std::env::var("DATABASE_URL")?).await?;
    let report = patina_store::admin::readiness::check(&pool).await?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(
        if report.fleet_ready && report.applications.iter().all(|a| a.blockers.is_empty()) {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        },
    )
}
