//! One database per nextest process, reused by all its fixtures.

use std::env;

use sha2::{Digest, Sha256};
use sqlx::{
    AssertSqlSafe, Connection as _, PgConnection, postgres::PgAdvisoryLock, query, query_scalar,
};
use tokio::sync::OnceCell;
use url::Url;

use crate::database::migrations::{MIGRATOR, migrate_connection};

#[derive(Debug, thiserror::Error)]
pub enum SetupError {
    #[error("run PostgreSQL tests with cargo nextest because cargo test shares a process")]
    MissingNextestSlot,
    #[error("specify the base database in the TEST_DATABASE_URL path")]
    InvalidUrl,
    #[error("cannot mix empty and migrated database fixtures in one test")]
    MixedFixtures,
    #[error("test database setup failed")]
    Database(#[from] sqlx::Error),
    #[error("test template migration failed")]
    Migration(#[from] sqlx::migrate::MigrateError),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Schema {
    Migrated,
    Empty,
}

/// Return the migrated database URL for this test.
pub async fn url() -> Result<&'static str, SetupError> {
    database(Schema::Migrated).await
}

/// Return an empty database for tests that apply the first migration themselves.
pub async fn empty_url() -> Result<&'static str, SetupError> {
    database(Schema::Empty).await
}

async fn database(schema: Schema) -> Result<&'static str, SetupError> {
    static DATABASE: OnceCell<(Schema, String)> = OnceCell::const_new();
    let (initialized, url) = DATABASE.get_or_try_init(|| prepare(schema)).await?;
    if *initialized != schema {
        return Err(SetupError::MixedFixtures);
    }
    Ok(url)
}

async fn prepare(schema: Schema) -> Result<(Schema, String), SetupError> {
    let slot: u32 = env::var("NEXTEST_TEST_GLOBAL_SLOT")
        .map_err(|_| SetupError::MissingNextestSlot)?
        .parse()
        .map_err(|_| SetupError::MissingNextestSlot)?;
    let base_url = env::var("TEST_DATABASE_URL").map_err(|_| SetupError::InvalidUrl)?;
    let mut url = Url::parse(&base_url).map_err(|_| SetupError::InvalidUrl)?;
    if url.path().trim_matches('/').is_empty() || url.query_pairs().any(|(k, _)| k == "dbname") {
        return Err(SetupError::InvalidUrl);
    }
    let mut admin = PgConnection::connect(url.as_str()).await?;
    let base: String = query_scalar("SELECT current_database()")
        .fetch_one(&mut admin)
        .await?;
    // The longest suffix uses 41 bytes. Hash the full name even when the label is truncated.
    let label: String = base
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
        .take(22)
        .collect();
    let prefix = format!(
        "{label}_pt_{}",
        hex::encode(&Sha256::digest(base.as_bytes())[..8])
    );
    let name = format!("{prefix}_slot_{slot}");
    let source = match schema {
        Schema::Migrated => {
            let mut guard = PgAdvisoryLock::new("patina-store test template")
                .acquire(&mut admin)
                .await?;
            let template = template(guard.as_mut(), &mut url, &prefix).await?;
            guard.release_now().await?;
            template
        }
        Schema::Empty => "template0".to_owned(),
    };
    // PostgreSQL can still be copying a slot after nextest kills its previous client.
    let mut guard = PgAdvisoryLock::new(&name).acquire(admin).await?;
    replace(guard.as_mut(), &name, &source).await?;
    guard.release_now().await?.close().await?;
    url.set_path(&name);
    Ok((schema, url.into()))
}

async fn replace(admin: &mut PgConnection, name: &str, source: &str) -> Result<(), sqlx::Error> {
    // The exact hashed slot and staging names are reserved. A separate ownership
    // marker could be missing if the client died during CREATE DATABASE.
    query(AssertSqlSafe(format!(
        r#"DROP DATABASE IF EXISTS "{name}" WITH (FORCE)"#
    )))
    .execute(&mut *admin)
    .await?;
    query(AssertSqlSafe(format!(
        r#"CREATE DATABASE "{name}" TEMPLATE "{source}" STRATEGY file_copy"#
    )))
    .execute(admin)
    .await?;
    Ok(())
}

async fn template(
    admin: &mut PgConnection,
    url: &mut Url,
    prefix: &str,
) -> Result<String, SetupError> {
    let mut digest = Sha256::new();
    for migration in MIGRATOR.iter() {
        digest.update(migration.version.to_be_bytes());
        digest.update(migration.checksum.as_ref());
    }
    let stem = format!("{prefix}_tpl_");
    let name = format!("{stem}{}", hex::encode(&digest.finalize()[..8]));

    let templates: Vec<String> = query_scalar(
        "SELECT datname FROM pg_database WHERE starts_with(datname, $1) AND NOT datallowconn
           AND substring(datname FROM length($1) + 1) COLLATE \"C\" ~ '^[0-9a-f]{16}$'",
    )
    .bind(&stem)
    .fetch_all(&mut *admin)
    .await?;
    if !templates.contains(&name) {
        let building = format!("{prefix}_building");
        replace(admin, &building, "template0").await?;
        url.set_path(&building);
        let mut conn = PgConnection::connect(url.as_str()).await?;
        migrate_connection(&mut conn).await?;
        conn.close().await?;

        // Publish only a fully migrated, disconnected database. A crash leaves
        // the staging name for the next builder to replace.
        query(AssertSqlSafe(format!(
            r#"ALTER DATABASE "{building}" ALLOW_CONNECTIONS false"#
        )))
        .execute(&mut *admin)
        .await?;
        for old in templates {
            query(AssertSqlSafe(format!(r#"DROP DATABASE "{old}""#)))
                .execute(&mut *admin)
                .await?;
        }
        query(AssertSqlSafe(format!(
            r#"ALTER DATABASE "{building}" RENAME TO "{name}""#
        )))
        .execute(&mut *admin)
        .await?;
    }
    Ok(name)
}
