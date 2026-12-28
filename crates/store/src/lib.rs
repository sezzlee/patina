use thiserror::Error;

mod access;
mod accounting;
pub mod admin;
pub mod box_capacity;
mod coordination;
mod database;
mod definitions;
pub mod execution;
pub mod gateway;
pub mod ledger;
pub mod notifications;
mod provider;
mod run;
mod session;
#[cfg(any(test, feature = "test-support"))]
pub mod test_database;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
mod waits;

pub use access::policy::{EnvelopeViolation, PolicyRefusal, UnsupportedFeature};
pub use access::{applications, profiles};
pub use accounting::{costs, settlements, usage};
pub use coordination::{teams, workflows};
pub use database::retention;
pub use database::{
    connection::connect,
    migrations::{migrate, migrate_connection},
};
pub use definitions::{catalog, plugins, skills};
pub use provider::{provider_capacity, provider_key_check, subscriptions};
pub use run::{
    events, evidence, run_anomalies, run_control, run_messages, run_results, run_steps, runs,
    submissions,
};
pub use session::{session_boxes, session_files, session_history, sessions};
pub use waits::{limit_waits, mcp_tasks, run_inputs};

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("the saved turn and tool outcome exceed the durable step limit")]
    ResumeTooLarge,
    #[error("inconsistent execution ledger balance")]
    LedgerInvariant,
    #[error("gateway grant could not be sealed or opened")]
    GatewaySecret,
    #[error("gateway approval confirmation unavailable")]
    GatewayConfirmationUnavailable,
    #[error("could not connect to PostgreSQL")]
    Connect(#[source] sqlx::Error),
    #[error("could not run PostgreSQL migrations")]
    Migrate(#[source] sqlx::migrate::MigrateError),
    #[error("PostgreSQL store operation failed")]
    Query(#[from] sqlx::Error),
    #[error("invalid stored execution policy")]
    Policy(#[from] serde_json::Error),
    #[error("execution policy violates its schema")]
    InvalidPolicy,
    #[error("could not generate an application key")]
    ApplicationKeyRandomness,
}
