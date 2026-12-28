use sqlx::{PgConnection, query_scalar};

use crate::StoreError;

/// The preflight also runs before migration 0160. Workflow-calling steps
/// and team members depend on this additional fleet capability.
pub async fn nested_workflow_fleet_ready(conn: &mut PgConnection) -> Result<bool, StoreError> {
    let installed: bool =
        query_scalar("SELECT to_regprocedure('nested_workflow_fleet_ready()') IS NOT NULL")
            .fetch_one(&mut *conn)
            .await?;
    Ok(installed
        && query_scalar::<_, bool>("SELECT nested_workflow_fleet_ready()")
            .fetch_one(conn)
            .await?)
}
