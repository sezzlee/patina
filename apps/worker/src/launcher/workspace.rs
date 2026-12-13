use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Request, StatusCode,
    body::{Body, Bytes},
    header::CONTENT_TYPE,
};
use patina_execution::{
    launcher::LEASES_PATH,
    workspace::{MAX_WORKSPACE_BYTES, WORKSPACE_CONTENT_TYPE},
};
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

use super::{LauncherClient, LauncherError, check_status};

impl LauncherClient {
    pub(super) async fn import_workspace(
        &self,
        id: Uuid,
        archive: Bytes,
        deadline: Instant,
    ) -> Result<(), LauncherError> {
        if archive.len() > MAX_WORKSPACE_BYTES {
            return Err(LauncherError::Request);
        }
        let request = Request::put(format!("{LEASES_PATH}/{id}/workspace"))
            .header(CONTENT_TYPE, WORKSPACE_CONTENT_TYPE)
            .body(Full::new(archive))
            .map_err(|_| LauncherError::Request)?;
        timeout_at(deadline, async {
            check_status(&self.send(request).await?, StatusCode::NO_CONTENT)
        })
        .await
        .map_err(|_| LauncherError::Timeout)?
    }

    pub(super) async fn export_workspace(
        &self,
        id: Uuid,
        deadline: Instant,
    ) -> Result<Bytes, LauncherError> {
        let request = Request::get(format!("{LEASES_PATH}/{id}/workspace"))
            .body(Full::default())
            .map_err(|_| LauncherError::Request)?;
        timeout_at(deadline, async {
            let response = self.send(request).await?;
            check_status(&response, StatusCode::OK)?;
            if response
                .headers()
                .get(CONTENT_TYPE)
                .is_none_or(|value| value != WORKSPACE_CONTENT_TYPE)
            {
                return Err(LauncherError::Response);
            }
            if response.body().size_hint().lower()
                > u64::try_from(MAX_WORKSPACE_BYTES).unwrap_or(u64::MAX)
            {
                return Err(LauncherError::Response);
            }
            Ok(Limited::new(response.into_body(), MAX_WORKSPACE_BYTES)
                .collect()
                .await
                .map_err(|_| LauncherError::Response)?
                .to_bytes())
        })
        .await
        .map_err(|_| LauncherError::Timeout)?
    }
}
