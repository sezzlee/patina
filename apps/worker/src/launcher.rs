use std::{io, path::PathBuf};

use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    client::conn::http1,
    header::{AUTHORIZATION, CONNECTION, CONTENT_TYPE, HOST, HeaderValue, UPGRADE},
};
use hyper_util::rt::TokioIo;
use patina_execution::launcher::{
    ATTACHMENT_PROTOCOL, CreateSessionBoxLease, CreatedSessionBoxLease, LEASES_PATH, RenewLease,
    RenewedLease, SESSION_BOX_LEASES_PATH, SESSION_BOXES_PATH, SessionBoxInfo, SessionBoxKey,
};
pub use patina_execution::launcher::{CreateLease, CreatedLease};
use patina_execution::{Client, ClientError, Limits, deadline_within};
use thiserror::Error;
use tokio::{
    net::UnixStream,
    time::{Instant, timeout_at},
};
use uuid::Uuid;

const MAX_RESPONSE_BYTES: usize = 4096;

#[derive(Debug, Error)]
pub enum LauncherError {
    #[error("invalid launcher credential")]
    Credential,
    #[error("invalid launcher request")]
    Request,
    #[error("launcher request timed out")]
    Timeout,
    #[error("launcher socket I/O failed")]
    Io(#[from] io::Error),
    #[error("launcher HTTP transport failed")]
    Http(#[from] hyper::Error),
    #[error("lease was revoked during creation")]
    Revoked,
    #[error("launcher rejected the request with HTTP {0}")]
    Rejected(StatusCode),
    #[error("invalid launcher response")]
    Response,
    #[error("runner diagnostic failed")]
    Diagnostic,
    #[error("launcher has no free box capacity")]
    Capacity,
    #[error("launcher does not support session boxes")]
    SessionBoxesUnsupported,
    #[error(transparent)]
    Execution(#[from] ClientError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionLoss {
    Requeue,
    NeedsAttention,
}

impl ExecutionLoss {
    #[must_use]
    pub fn classify(error: &ClientError) -> Option<Self> {
        match error {
            ClientError::BeforeOperation(_) => Some(Self::Requeue),
            ClientError::AfterOperation(_) | ClientError::UnknownOutcome { .. } => {
                Some(Self::NeedsAttention)
            }
            ClientError::Deadline
            | ClientError::Cancelled
            | ClientError::ResultLimit
            | ClientError::SessionResultLimit => None,
        }
    }
}

impl LauncherError {
    #[must_use]
    pub fn counts_as_start_failure(&self) -> bool {
        match self {
            Self::Capacity
            | Self::Revoked
            | Self::SessionBoxesUnsupported
            | Self::Io(_)
            | Self::Http(_) => false,
            Self::Rejected(status) => !matches!(
                *status,
                StatusCode::CONFLICT | StatusCode::TOO_MANY_REQUESTS
            ),
            _ => true,
        }
    }
    /// Classifies a failure while preparing a box before claiming a run.
    #[must_use]
    pub fn startup_loss_disposition(&self) -> Option<ExecutionLoss> {
        match self {
            Self::Execution(error) => ExecutionLoss::classify(error),
            Self::Io(_)
            | Self::Http(_)
            | Self::Timeout
            | Self::Revoked
            | Self::Diagnostic
            | Self::Rejected(StatusCode::NOT_FOUND | StatusCode::BAD_GATEWAY) => {
                Some(ExecutionLoss::Requeue)
            }
            Self::Capacity
            | Self::Credential
            | Self::Request
            | Self::Rejected(_)
            | Self::Response
            | Self::SessionBoxesUnsupported => None,
        }
    }
}

pub struct LauncherClient {
    socket: PathBuf,
    authorization: HeaderValue,
}

impl LauncherClient {
    pub fn new(socket: PathBuf, token: &str) -> Result<Self, LauncherError> {
        let mut authorization = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| LauncherError::Credential)?;
        authorization.set_sensitive(true);
        Ok(Self {
            socket,
            authorization,
        })
    }

    pub async fn create(
        &self,
        lease: CreateLease,
        deadline: Instant,
    ) -> Result<CreatedLease, LauncherError> {
        self.create_lease(lease, None, deadline, deadline).await
    }

    async fn create_lease(
        &self,
        lease: CreateLease,
        id: Option<Uuid>,
        lease_deadline: Instant,
        request_deadline: Instant,
    ) -> Result<CreatedLease, LauncherError> {
        self.create_box(lease, None, id, lease_deadline, request_deadline)
            .await
            .map(|(lease, _)| lease)
    }

    async fn create_box(
        &self,
        mut lease: CreateLease,
        session_box: Option<&SessionBoxKey>,
        id: Option<Uuid>,
        lease_deadline: Instant,
        request_deadline: Instant,
    ) -> Result<(CreatedLease, Option<SessionBoxInfo>), LauncherError> {
        // Rounding down could put the launcher's hard stop just before the
        // worker's deadline. The requested lifetime still caps the lease.
        let remaining = lease_deadline
            .saturating_duration_since(Instant::now())
            .as_nanos()
            .div_ceil(1_000_000);
        if remaining == 0 {
            return Err(LauncherError::Timeout);
        }
        lease.remaining_deadline_ms = lease
            .remaining_deadline_ms
            .min(u64::try_from(remaining).unwrap_or(u64::MAX));
        let (path, body) = if let Some(session_box) = session_box {
            (
                SESSION_BOX_LEASES_PATH,
                serde_json::to_vec(&CreateSessionBoxLease {
                    lease: lease.clone(),
                    session_box: session_box.clone(),
                }),
            )
        } else {
            (LEASES_PATH, serde_json::to_vec(&lease))
        };
        let body = body.map_err(|_| LauncherError::Request)?;
        let mut request = Request::post(path).header(CONTENT_TYPE, "application/json");
        if let Some(id) = id {
            request = request.header("x-patina-lease-id", id.to_string());
        }
        let request = request
            .body(Full::new(Bytes::from(body)))
            .map_err(|_| LauncherError::Request)?;
        timeout_at(request_deadline, async {
            let response = self.send(request).await?;
            if response.status() == StatusCode::CONFLICT {
                return Err(LauncherError::Revoked);
            }
            let status = response.status();
            if status != StatusCode::SERVICE_UNAVAILABLE {
                if session_box.is_some() && response.status() == StatusCode::NOT_FOUND {
                    return Err(LauncherError::SessionBoxesUnsupported);
                }
                check_status(&response, StatusCode::CREATED)?;
            }
            let body = Limited::new(response.into_body(), MAX_RESPONSE_BYTES)
                .collect()
                .await
                .map_err(|error| match error.downcast::<hyper::Error>() {
                    Ok(error) => LauncherError::Http(*error),
                    Err(_) => LauncherError::Response,
                })?
                .to_bytes();
            if status == StatusCode::SERVICE_UNAVAILABLE {
                let failure: serde_json::Value =
                    serde_json::from_slice(&body).map_err(|_| LauncherError::Response)?;
                return Err(if failure["error"] == "capacity" {
                    LauncherError::Capacity
                } else {
                    LauncherError::Rejected(status)
                });
            }
            let (created, session_box) = if session_box.is_some() {
                let created: CreatedSessionBoxLease =
                    serde_json::from_slice(&body).map_err(|_| LauncherError::Response)?;
                (created.lease, Some(created.session_box))
            } else {
                (
                    serde_json::from_slice(&body).map_err(|_| LauncherError::Response)?,
                    None,
                )
            };
            if created.identity.application_id != lease.application_id
                || created.identity.run_id != lease.run_id
                || created.identity.fence != lease.fence
                || id.is_some_and(|id| created.identity.lease_id != id)
            {
                return Err(LauncherError::Response);
            }
            Ok((created, session_box))
        })
        .await
        .map_err(|_| LauncherError::Timeout)?
    }

    pub async fn attach(
        &self,
        lease: CreatedLease,
        lease_deadline: Instant,
        run_output_budget: usize,
    ) -> Result<Client, LauncherError> {
        let limits = Limits::default();
        let attach_deadline = deadline_within(lease_deadline, limits.handshake);
        let id = lease.identity.lease_id;
        let reference = lease.attachment;
        let request = Request::get(format!("{LEASES_PATH}/{id}/attachments/{reference}"))
            .header(CONNECTION, "upgrade")
            .header(UPGRADE, ATTACHMENT_PROTOCOL)
            .body(Full::default())
            .map_err(|_| LauncherError::Request)?;
        timeout_at(attach_deadline, async {
            let mut response = self.send(request).await?;
            check_status(&response, StatusCode::SWITCHING_PROTOCOLS)?;
            if response
                .headers()
                .get(UPGRADE)
                .is_none_or(|value| value != ATTACHMENT_PROTOCOL)
            {
                return Err(LauncherError::Response);
            }
            let stream = hyper::upgrade::on(&mut response).await?;
            Ok(Client::attach(
                TokioIo::new(stream),
                lease.identity,
                lease.execution_token,
                lease_deadline,
                limits,
                run_output_budget,
            )
            .await?)
        })
        .await
        .map_err(|_| LauncherError::Timeout)?
    }

    pub async fn renew(
        &self,
        id: Uuid,
        lease: &RenewLease,
        deadline: Instant,
    ) -> Result<RenewedLease, LauncherError> {
        let body = serde_json::to_vec(lease).map_err(|_| LauncherError::Request)?;
        let request = Request::post(format!("{LEASES_PATH}/{id}/renew"))
            .header(CONTENT_TYPE, "application/json")
            .body(Full::new(Bytes::from(body)))
            .map_err(|_| LauncherError::Request)?;
        timeout_at(deadline, async {
            let response = self.send(request).await?;
            check_status(&response, StatusCode::OK)?;
            let body = Limited::new(response.into_body(), MAX_RESPONSE_BYTES)
                .collect()
                .await
                .map_err(|_| LauncherError::Response)?
                .to_bytes();
            serde_json::from_slice(&body).map_err(|_| LauncherError::Response)
        })
        .await
        .map_err(|_| LauncherError::Timeout)?
    }

    async fn session_action(
        &self,
        id: Uuid,
        action: &str,
        deadline: Instant,
    ) -> Result<(), LauncherError> {
        self.session_control(
            Method::POST,
            format!("{SESSION_BOX_LEASES_PATH}/{id}/{action}"),
            deadline,
        )
        .await
    }

    async fn restore_workspace<E>(
        &self,
        id: Uuid,
        session_box: Option<&SessionBoxInfo>,
        deadline: Instant,
        load_archive: impl Future<Output = Result<Bytes, E>>,
    ) -> Result<(), E>
    where
        E: From<LauncherError>,
    {
        if session_box.is_some_and(|box_| box_.restarted) {
            self.session_action(id, "reuse-workspace", deadline).await?;
        } else {
            self.import_workspace(id, load_archive.await?, deadline)
                .await?;
        }
        Ok(())
    }

    async fn evict_session_box(&self, name: &str, deadline: Instant) -> Result<(), LauncherError> {
        self.session_control(
            Method::DELETE,
            format!("{SESSION_BOXES_PATH}/{name}"),
            deadline,
        )
        .await
    }

    async fn session_control(
        &self,
        method: Method,
        path: String,
        deadline: Instant,
    ) -> Result<(), LauncherError> {
        let request = Request::builder()
            .method(method)
            .uri(path)
            .body(Full::default())
            .map_err(|_| LauncherError::Request)?;
        timeout_at(deadline, async {
            let response = self.send(request).await?;
            check_status(&response, StatusCode::NO_CONTENT)
        })
        .await
        .map_err(|_| LauncherError::Timeout)?
    }

    pub async fn delete(&self, id: Uuid, deadline: Instant) -> Result<(), LauncherError> {
        let mut request = Request::new(Full::default());
        *request.method_mut() = Method::DELETE;
        *request.uri_mut() = format!("{LEASES_PATH}/{id}")
            .parse()
            .map_err(|_| LauncherError::Request)?;
        timeout_at(deadline, async {
            let response = self.send(request).await?;
            check_status(&response, StatusCode::NO_CONTENT)
        })
        .await
        .map_err(|_| LauncherError::Timeout)?
    }

    async fn send(
        &self,
        mut request: Request<Full<Bytes>>,
    ) -> Result<Response<Incoming>, LauncherError> {
        let headers = request.headers_mut();
        headers.insert(HOST, HeaderValue::from_static("localhost"));
        headers.insert(AUTHORIZATION, self.authorization.clone());
        let socket = UnixStream::connect(&self.socket).await?;
        let (mut sender, connection) = http1::handshake(TokioIo::new(socket)).await?;
        tokio::spawn(async move {
            let _ = connection.with_upgrades().await;
        });
        Ok(sender.send_request(request).await?)
    }
}

#[doc(hidden)]
pub mod capacity;
mod workspace;

fn check_status(response: &Response<Incoming>, expected: StatusCode) -> Result<(), LauncherError> {
    if response.status() == expected {
        Ok(())
    } else {
        Err(LauncherError::Rejected(response.status()))
    }
}

#[cfg(test)]
mod tests;
