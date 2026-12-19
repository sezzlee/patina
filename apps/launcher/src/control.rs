use std::{convert::Infallible, future::Future, io, sync::Arc, time::Duration};

use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::{
    Method, Request, Response, StatusCode, Version,
    body::{Body, Bytes, Incoming},
    header::{AUTHORIZATION, CACHE_CONTROL, CONNECTION, CONTENT_TYPE, HeaderValue, UPGRADE},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use patina_execution::launcher::{
    ATTACHMENT_PROTOCOL, CreateSessionBoxLease, CreatedSessionBoxLease, LEASES_PATH, RenewLease,
    SESSION_BOX_LEASES_PATH, SESSION_BOXES_PATH,
};
use patina_execution::workspace::{MAX_WORKSPACE_BYTES, WORKSPACE_CONTENT_TYPE};
use serde::{Serialize, de::DeserializeOwned};
use tokio::{
    net::{UnixListener, UnixStream},
    sync::Mutex,
    task::JoinSet,
    time::{Instant, timeout},
};
use uuid::Uuid;

use crate::{
    config::ControlToken,
    lease::{
        AttachError, CreateError, CreateLease, Leases, PendingLease, RenewError, WorkspaceError,
    },
};

// Fits 50 DNS names of up to 253 bytes each plus the lease fields.
pub(super) const MAX_REQUEST_BYTES: usize = 14 * 1024;
const MAX_CONNECTIONS: usize = 64;
const READ_TIMEOUT: Duration = Duration::from_secs(5);
type Reply = Response<Full<Bytes>>;

pub(crate) async fn serve(
    listener: &UnixListener,
    leases: Arc<Leases>,
    token: Arc<ControlToken>,
    stop: impl Future<Output = ()>,
) -> io::Result<()> {
    tokio::pin!(stop);
    let mut connections = JoinSet::new();
    let result = loop {
        tokio::select! {
            biased;
            () = &mut stop => break Ok(()),
            _ = connections.join_next(), if !connections.is_empty() => {}
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) if connections.len() < MAX_CONNECTIONS => {
                    connections.spawn(connection(
                        stream, Arc::clone(&leases), Arc::clone(&token), Instant::now(),
                    ));
                }
                Ok(_) => {}
                Err(error) => break Err(error),
            },
        }
    };
    connections.shutdown().await;
    result
}

async fn connection(
    stream: UnixStream,
    leases: Arc<Leases>,
    token: Arc<ControlToken>,
    started: Instant,
) {
    let pending = Mutex::new(None::<PendingLease>);
    let service = service_fn(|request| async {
        Ok::<_, Infallible>(handle(request, &leases, &token, &pending, started).await)
    });
    let result = http1::Builder::new()
        .keep_alive(false)
        .half_close(false)
        .max_buf_size(8192)
        .timer(TokioTimer::new())
        .header_read_timeout(READ_TIMEOUT)
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades()
        .await;
    if result.is_ok()
        && let Some(lease) = pending.into_inner()
    {
        lease.delivered();
    }
}

async fn handle(
    mut request: Request<Incoming>,
    leases: &Arc<Leases>,
    token: &ControlToken,
    pending: &Mutex<Option<PendingLease>>,
    started: Instant,
) -> Reply {
    let mut authorization = request.headers().get_all(AUTHORIZATION).iter();
    let authorized = authorization
        .next()
        .and_then(|value| value.as_bytes().strip_prefix(b"Bearer "))
        .is_some_and(|candidate| token.matches(candidate))
        && authorization.next().is_none();
    if !authorized {
        return error(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    if request.uri().query().is_some() {
        return error(StatusCode::BAD_REQUEST, "invalid_request");
    }

    if request.method() == Method::POST
        && matches!(request.uri().path(), LEASES_PATH | SESSION_BOX_LEASES_PATH)
    {
        let session_box = request.uri().path() == SESSION_BOX_LEASES_PATH;
        return create(request, leases, pending, started, session_box).await;
    }
    if request.method() == Method::POST
        && let Some(id) = request
            .uri()
            .path()
            .strip_prefix("/v1/leases/")
            .and_then(|path| path.strip_suffix("/renew"))
    {
        let Some(id) = canonical_uuid(id) else {
            return error(StatusCode::BAD_REQUEST, "invalid_request");
        };
        return renew(request, leases, id).await;
    }
    if let Some(id) = request
        .uri()
        .path()
        .strip_prefix("/v1/leases/")
        .and_then(|path| path.strip_suffix("/workspace"))
    {
        let Some(id) = canonical_uuid(id) else {
            return error(StatusCode::BAD_REQUEST, "invalid_request");
        };
        return workspace(request, leases, id).await;
    }
    if request.body().size_hint().exact() != Some(0) {
        return error(StatusCode::BAD_REQUEST, "invalid_request");
    }
    match (request.method(), request.uri().path()) {
        (&Method::GET, "/v1/health") => health(request.headers(), leases).await,
        (&Method::POST, path) => session_box_action(leases, path).await,
        (&Method::DELETE, path) => {
            if let Some(name) = path
                .strip_prefix(SESSION_BOXES_PATH)
                .and_then(|path| path.strip_prefix('/'))
            {
                return leases
                    .evict_session_box(name)
                    .await
                    .map_or_else(workspace_error, |()| {
                        reply(StatusCode::NO_CONTENT, Bytes::new())
                    });
            }
            let Some(id) = path
                .strip_prefix("/v1/leases/")
                .filter(|id| !id.contains('/'))
            else {
                return error(StatusCode::NOT_FOUND, "not_found");
            };
            let Some(id) = canonical_uuid(id) else {
                return error(StatusCode::BAD_REQUEST, "invalid_request");
            };
            leases
                .delete_lease(id)
                .await
                .map_or_else(workspace_error, |()| {
                    reply(StatusCode::NO_CONTENT, Bytes::new())
                })
        }
        (&Method::GET, path) => {
            let Some((id, reference)) = path
                .strip_prefix("/v1/leases/")
                .and_then(|path| path.split_once("/attachments/"))
            else {
                return error(StatusCode::NOT_FOUND, "not_found");
            };
            let (Some(id), Some(reference)) = (canonical_uuid(id), canonical_uuid(reference))
            else {
                return error(StatusCode::BAD_REQUEST, "invalid_request");
            };
            attach(&mut request, leases, id, reference).await
        }
        _ => error(StatusCode::NOT_FOUND, "not_found"),
    }
}

async fn health(headers: &hyper::HeaderMap, leases: &Leases) -> Reply {
    let header = |key: &str| headers.get(key)?.to_str().ok();
    if let (Some(digest), Some(cpu), Some(memory)) = (
        header("x-patina-template-digest"),
        header("x-patina-cpu-millis").and_then(|v| v.parse().ok()),
        header("x-patina-memory-mib").and_then(|v| v.parse().ok()),
    ) {
        leases.advertise_shape(digest, cpu, memory).await;
    }
    json(StatusCode::OK, &leases.health().await)
}

async fn workspace(request: Request<Incoming>, leases: &Leases, id: Uuid) -> Reply {
    let result = match *request.method() {
        Method::PUT => {
            if request
                .headers()
                .get(CONTENT_TYPE)
                .is_none_or(|value| value != WORKSPACE_CONTENT_TYPE)
            {
                return error(StatusCode::UNSUPPORTED_MEDIA_TYPE, "invalid_request");
            }
            if request.body().size_hint().lower()
                > u64::try_from(MAX_WORKSPACE_BYTES).unwrap_or(u64::MAX)
            {
                return workspace_error(WorkspaceError::Limit);
            }
            let archive = match timeout(
                READ_TIMEOUT,
                Limited::new(request.into_body(), MAX_WORKSPACE_BYTES).collect(),
            )
            .await
            {
                Ok(Ok(body)) => body.to_bytes(),
                Ok(Err(error)) if error.is::<LengthLimitError>() => {
                    return workspace_error(WorkspaceError::Limit);
                }
                _ => return error(StatusCode::BAD_REQUEST, "invalid_request"),
            };
            leases
                .import_workspace(id, &archive)
                .await
                .map(|()| reply(StatusCode::NO_CONTENT, Bytes::new()))
        }
        Method::GET if request.body().size_hint().exact() == Some(0) => {
            leases.export_workspace(id).await.map(|archive| {
                let mut response = reply(StatusCode::OK, archive.into());
                response.headers_mut().insert(
                    CONTENT_TYPE,
                    HeaderValue::from_static(WORKSPACE_CONTENT_TYPE),
                );
                response
            })
        }
        _ => return error(StatusCode::BAD_REQUEST, "invalid_request"),
    };
    result.unwrap_or_else(workspace_error)
}

async fn session_box_action(leases: &Leases, path: &str) -> Reply {
    let Some((id, action)) = path
        .strip_prefix("/v1/session-box-leases/")
        .and_then(|path| path.split_once('/'))
    else {
        return error(StatusCode::NOT_FOUND, "not_found");
    };
    let Some(id) = canonical_uuid(id) else {
        return error(StatusCode::BAD_REQUEST, "invalid_request");
    };
    let result = match action {
        "reuse-workspace" => leases.reuse_workspace(id).await,
        "retain" => leases.retain_session_box(id).await,
        _ => return error(StatusCode::NOT_FOUND, "not_found"),
    };
    result.map_or_else(workspace_error, |()| {
        reply(StatusCode::NO_CONTENT, Bytes::new())
    })
}

fn workspace_error(cause: WorkspaceError) -> Reply {
    let (status, code) = match cause {
        WorkspaceError::Missing => (StatusCode::NOT_FOUND, "not_found"),
        WorkspaceError::State => (StatusCode::CONFLICT, "workspace_state"),
        WorkspaceError::Limit => (StatusCode::PAYLOAD_TOO_LARGE, "workspace_limit"),
        WorkspaceError::Backend => (StatusCode::BAD_GATEWAY, "backend_failed"),
    };
    error(status, code)
}

fn canonical_uuid(value: &str) -> Option<Uuid> {
    Uuid::try_parse(value)
        .ok()
        .filter(|parsed| parsed.hyphenated().to_string() == value)
}

async fn attach(
    request: &mut Request<Incoming>,
    leases: &Leases,
    id: Uuid,
    reference: Uuid,
) -> Reply {
    let headers = request.headers();
    let connection_upgrade = headers
        .get_all(CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|value| value.trim().eq_ignore_ascii_case("upgrade"));
    if request.version() != Version::HTTP_11
        || !connection_upgrade
        || headers
            .get(UPGRADE)
            .is_none_or(|value| value != ATTACHMENT_PROTOCOL)
    {
        return error(StatusCode::BAD_REQUEST, "invalid_upgrade");
    }
    match leases
        .attach(id, reference, hyper::upgrade::on(request))
        .await
    {
        Ok(()) => {
            let mut response = reply(StatusCode::SWITCHING_PROTOCOLS, Bytes::new());
            response
                .headers_mut()
                .insert(CONNECTION, HeaderValue::from_static("upgrade"));
            response
                .headers_mut()
                .insert(UPGRADE, HeaderValue::from_static(ATTACHMENT_PROTOCOL));
            response
        }
        Err(AttachError::Missing) => error(StatusCode::NOT_FOUND, "not_found"),
        Err(AttachError::Claimed) => error(StatusCode::CONFLICT, "already_attached"),
    }
}

async fn create(
    request: Request<Incoming>,
    leases: &Arc<Leases>,
    pending: &Mutex<Option<PendingLease>>,
    started: Instant,
    session_box: bool,
) -> Reply {
    let mut ids = request.headers().get_all("x-patina-lease-id").iter();
    let lease_id = match ids.next() {
        None => None,
        Some(value) => {
            let id = value.to_str().ok().and_then(canonical_uuid);
            let Some(id) = id.filter(|id| {
                id.get_version_num() == 7 && id.get_variant() == uuid::Variant::RFC4122
            }) else {
                return error(StatusCode::BAD_REQUEST, "invalid_request");
            };
            if ids.next().is_some() {
                return error(StatusCode::BAD_REQUEST, "invalid_request");
            }
            Some(id)
        }
    };
    let pending_lease = if session_box {
        let request: CreateSessionBoxLease = match json_request(request).await {
            Ok(request) => request,
            Err(status) => return error(status, "invalid_request"),
        };
        leases
            .create_session(
                request.lease,
                request.session_box,
                started,
                lease_id.unwrap_or_else(Uuid::now_v7),
            )
            .await
    } else {
        let request: CreateLease = match json_request(request).await {
            Ok(request) => request,
            Err(status) => return error(status, "invalid_request"),
        };
        match lease_id {
            Some(id) => leases.create_with_id(request, started, id).await,
            None => leases.create(request, started).await,
        }
    };
    let mut lease = match pending_lease {
        Ok(lease) => lease,
        Err(cause) => return create_error(cause),
    };
    let created = match lease.ready().await {
        Ok(created) => created,
        Err(cause) => return create_error(cause),
    };
    let response = if let Some(session_box) = lease.session_box() {
        json(
            StatusCode::CREATED,
            &CreatedSessionBoxLease {
                lease: (*created).clone(),
                session_box,
            },
        )
    } else {
        json(StatusCode::CREATED, &*created)
    };
    if response.status() == StatusCode::CREATED {
        *pending.lock().await = Some(lease);
    }
    response
}

async fn renew(request: Request<Incoming>, leases: &Leases, id: Uuid) -> Reply {
    let request: RenewLease = match json_request(request).await {
        Ok(request) => request,
        Err(status) => return error(status, "invalid_request"),
    };
    match leases.renew(id, request).await {
        Ok(renewed) => json(StatusCode::OK, &renewed),
        Err(RenewError::Invalid) => error(StatusCode::BAD_REQUEST, "invalid_request"),
        Err(RenewError::Missing) => error(StatusCode::NOT_FOUND, "not_found"),
        Err(RenewError::Stale) => error(StatusCode::CONFLICT, "stale_lease"),
        Err(RenewError::Ended) => error(StatusCode::GONE, "lease_ended"),
    }
}

async fn json_request<T: DeserializeOwned>(request: Request<Incoming>) -> Result<T, StatusCode> {
    let content_type = request
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next());
    if !content_type.is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json")) {
        return Err(StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }
    let body = match timeout(
        READ_TIMEOUT,
        Limited::new(request.into_body(), MAX_REQUEST_BYTES).collect(),
    )
    .await
    {
        Ok(Ok(body)) => body.to_bytes(),
        Ok(Err(cause)) if cause.is::<LengthLimitError>() => {
            return Err(StatusCode::PAYLOAD_TOO_LARGE);
        }
        Ok(Err(_)) => return Err(StatusCode::BAD_REQUEST),
        Err(_) => return Err(StatusCode::REQUEST_TIMEOUT),
    };
    serde_json::from_slice(&body).map_err(|_| StatusCode::BAD_REQUEST)
}

fn create_error(cause: CreateError) -> Reply {
    let (status, code) = match cause {
        CreateError::Invalid => (StatusCode::BAD_REQUEST, "invalid_request"),
        CreateError::Capacity => (StatusCode::SERVICE_UNAVAILABLE, "capacity"),
        CreateError::Revoked => (StatusCode::CONFLICT, "lease_revoked"),
        CreateError::Backend => (StatusCode::BAD_GATEWAY, "backend_failed"),
        CreateError::Unavailable => (StatusCode::SERVICE_UNAVAILABLE, "unavailable"),
    };
    error(status, code)
}

fn reply(status: StatusCode, body: Bytes) -> Reply {
    let mut response = Response::new(Full::new(body));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn json(status: StatusCode, value: &impl Serialize) -> Reply {
    match serde_json::to_vec(value) {
        Ok(body) => json_bytes(status, body.into()),
        Err(_) => error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error"),
    }
}

fn json_bytes(status: StatusCode, body: Bytes) -> Reply {
    let mut response = reply(status, body);
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
}

fn error(status: StatusCode, code: &'static str) -> Reply {
    json_bytes(status, Bytes::from(format!(r#"{{"error":"{code}"}}"#)))
}
