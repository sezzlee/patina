mod github;
mod plugins;
mod uploads;

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use axum::{
    Router,
    body::{Body, Bytes, to_bytes},
    extract::Path,
    http::{HeaderMap, Request, StatusCode, request::Builder},
    routing::get,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use flate2::{Compression, write::GzEncoder};
use patina_api::{GitHubBases, router_with_github_bases};
use serde_json::{Value, json};
use tar::{Builder as TarBuilder, Header};
use tower::ServiceExt as _;

use super::{Fixture, Reply, TestResult, application, call, connect};

const ADMIN: &str = "skills-test-operator";

async fn fixture() -> TestResult<(Router, sqlx::PgPool)> {
    fixture_with_bases(GitHubBases {
        api: "http://127.0.0.1:1".into(),
        codeload: "http://127.0.0.1:1".into(),
    })
    .await
}

async fn fixture_with_bases(bases: GitHubBases) -> TestResult<(Router, sqlx::PgPool)> {
    let pool = connect(patina_store::test_database::url().await?)
        .await
        .map_err(|_| "test database connection failed")?;
    let router = router_with_github_bases(
        pool.clone(),
        Duration::from_millis(20),
        Some(ADMIN),
        None,
        Some(Arc::new(super::session_files::MemoryObjects::default())),
        bases,
    );
    Ok((router, pool))
}

fn request(key: &str, method: &str, path: &str) -> Builder {
    Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {key}"))
}

async fn upload(router: &Router, key: &str, path: &str, bytes: Bytes) -> TestResult<Reply> {
    skill_post(router, key, path, "application/zip", Body::from(bytes)).await
}

async fn skill_post(
    router: &Router,
    key: &str,
    path: &str,
    content_type: &str,
    body: Body,
) -> TestResult<Reply> {
    let response = router
        .clone()
        .oneshot(
            request(key, "POST", path)
                .header("content-type", content_type)
                .body(body)?,
        )
        .await?;
    let (parts, body) = response.into_parts();
    Ok(Reply {
        status: parts.status,
        headers: parts.headers,
        json: serde_json::from_slice(&to_bytes(body, 64 * 1024).await?)?,
    })
}

const FIRST_COMMIT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

const SECOND_COMMIT: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

async fn serve_github(
    server: Router,
) -> TestResult<(GitHubBases, tokio::task::JoinHandle<std::io::Result<()>>)> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async move { axum::serve(listener, server).await });
    Ok((
        GitHubBases {
            api: base.clone(),
            codeload: base,
        },
        server,
    ))
}
