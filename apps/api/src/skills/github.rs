pub(crate) mod archive;

use std::time::Duration;

use axum::http::StatusCode;
use patina_contracts::v1::{ErrorCode, SkillVersionSource};
use patina_tools::skill::{
    PackageError, SkillPackage,
    lock::PinnedSkill,
    source::{GitHubSource, valid_commit},
};
use reqwest::{Client, Response, Url, header::ACCEPT, redirect::Policy};
use thiserror::Error;

use super::package_error;
use crate::error::ApiError;

const MAX_COMPRESSED_BYTES: usize = 32 * 1024 * 1024;
const MAX_DECOMPRESSED_BYTES: u64 = 128 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct GitHubBases {
    pub api: String,
    pub codeload: String,
}

impl Default for GitHubBases {
    fn default() -> Self {
        Self {
            api: "https://api.github.com".into(),
            codeload: "https://codeload.github.com".into(),
        }
    }
}

#[derive(Debug, Error)]
pub(crate) enum GitHubError {
    #[error("The GitHub repository or ref was not found.")]
    RepositoryNotFound,
    #[error("GitHub is rate limited. Retry shortly.")]
    RateLimited,
    #[error("GitHub could not be reached or returned an invalid response.")]
    Unavailable,
    #[error("The GitHub archive exceeds the compressed or decompressed size limit.")]
    ArchiveTooLarge,
    #[error("GitHub returned an invalid skill archive.")]
    InvalidArchive,
    #[error("The skill was not found in the GitHub archive.")]
    SkillNotFound,
    #[error("choose a skill from {0}")]
    Ambiguous(String),
    #[error("the requested skill name must match SKILL.md")]
    NameMismatch,
    #[error(transparent)]
    Package(#[from] PackageError),
    #[error("An internal error occurred.")]
    Internal,
}

impl From<GitHubError> for ApiError {
    fn from(error: GitHubError) -> Self {
        match error {
            GitHubError::RepositoryNotFound => {
                Self::not_found("The GitHub repository or ref was not found.")
            }
            GitHubError::SkillNotFound => {
                Self::not_found("The skill was not found in the GitHub archive.")
            }
            GitHubError::RateLimited => Self::retry(
                ErrorCode::CapacityExceeded,
                "GitHub is rate limited. Retry shortly.",
                30,
            ),
            GitHubError::Unavailable | GitHubError::InvalidArchive => Self::new(
                StatusCode::BAD_GATEWAY,
                ErrorCode::Unavailable,
                error.to_string(),
            ),
            GitHubError::ArchiveTooLarge => Self::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                ErrorCode::InvalidRequest,
                error.to_string(),
            ),
            GitHubError::Ambiguous(_) | GitHubError::NameMismatch => {
                Self::validation(&format!("skill: {error}"))
            }
            GitHubError::Package(error) => package_error(error),
            GitHubError::Internal => Self::internal(),
        }
    }
}

pub(super) async fn fetch(
    bases: &GitHubBases,
    source: GitHubSource,
) -> Result<(SkillPackage, SkillVersionSource), GitHubError> {
    let client = client()?;
    let git_ref = source.git_ref.as_deref().unwrap_or("HEAD").to_owned();
    let commit = resolve_commit(bases, &client, &source, &git_ref).await?;
    fetch_archive(bases, &client, source, git_ref, commit).await
}

pub(super) async fn fetch_pinned(
    bases: &GitHubBases,
    skill: PinnedSkill,
) -> Result<(SkillPackage, SkillVersionSource), GitHubError> {
    let client = client()?;
    fetch_archive(
        bases,
        &client,
        skill.repository,
        skill.commit.clone(),
        skill.commit,
    )
    .await
}

pub(crate) fn client() -> Result<Client, GitHubError> {
    Client::builder()
        .redirect(Policy::none())
        .no_proxy()
        .user_agent("patina")
        .timeout(Duration::from_secs(30))
        .build()
        .map_err(|_| GitHubError::Internal)
}

pub(crate) async fn resolve_commit(
    bases: &GitHubBases,
    client: &Client,
    source: &GitHubSource,
    git_ref: &str,
) -> Result<String, GitHubError> {
    if git_ref == "." {
        return Err(GitHubError::RepositoryNotFound);
    }
    let url = endpoint(
        &bases.api,
        &["repos", &source.owner, &source.repo, "commits", git_ref],
    )?;
    let reply = checked(
        client
            .get(url)
            .header(ACCEPT, "application/vnd.github.sha")
            .send()
            .await,
    )?;
    let sha = read_body(reply, 40, || GitHubError::Unavailable).await?;
    let commit = String::from_utf8(sha).map_err(|_| GitHubError::Unavailable)?;
    if !valid_commit(&commit) {
        return Err(GitHubError::Unavailable);
    }
    Ok(commit)
}

async fn fetch_archive(
    bases: &GitHubBases,
    client: &Client,
    source: GitHubSource,
    git_ref: String,
    commit: String,
) -> Result<(SkillPackage, SkillVersionSource), GitHubError> {
    let bytes = archive_bytes(bases, client, &source, &commit).await?;
    let repository = format!("{}/{}", source.owner, source.repo);
    let (package, path) = tokio::task::spawn_blocking(move || {
        archive::extract(
            &bytes,
            source.path.as_deref(),
            source.skill.as_deref(),
            MAX_DECOMPRESSED_BYTES,
        )
    })
    .await
    .map_err(|_| GitHubError::Internal)??;
    Ok((
        package,
        SkillVersionSource::Github {
            repository,
            git_ref,
            commit,
            path,
        },
    ))
}

pub(crate) async fn marketplace(
    bases: &GitHubBases,
    client: &Client,
    source: &GitHubSource,
    commit: &str,
) -> Result<Vec<u8>, GitHubError> {
    let url = endpoint(
        &bases.api,
        &[
            "repos",
            &source.owner,
            &source.repo,
            "contents",
            ".claude-plugin",
            "marketplace.json",
        ],
    )?;
    let mut url = url;
    url.query_pairs_mut().append_pair("ref", commit);
    let reply = checked(
        client
            .get(url)
            .header(ACCEPT, "application/vnd.github.raw")
            .send()
            .await,
    )?;
    read_body(reply, 4 * 1024 * 1024, || GitHubError::Unavailable).await
}

pub(crate) async fn archive_bytes(
    bases: &GitHubBases,
    client: &Client,
    source: &GitHubSource,
    commit: &str,
) -> Result<Vec<u8>, GitHubError> {
    let url = endpoint(
        &bases.codeload,
        &[&source.owner, &source.repo, "tar.gz", commit],
    )?;
    let reply = checked(client.get(url).send().await)?;
    let bytes = read_body(reply, MAX_COMPRESSED_BYTES, || GitHubError::ArchiveTooLarge).await?;
    Ok(bytes)
}

fn endpoint(base: &str, segments: &[&str]) -> Result<Url, GitHubError> {
    let mut url = Url::parse(base).map_err(|_| GitHubError::Unavailable)?;
    url.path_segments_mut()
        .map_err(|()| GitHubError::Unavailable)?
        .pop_if_empty()
        .extend(segments);
    Ok(url)
}

fn checked(response: Result<Response, reqwest::Error>) -> Result<Response, GitHubError> {
    let response = response.map_err(|_| GitHubError::Unavailable)?;
    match response.status() {
        StatusCode::NOT_FOUND | StatusCode::UNPROCESSABLE_ENTITY => {
            Err(GitHubError::RepositoryNotFound)
        }
        StatusCode::FORBIDDEN | StatusCode::TOO_MANY_REQUESTS => Err(GitHubError::RateLimited),
        status if status.is_success() => Ok(response),
        _ => Err(GitHubError::Unavailable),
    }
}

async fn read_body(
    mut response: Response,
    limit: usize,
    too_large: impl Fn() -> GitHubError,
) -> Result<Vec<u8>, GitHubError> {
    if response
        .content_length()
        .is_some_and(|length| length > limit as u64)
    {
        return Err(too_large());
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| GitHubError::Unavailable)?
    {
        if chunk.len() > limit - bytes.len() {
            return Err(too_large());
        }
        if bytes.capacity() - bytes.len() < chunk.len() {
            let grow = bytes.capacity().max(4096).max(chunk.len());
            bytes.reserve_exact(grow.min(limit - bytes.len()));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}
