use std::{env, sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::TryStreamExt;
use object_store::{
    ClientOptions, ObjectStore as _, ObjectStoreExt as _, RetryConfig,
    aws::{AmazonS3, AmazonS3Builder},
    path::Path,
};
use thiserror::Error;
use url::Url;

#[derive(Clone, Copy, Debug, Error)]
pub enum ObjectStoreError {
    #[error("invalid object store setting: {0}")]
    Setting(&'static str),
    #[error(
        "OBJECT_STORE_ENDPOINT, OBJECT_STORE_BUCKET, OBJECT_STORE_ACCESS_KEY and OBJECT_STORE_SECRET_KEY must be set together"
    )]
    PartialConfiguration,
    #[error("could not configure the object store client")]
    Configuration,
    #[error("object store operation failed")]
    Request,
}

#[async_trait]
pub trait ObjectStore: Send + Sync {
    async fn probe(&self) -> Result<(), ObjectStoreError>;
    async fn put(&self, key: &str, bytes: Bytes) -> Result<(), ObjectStoreError>;
    async fn get(&self, key: &str) -> Result<Option<Bytes>, ObjectStoreError>;
    async fn exists(&self, key: &str) -> Result<bool, ObjectStoreError> {
        Ok(self.get(key).await?.is_some())
    }
    async fn delete(&self, key: &str) -> Result<(), ObjectStoreError>;
    /// Delete all objects under this directory prefix, including unreferenced ones.
    async fn delete_prefix(&self, prefix: &str) -> Result<(), ObjectStoreError>;
}

pub type SharedObjectStore = Arc<dyn ObjectStore>;

pub fn from_env() -> Result<Option<SharedObjectStore>, ObjectStoreError> {
    let endpoint = setting("OBJECT_STORE_ENDPOINT", |value| {
        Url::parse(value).is_ok_and(|url| matches!(url.scheme(), "http" | "https"))
    })?;
    let bucket = setting("OBJECT_STORE_BUCKET", valid_bucket)?;
    let access = setting("OBJECT_STORE_ACCESS_KEY", |value| {
        (3..=128).contains(&value.encode_utf16().count())
    })?;
    let secret = setting("OBJECT_STORE_SECRET_KEY", |value| {
        (8..=256).contains(&value.encode_utf16().count())
    })?;
    let region = match env::var("OBJECT_STORE_REGION") {
        Ok(value) if (1..=64).contains(&value.trim().encode_utf16().count()) => {
            value.trim().to_owned()
        }
        Err(env::VarError::NotPresent) => "us-east-1".to_owned(),
        _ => return Err(ObjectStoreError::Setting("OBJECT_STORE_REGION")),
    };
    let (endpoint, bucket, access, secret) = match (endpoint, bucket, access, secret) {
        (None, None, None, None) => return Ok(None),
        (Some(endpoint), Some(bucket), Some(access), Some(secret)) => {
            (endpoint, bucket, access, secret)
        }
        _ => return Err(ObjectStoreError::PartialConfiguration),
    };
    let client = AmazonS3Builder::new()
        .with_client_options(
            ClientOptions::new()
                .with_allow_http(true)
                .with_connect_timeout(Duration::from_secs(3))
                .with_timeout(Duration::from_secs(15)),
        )
        .with_retry(RetryConfig {
            max_retries: 1,
            retry_timeout: Duration::from_secs(20),
            ..RetryConfig::default()
        })
        .with_endpoint(endpoint.trim_end_matches('/'))
        .with_region(region)
        .with_bucket_name(bucket)
        .with_access_key_id(access)
        .with_secret_access_key(secret)
        .with_virtual_hosted_style_request(false)
        .with_unsigned_payload(false)
        .build()
        .map_err(|_| ObjectStoreError::Configuration)?;
    Ok(Some(Arc::new(S3(client))))
}

fn setting(
    name: &'static str,
    valid: impl FnOnce(&str) -> bool,
) -> Result<Option<String>, ObjectStoreError> {
    match env::var(name) {
        Err(env::VarError::NotPresent) => Ok(None),
        Ok(value) if value.is_empty() => Ok(None),
        Ok(value) if valid(&value) => Ok(Some(value)),
        _ => Err(ObjectStoreError::Setting(name)),
    }
}

fn valid_bucket(value: &str) -> bool {
    let name = |c: u8| c.is_ascii_lowercase() || c.is_ascii_digit();
    let bytes = value.as_bytes();
    (3..=63).contains(&bytes.len())
        && bytes.first().copied().is_some_and(name)
        && bytes.last().copied().is_some_and(name)
        && bytes.iter().all(|&c| name(c) || matches!(c, b'.' | b'-'))
}

struct S3(AmazonS3);

fn object_path(key: &str) -> Result<Path, ObjectStoreError> {
    Path::parse(key).map_err(|_| ObjectStoreError::Request)
}

#[async_trait]
impl ObjectStore for S3 {
    async fn probe(&self) -> Result<(), ObjectStoreError> {
        let prefix = Path::from("readiness");
        self.0
            .list(Some(&prefix))
            .try_next()
            .await
            .map_err(|_| ObjectStoreError::Request)?;
        Ok(())
    }

    async fn put(&self, key: &str, bytes: Bytes) -> Result<(), ObjectStoreError> {
        self.0
            .put(&object_path(key)?, bytes.into())
            .await
            .map_err(|_| ObjectStoreError::Request)?;
        Ok(())
    }

    async fn get(&self, key: &str) -> Result<Option<Bytes>, ObjectStoreError> {
        match self.0.get(&object_path(key)?).await {
            Ok(result) => result
                .bytes()
                .await
                .map(Some)
                .map_err(|_| ObjectStoreError::Request),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(_) => Err(ObjectStoreError::Request),
        }
    }

    async fn exists(&self, key: &str) -> Result<bool, ObjectStoreError> {
        match self.0.head(&object_path(key)?).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(_) => Err(ObjectStoreError::Request),
        }
    }

    async fn delete(&self, key: &str) -> Result<(), ObjectStoreError> {
        match self.0.delete(&object_path(key)?).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(_) => Err(ObjectStoreError::Request),
        }
    }

    async fn delete_prefix(&self, prefix: &str) -> Result<(), ObjectStoreError> {
        let Some(directory) = prefix.strip_suffix('/').filter(|part| !part.is_empty()) else {
            return Err(ObjectStoreError::Request);
        };
        let directory = object_path(directory)?;
        let mut entries = self.0.list(Some(&directory));
        while let Some(entry) = entries
            .try_next()
            .await
            .map_err(|_| ObjectStoreError::Request)?
        {
            if entry.location.as_ref().starts_with(prefix) {
                self.delete(entry.location.as_ref()).await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use uuid::Uuid;

    #[tokio::test]
    #[ignore = "requires OBJECT_STORE_* pointing to a real S3-compatible bucket"]
    async fn live_s3_round_trip() {
        let store = super::from_env()
            .unwrap()
            .expect("configure OBJECT_STORE_*");
        store.probe().await.unwrap();
        let prefix = format!("session-files-port-test/{}/", Uuid::now_v7());
        let key = format!("{prefix}object");
        let other = format!("{}-other/object", prefix.trim_end_matches('/'));
        let content = Bytes::from_static(&[0, 1, 255, 128]);
        let outcome = async {
            store.put(&key, content.clone()).await?;
            store.put(&other, content.clone()).await?;
            let received = store.get(&key).await?;
            store.delete_prefix(&prefix).await?;
            let after = store.get(&key).await?;
            let neighbor = store.get(&other).await?;
            Ok::<_, super::ObjectStoreError>((received, after, neighbor))
        }
        .await;
        let cleanup = (store.delete(&key).await, store.delete(&other).await);
        assert_eq!(
            outcome.unwrap(),
            (Some(content.clone()), None, Some(content))
        );
        cleanup.0.unwrap();
        cleanup.1.unwrap();
    }
}
