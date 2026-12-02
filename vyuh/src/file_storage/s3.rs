//! Shared S3-compatible client for AWS and Cloudflare R2.
#[path = "s3_create.rs"]
mod create;

use super::{FileStorageError, S3Conf, StorageBackend, StorageName, StorageReader};
use futures::TryStreamExt;
use object_store::{
    GetOptions, GetResult, ObjectStore, ObjectStoreExt,
    aws::{AmazonS3, AmazonS3Builder},
    path::Path,
};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};

pub(crate) struct S3Storage {
    client: Arc<AmazonS3>,
    create_client: AmazonS3,
    prefix: Option<StorageName>,
    pub(super) base_url: Option<String>,
}

impl S3Storage {
    /// Builds the reusable client. Only loopback emulator endpoints may use plain HTTP.
    pub(super) fn new(
        conf: &S3Conf,
        base_url: Option<String>,
    ) -> Result<Self, crate::conf::ConfError> {
        let invalid = |field: &str| {
            crate::conf::ConfError::Other(format!(
                "invalid uploads.s3.{field}; check S3 bucket, region and endpoint configuration"
            ))
        };
        if conf.bucket.trim().is_empty()
            || !conf
                .bucket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b".-".contains(&b))
        {
            return Err(invalid("bucket"));
        }
        if conf.region.trim().is_empty() {
            return Err(invalid("region"));
        }
        let mut client = credential_builder(conf.credential_env_prefix.as_deref())?
            .with_region(&conf.region)
            .with_bucket_name(&conf.bucket);
        let mut local_http = false;
        if let Some(endpoint) = &conf.endpoint {
            let url = url::Url::parse(endpoint).map_err(|_| invalid("endpoint"))?;
            local_http = allow_http(&url).ok_or_else(|| invalid("endpoint"))?;
            client = client.with_endpoint(endpoint).with_allow_http(local_http);
        }
        let (client, create_client) = create::clients(client, local_http).map_err(|_| {
            crate::conf::ConfError::Other(
                "could not initialize uploads.s3; check location and deployment credentials".into(),
            )
        })?;
        Ok(Self {
            client: Arc::new(client),
            create_client,
            prefix: conf.prefix.clone(),
            base_url,
        })
    }
    fn key(&self, name: &StorageName) -> Result<Path, FileStorageError> {
        let path = match &self.prefix {
            Some(prefix) => Path::parse(format!("{prefix}/{name}")),
            None => Path::parse(name.as_str()),
        };
        path.map_err(|_| FileStorageError::InvalidName {
            name: name.to_string(),
            reason: "invalid object key".into(),
        })
    }
    pub(crate) async fn get(
        &self,
        name: &StorageName,
        options: GetOptions,
    ) -> Result<GetResult, FileStorageError> {
        self.client
            .get_opts(&self.key(name)?, options)
            .await
            .map_err(store_error)
    }
}

/// Loads credential sources, leaving transport policy and bucket selection to site config.
fn credential_builder(prefix: Option<&str>) -> Result<AmazonS3Builder, crate::conf::ConfError> {
    use object_store::aws::AmazonS3ConfigKey as Key;
    let mut builder = AmazonS3Builder::new();
    if let Some(prefix) = prefix {
        return scoped_credentials(prefix);
    }
    for (env, key) in [
        ("AWS_ACCESS_KEY_ID", Key::AccessKeyId),
        ("AWS_SECRET_ACCESS_KEY", Key::SecretAccessKey),
        ("AWS_SESSION_TOKEN", Key::Token),
        ("AWS_WEB_IDENTITY_TOKEN_FILE", Key::WebIdentityTokenFile),
        ("AWS_ROLE_ARN", Key::RoleArn),
        ("AWS_ROLE_SESSION_NAME", Key::RoleSessionName),
        (
            "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
            Key::ContainerCredentialsRelativeUri,
        ),
        (
            "AWS_CONTAINER_CREDENTIALS_FULL_URI",
            Key::ContainerCredentialsFullUri,
        ),
        (
            "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
            Key::ContainerAuthorizationTokenFile,
        ),
    ] {
        if let Ok(value) = std::env::var(env) {
            builder = builder.with_config(key, value);
        }
    }
    Ok(builder)
}

/// Only loopback transports may use HTTP, and endpoint overrides may not carry credentials.
fn allow_http(url: &url::Url) -> Option<bool> {
    let local = url.scheme() == "http"
        && url.host_str().is_some_and(|host| {
            host == "localhost"
                || host
                    .trim_matches(['[', ']'])
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        });
    if (!local && url.scheme() != "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/"
    {
        return None;
    }

    Some(local)
}

/// An explicit credential source never falls back to ambient identity.
fn scoped_credentials(prefix: &str) -> Result<AmazonS3Builder, crate::conf::ConfError> {
    use object_store::aws::AmazonS3ConfigKey as Key;
    let mut builder = AmazonS3Builder::new();

    if prefix.is_empty()
        || !prefix.ends_with('_')
        || !prefix
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err(crate::conf::ConfError::Other(
            "uploads.s3.credential_env_prefix must be an uppercase variable prefix ending in '_'"
                .into(),
        ));
    }
    for (suffix, key) in [
        ("AWS_ACCESS_KEY_ID", Key::AccessKeyId),
        ("AWS_SECRET_ACCESS_KEY", Key::SecretAccessKey),
    ] {
        let env = format!("{prefix}{suffix}");
        let value = std::env::var(&env)
            .ok()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| {
                crate::conf::ConfError::Other(format!("missing storage credential variable {env}"))
            })?;
        builder = builder.with_config(key, value);
    }
    if let Ok(token) = std::env::var(format!("{prefix}AWS_SESSION_TOKEN")) {
        builder = builder.with_config(Key::Token, token);
    }

    Ok(builder)
}

/// Converts remote failures without propagating credential-bearing URLs or request dumps.
fn store_error(e: object_store::Error) -> FileStorageError {
    match e {
        object_store::Error::NotFound { .. } => {
            std::io::Error::from(std::io::ErrorKind::NotFound).into()
        }
        object_store::Error::PermissionDenied { .. }
        | object_store::Error::Unauthenticated { .. } => FileStorageError::StorageAccess,
        _ => FileStorageError::Upstream,
    }
}

impl StorageBackend for S3Storage {
    async fn open(&self, name: &StorageName) -> Result<StorageReader, FileStorageError> {
        let stream = self
            .get(name, GetOptions::default())
            .await?
            .into_stream()
            .map_err(|_| std::io::Error::other("file storage read failed"));
        Ok(Box::pin(tokio_util::io::StreamReader::new(stream)))
    }
    /// Reads sequentially with bounded memory and at most one outstanding multipart part.
    async fn write(
        &self,
        name: &StorageName,
        mut reader: impl AsyncRead + Unpin + Send,
    ) -> Result<(), FileStorageError> {
        let mut writer = object_store::buffered::BufWriter::with_capacity(
            self.client.clone(),
            self.key(name)?,
            8 * 1024 * 1024,
        )
        .with_max_concurrency(1);
        let mut buffer = vec![0; 64 * 1024];
        loop {
            let count = match reader.read(&mut buffer).await {
                Ok(n) => n,
                Err(e) => {
                    writer.abort().await.map_err(store_error)?;
                    return Err(e.into());
                }
            };
            if count == 0 {
                break;
            }
            if let Err(error) = writer
                .put(axum::body::Bytes::copy_from_slice(&buffer[..count]))
                .await
            {
                writer.abort().await.map_err(store_error)?;
                return Err(store_error(error));
            }
        }
        writer.shutdown().await.map_err(|e| {
            e.into_inner()
                .and_then(|source| source.downcast::<object_store::Error>().ok())
                .map_or(FileStorageError::Upstream, |e| store_error(*e))
        })
    }
    async fn delete(&self, name: &StorageName) -> Result<(), FileStorageError> {
        match self.client.delete(&self.key(name)?).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(store_error(e)),
        }
    }
}
