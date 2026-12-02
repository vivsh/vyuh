//! Conditional publication for the S3-compatible backend.
use super::{FileStorageError, S3Storage, StorageName, store_error};
use axum::http::{HeaderValue, Method, header::IF_NONE_MATCH};
use object_store::{
    ClientOptions, MultipartId, ObjectStoreExt, RetryConfig,
    aws::{AmazonS3, AmazonS3Builder},
    client::{
        HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse,
        HttpService, ReqwestConnector,
    },
    multipart::MultipartStore,
    path::Path,
};
use tokio::io::{AsyncRead, AsyncReadExt};

const PART_BYTES: usize = 8 * 1024 * 1024;
const MAX_PARTS: usize = 10_000;

/// Reuse one data-plane pool without changing the SDK's separate metadata/STS transport options.
pub(super) fn clients(
    builder: AmazonS3Builder,
    local_http: bool,
) -> object_store::Result<(AmazonS3, AmazonS3)> {
    // Resolve the credential chain once using the SDK's native identity transports.
    let credentials = builder.clone().build()?.credentials().clone();
    let options = ClientOptions::default().with_allow_http(local_http);
    let pool = ReqwestConnector::default().connect(&options)?;
    handles(
        builder
            .with_credentials(credentials)
            .with_client_options(options),
        pool,
    )
}

fn handles(
    builder: AmazonS3Builder,
    pool: HttpClient,
) -> object_store::Result<(AmazonS3, AmazonS3)> {
    let normal = builder
        .clone()
        .with_http_connector(SharedPool(pool.clone()))
        .build()?;
    let create = builder
        .with_http_connector(SharedPool(HttpClient::new(CreateCommit(pool))))
        .with_retry(RetryConfig {
            max_retries: 0,
            ..Default::default()
        })
        .build()?;
    Ok((normal, create))
}

#[derive(Debug)]
struct SharedPool(HttpClient);

impl HttpConnector for SharedPool {
    fn connect(&self, _: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(self.0.clone())
    }
}

/// The create handle accepts only SDK publication requests. No unconditioned request can escape.
#[derive(Debug)]
struct CreateCommit(HttpClient);

#[async_trait::async_trait]
impl HttpService for CreateCommit {
    async fn call(&self, mut request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let query = request.uri().query();
        let single = request.method() == Method::PUT && query.is_none_or(str::is_empty);
        let complete = request.method() == Method::POST
            && query
                .and_then(|q| q.strip_prefix("uploadId="))
                .is_some_and(|id| !id.is_empty() && !id.contains('&'));
        if !single && !complete {
            return Err(HttpError::new(
                HttpErrorKind::Unknown,
                std::io::Error::other("unexpected S3 create commit request"),
            ));
        }
        // Like the SDK's own create-only multipart copy, this ordinary HTTP precondition
        // is added after SigV4 signing. No signed headers or payload bytes are modified.
        request
            .headers_mut()
            .insert(IF_NONE_MATCH, HeaderValue::from_static("*"));
        self.0.execute(request).await
    }
}

impl S3Storage {
    /// A single bounded part is enough to decide between PUT and multipart without knowing the length.
    pub(in crate::file_storage) async fn create(
        &self,
        name: &StorageName,
        mut reader: impl AsyncRead + Unpin + Send,
    ) -> Result<(), FileStorageError> {
        let key = self.key(name)?;
        let first = read_part(&mut reader).await?;
        if first.len() < PART_BYTES {
            return self
                .create_client
                .put(&key, first.into())
                .await
                .map(|_| ())
                .map_err(commit_error);
        }
        let id = self
            .client
            .create_multipart(&key)
            .await
            .map_err(store_error)?;
        let result = self.publish_parts(&key, &id, first, &mut reader).await;
        if result.is_err() && self.client.abort_multipart(&key, &id).await.is_err() {
            // Bucket lifecycle cleanup covers interrupted processes and best-effort abort failures.
            tracing::debug!(
                "could not abort S3 multipart create; preserving original write outcome"
            );
        }
        result
    }

    /// Stage sequential parts with the ordinary handle; only the final atomic publication is conditional.
    async fn publish_parts(
        &self,
        key: &Path,
        id: &MultipartId,
        mut part: Vec<u8>,
        reader: &mut (impl AsyncRead + Unpin + Send),
    ) -> Result<(), FileStorageError> {
        let mut parts = Vec::new();
        while !part.is_empty() {
            if parts.len() == MAX_PARTS {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "S3 create exceeds 10,000 8 MiB parts",
                )
                .into());
            }
            let last = part.len() < PART_BYTES;
            parts.push(
                self.client
                    .put_part(key, id, parts.len(), part.into())
                    .await
                    .map_err(store_error)?,
            );
            if last {
                break;
            }
            part = read_part(reader).await?;
        }
        self.create_client
            .complete_multipart(key, id, parts)
            .await
            .map(|_| ())
            .map_err(commit_error)
    }
}

async fn read_part(reader: &mut (impl AsyncRead + Unpin)) -> std::io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    reader.take(PART_BYTES as u64).read_to_end(&mut buf).await?;
    Ok(buf)
}

/// Only a first-attempt destination 412 proves a collision. The SDK also calls a 409
/// AlreadyExists; that is not equivalent, and transport failures may follow a successful commit.
fn commit_error(error: object_store::Error) -> FileStorageError {
    match error {
        object_store::Error::Precondition { .. } => FileStorageError::AlreadyExists,
        other => store_error(other),
    }
}

#[cfg(test)]
#[path = "tests/s3_create.rs"]
mod tests;
