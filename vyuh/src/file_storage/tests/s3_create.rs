use super::*;
use crate::StorageBackend;
use axum::http::{
    StatusCode,
    header::{AUTHORIZATION, ETAG},
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::SeqCst},
};

/// A transport below the SDK and condition adapter; observes the requests a server would receive.
#[derive(Debug, Clone, Default)]
struct Wire {
    commits: Arc<AtomicUsize>,
    parts: Arc<AtomicUsize>,
    aborts: Arc<AtomicUsize>,
}

impl Wire {
    /// Script destination responses independently of errors on part upload or cleanup.
    fn commit(&self, key: &str, condition: Option<&HeaderValue>) -> Result<StatusCode, HttpError> {
        assert_eq!(
            condition.and_then(|v| v.to_str().ok()),
            (!key.ends_with("/overwrite")).then_some("*")
        );
        self.commits.fetch_add(1, SeqCst);
        match key.rsplit('/').next() {
            Some("lost") => Err(HttpError::new(
                HttpErrorKind::Interrupted,
                std::io::Error::other("ack lost"),
            )),
            Some("exists") => Ok(StatusCode::PRECONDITION_FAILED),
            Some("conflict") => Ok(StatusCode::CONFLICT),
            _ => Ok(StatusCode::OK),
        }
    }
}

#[async_trait::async_trait]
impl HttpService for Wire {
    async fn call(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
        let key = req.uri().path();
        assert!(req.headers().contains_key(AUTHORIZATION));
        let condition = req.headers().get(IF_NONE_MATCH);
        let q = req.uri().query().unwrap_or("");
        let mut code = StatusCode::OK;
        let mut xml = "";
        match (req.method(), q) {
            (&Method::POST, "uploads=") => {
                assert!(condition.is_none());
                xml = "<InitiateMultipartUploadResult><UploadId>id</UploadId></InitiateMultipartUploadResult>";
            }
            (&Method::PUT, q) if q.contains("partNumber=") && q.contains("uploadId=id") => {
                assert!(condition.is_none());
                self.parts.fetch_add(1, SeqCst);
                if key.ends_with("/badpart") {
                    code = StatusCode::PRECONDITION_FAILED;
                }
            }
            (&Method::DELETE, "uploadId=id") => {
                assert!(condition.is_none());
                self.aborts.fetch_add(1, SeqCst);
                // Failed cleanup must not hide the classified commit result.
                code = StatusCode::FORBIDDEN;
            }
            (&Method::PUT, "") | (&Method::POST, "uploadId=id") => {
                code = self.commit(key, condition)?;
                xml = "<CompleteMultipartUploadResult><ETag>tag</ETag></CompleteMultipartUploadResult>";
            }
            _ => {
                return Err(HttpError::new(
                    HttpErrorKind::Unknown,
                    std::io::Error::other("unexpected request"),
                ));
            }
        }
        let mut response = HttpResponse::new(xml.to_string().into());
        *response.status_mut() = code;
        response
            .headers_mut()
            .insert(ETAG, HeaderValue::from_static("\"tag\""));
        Ok(response)
    }
}

/// Build real SDK handles over an isolated test transport.
fn fixture() -> Result<(S3Storage, Wire), crate::Error> {
    let builder = AmazonS3Builder::new()
        .with_access_key_id("fixture")
        .with_secret_access_key("fixture")
        .with_bucket_name("bucket")
        .with_region("auto")
        .with_endpoint("https://fixture.invalid");
    let wire = Wire::default();
    let (normal, create_client) =
        handles(builder, HttpClient::new(wire.clone())).map_err(store_error)?;
    Ok((
        S3Storage {
            client: Arc::new(normal),
            create_client,
            prefix: None,
            base_url: None,
        },
        wire,
    ))
}

/// Both paths condition only publication, and an interrupted acknowledgement is never retried as a collision.
#[tokio::test]
async fn conditional_publication() -> Result<(), crate::Error> {
    let (store, wire) = fixture()?;
    for len in [0, 17, PART_BYTES, PART_BYTES + 1] {
        let data = vec![7; len];
        let before = wire.parts.load(SeqCst);
        store
            .create(&StorageName::new("ok")?, data.as_slice())
            .await?;
        assert_eq!(
            wire.parts.load(SeqCst) - before,
            if len < PART_BYTES {
                0
            } else {
                len.div_ceil(PART_BYTES)
            }
        );
        for key in ["exists", "conflict", "lost"] {
            let before = wire.commits.load(SeqCst);
            let outcome = store.create(&StorageName::new(key)?, data.as_slice()).await;
            if key == "exists" {
                assert!(matches!(outcome, Err(FileStorageError::AlreadyExists)));
            } else {
                assert!(matches!(outcome, Err(FileStorageError::Upstream)));
            }
            assert_eq!(wire.commits.load(SeqCst) - before, 1);
        }
        store
            .write(&StorageName::new("overwrite")?, data.as_slice())
            .await?;
    }
    assert_eq!(wire.aborts.load(SeqCst), 6);
    Ok(())
}

/// Failed parts and a reader failing after its first full part abort without ever publishing.
#[tokio::test]
async fn staging_failure() -> Result<(), crate::Error> {
    use axum::body::Bytes;
    use tokio_util::io::StreamReader;
    let (store, wire) = fixture()?;
    let input = Bytes::from(vec![1; PART_BYTES]);
    assert!(matches!(
        store
            .create(&StorageName::new("badpart")?, input.as_ref())
            .await,
        Err(FileStorageError::Upstream)
    ));
    let broken = StreamReader::new(futures::stream::iter([
        Ok(input),
        Err(std::io::Error::other("input failed")),
    ]));
    assert!(matches!(
        store.create(&StorageName::new("failed")?, broken).await,
        Err(FileStorageError::Io(_))
    ));
    assert_eq!(wire.aborts.load(SeqCst), 2);
    assert_eq!(wire.commits.load(SeqCst), 0);
    Ok(())
}
