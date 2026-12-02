//! Authorized runtime file delivery over GET and HEAD.
use super::FileResponse;
use crate::{
    FileStorageError, Site, StorageName,
    callables::{ArgPart, IntoArgPart},
    file_storage::storage::Backend,
};
use axum::{
    body::Body,
    extract::{ConnectInfo, FromRequestParts},
    http::{HeaderMap, Method, StatusCode, header::*, request::Parts},
    response::IntoResponse,
};
use std::{net::SocketAddr, time::SystemTime};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::ReaderStream;

/// Request-scoped file delivery. The handler authorizes access before calling `serve`.
pub struct Files {
    site: Site,
    head: bool,
    headers: HeaderMap,
    marked_peer: Option<std::net::IpAddr>,
}

/// Selects delivery settings and bytes from one mount for this request.
pub struct StoreFiles<'a> {
    request: &'a Files,
    store: &'a crate::FileStorage,
}

impl StoreFiles<'_> {
    /// Delivers only from this mount after validating the storage key.
    pub async fn serve(&self, name: impl AsRef<str>) -> Result<FileResponse, FileStorageError> {
        self.request
            .deliver(self.store, &StorageName::new(name.as_ref())?)
            .await
    }
}

impl IntoArgPart for Files {
    fn into_arg_part() -> ArgPart {
        ArgPart::Ignore
    }
}
impl FromRequestParts<Site> for Files {
    type Rejection = StatusCode;
    async fn from_request_parts(parts: &mut Parts, site: &Site) -> Result<Self, Self::Rejection> {
        if parts.method != Method::GET && parts.method != Method::HEAD {
            return Err(StatusCode::METHOD_NOT_ALLOWED);
        }
        let peer = parts
            .extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map(|peer| peer.0.ip());
        let mut marker = parts.headers.get_all("x-vyuh-accel").iter();
        let accel = marker.next().is_some_and(|v| v == "1") && marker.next().is_none();
        let mut headers = HeaderMap::new();
        for key in [RANGE, IF_RANGE, IF_MODIFIED_SINCE, IF_NONE_MATCH] {
            if let Some(value) = parts.headers.get(&key) {
                headers.insert(key, value.clone());
            }
        }
        Ok(Self {
            site: site.clone(),
            head: parts.method == Method::HEAD,
            headers,
            marked_peer: peer.filter(|_| accel),
        })
    }
}

impl Files {
    /// Selects one named mount or fails without serving or inspecting an object.
    pub fn using(&self, name: crate::StoreName<'_>) -> Result<StoreFiles<'_>, FileStorageError> {
        Ok(StoreFiles {
            request: self,
            store: self.site.file_storage().using(name)?,
        })
    }
    /// Delivers the selected object or returns a storage failure. Supports a single byte range.
    pub async fn serve(&self, name: impl AsRef<str>) -> Result<FileResponse, FileStorageError> {
        self.deliver(self.site.file_storage(), &StorageName::new(name.as_ref())?)
            .await
    }

    /// Only a trusted peer of the selected local mount may receive its handoff header.
    async fn deliver(
        &self,
        store: &crate::FileStorage,
        name: &StorageName,
    ) -> Result<FileResponse, FileStorageError> {
        let nginx = match store.backend() {
            Backend::Local(local) => local.nginx.as_ref(),
            #[cfg(feature = "storage-s3")]
            Backend::S3(_) => None,
        };
        let mut response = if let Some(conf) = nginx.filter(|n| {
            self.marked_peer
                .is_some_and(|ip| n.trusted_peers.contains(&ip))
        }) {
            let mut response = Body::empty().into_response();
            response.headers_mut().insert(
                "x-accel-redirect",
                HeaderValue::from_str(&name.under(&conf.internal_prefix))
                    .map_err(|_| FileStorageError::InvalidDisposition)?,
            );
            response
        } else {
            match store.backend() {
                #[cfg(feature = "storage-s3")]
                Backend::S3(store) => self.remote(store, name).await?,
                Backend::Local(store) => self.local(store, name).await?,
            }
        };
        response.headers_mut().insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        );
        response
            .headers_mut()
            .insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
        response.headers_mut().insert(
            "x-content-type-options",
            HeaderValue::from_static("nosniff"),
        );
        Ok(FileResponse { response })
    }

    /// Serves metadata and a selected byte range from the same open descriptor.
    async fn local(
        &self,
        store: &crate::LocalStorage,
        name: &StorageName,
    ) -> Result<axum::response::Response, FileStorageError> {
        let (mut file, meta) = store.file(name).await?;
        let (mut response, range) = self.response(meta.len(), meta.modified().ok(), None)?;
        if let Some((start, len)) = range {
            if start != 0 {
                file.seek(std::io::SeekFrom::Start(start)).await?;
            }
            *response.body_mut() =
                Body::from_stream(ReaderStream::with_capacity(file.take(len), 64 * 1024));
        }
        Ok(response)
    }

    /// Resolves preconditions before ranges and describes the exact bytes needed for GET.
    fn response(
        &self,
        size: u64,
        modified: Option<SystemTime>,
        etag: Option<&str>,
    ) -> Result<(axum::response::Response, Option<(u64, u64)>), FileStorageError> {
        let mut response = Body::empty().into_response();
        let headers = response.headers_mut();
        headers.insert(ACCEPT_RANGES, HeaderValue::from_static("bytes"));
        let date = modified
            .and_then(|time| time.duration_since(SystemTime::UNIX_EPOCH).ok())
            .filter(|d| d.as_secs() < 253402300800)
            .map(|d| {
                httpdate::fmt_http_date(
                    SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(d.as_secs()),
                )
            });
        if let Some(date) = &date {
            headers.insert(LAST_MODIFIED, header_value(date)?);
        }
        if let Some(tag) = etag {
            headers.insert(ETAG, header_value(tag)?);
        }
        if self.unchanged(etag, date.as_deref()) {
            *response.status_mut() = StatusCode::NOT_MODIFIED;
            return Ok((response, None));
        }
        let range = self.requested_range(date.as_deref(), etag);
        let (start, len) = if let Some(raw) = range {
            let Some((start, end)) = byte_range(raw, size) else {
                *response.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
                response
                    .headers_mut()
                    .insert(CONTENT_RANGE, header_value(&format!("bytes */{size}"))?);
                return Ok((response, None));
            };
            *response.status_mut() = StatusCode::PARTIAL_CONTENT;
            response.headers_mut().insert(
                CONTENT_RANGE,
                header_value(&format!("bytes {start}-{end}/{size}"))?,
            );
            (start, end - start + 1)
        } else {
            (0, size)
        };
        response
            .headers_mut()
            .insert(CONTENT_LENGTH, HeaderValue::from(len));
        Ok((response, (!self.head && len != 0).then_some((start, len))))
    }

    fn value(&self, key: HeaderName) -> Option<&str> {
        self.headers.get(key).and_then(|v| v.to_str().ok())
    }

    /// A supplied entity-tag condition takes precedence over a modification date.
    fn unchanged(&self, etag: Option<&str>, date: Option<&str>) -> bool {
        match self.value(IF_NONE_MATCH) {
            Some(tags) => tags.split(',').map(str::trim).any(|tag| {
                tag == "*"
                    || etag
                        .is_some_and(|e| tag.trim_start_matches("W/") == e.trim_start_matches("W/"))
            }),
            None => self
                .value(IF_MODIFIED_SINCE)
                .and_then(|v| httpdate::parse_http_date(v).ok())
                .zip(date.and_then(|v| httpdate::parse_http_date(v).ok()))
                .is_some_and(|(limit, time)| time <= limit),
        }
    }

    fn requested_range(&self, date: Option<&str>, etag: Option<&str>) -> Option<&str> {
        let use_range = self
            .value(IF_RANGE)
            .is_none_or(|v| Some(v) == date || (!v.starts_with("W/") && Some(v) == etag));
        self.value(RANGE)
            .filter(|v| use_range && !self.head && !v.contains(','))
            .and_then(|v| v.strip_prefix("bytes="))
    }

    /// Uses one upstream request for ordinary GET/HEAD. For byte ranges, pin the GET
    /// to the metadata version or ETag observed while evaluating the range.
    #[cfg(feature = "storage-s3")]
    async fn remote(
        &self,
        store: &crate::file_storage::s3::S3Storage,
        name: &StorageName,
    ) -> Result<axum::response::Response, FileStorageError> {
        use futures::TryStreamExt;
        use object_store::GetOptions;
        let metadata_only = self.head || self.headers.contains_key(RANGE);
        let result = store
            .get(
                name,
                GetOptions {
                    head: metadata_only,
                    ..Default::default()
                },
            )
            .await?;
        let meta = &result.meta;
        let (mut response, range) = self.response(
            meta.size,
            Some(meta.last_modified.into()),
            meta.e_tag.as_deref(),
        )?;
        if let Some((start, len)) = range {
            let body = if metadata_only {
                if meta.version.is_none() && meta.e_tag.is_none() {
                    return Err(FileStorageError::Upstream);
                }
                store
                    .get(
                        name,
                        GetOptions {
                            range: Some((start..start + len).into()),
                            if_match: meta.e_tag.clone(),
                            version: meta.version.clone(),
                            ..Default::default()
                        },
                    )
                    .await?
            } else {
                result
            };
            *response.body_mut() =
                Body::from_stream(body.into_stream().map_err(|_| FileStorageError::Upstream));
        }
        Ok(response)
    }
}

fn header_value(value: &str) -> Result<HeaderValue, FileStorageError> {
    HeaderValue::from_str(value).map_err(|_| FileStorageError::InvalidDisposition)
}

/// Resolves one inclusive byte range, clamping a suffix or end to the actual size.
fn byte_range(raw: &str, size: u64) -> Option<(u64, u64)> {
    let last = size.checked_sub(1)?;
    let (start, end) = raw.split_once('-')?;
    let number = |v: &str| {
        v.bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| v.parse::<u64>().ok())
            .flatten()
    };
    if start.is_empty() {
        let count = number(end)?;
        return (count > 0).then(|| (size.saturating_sub(count), last));
    }
    let start = number(start)?;
    let end = if end.is_empty() {
        last
    } else {
        number(end)?.min(last)
    };
    (start <= end).then_some((start, end))
}
