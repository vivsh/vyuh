use super::{FileStorage, FileStorageError, StorageName, storage::Backend};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ring::hmac;
use std::{future::IntoFuture, pin::Pin};

const MAX_CURSOR: usize = 16 * 1024;
/// One page of logical names. Continue until the cursor is absent.
#[derive(Debug)]
pub struct StoragePage {
    /// Logical keys relative to the selected store.
    pub names: Vec<StorageName>,
    /// Pass to `after` with the same store, prefix and limit; absent on the final page.
    pub next_cursor: Option<String>,
}

/// A literal prefix query on one mount. Await it to enumerate a single page.
#[must_use]
pub struct StorageList<'a> {
    store: &'a FileStorage,
    prefix: &'a str,
    limit: usize,
    after: Option<&'a str>,
}
impl FileStorage {
    /// Lists up to 100 names from the root unless narrowed by the caller.
    pub fn list(&self) -> StorageList<'_> {
        StorageList {
            store: self,
            prefix: "",
            limit: 100,
            after: None,
        }
    }
}

impl<'a> StorageList<'a> {
    /// Matches the exact UTF-8 prefix. A trailing slash is significant.
    pub fn prefix(mut self, prefix: &'a str) -> Self {
        self.prefix = prefix;
        self
    }
    /// Requests 1–1000 names; invalid limits fail on await.
    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }
    /// Continues the same concrete store, prefix and page size.
    pub fn after(mut self, cursor: &'a str) -> Self {
        self.after = Some(cursor);
        self
    }

    /// Authenticates query scope before any directory or provider access.
    async fn page(self) -> Result<StoragePage, FileStorageError> {
        validate_prefix(self.prefix)?;
        if !(1..=1000).contains(&self.limit) {
            return Err(FileStorageError::InvalidList {
                reason: "limit must be 1 through 1000",
            });
        }
        let key = query_key(&self.store.cursor_key, self.prefix, self.limit);
        let position = self.after.map(|c| decode(&key, c)).transpose()?;
        let (names, next) = match &self.store.backend {
            Backend::Local(store) => {
                super::walk::page(store, self.prefix, self.limit, position).await?
            }
            #[cfg(feature = "storage-s3")]
            Backend::S3(_) => {
                return Err(FileStorageError::Unsupported {
                    store: self.store.name.to_string(),
                    operation: "list",
                    reason: "the S3 listing client does not expose structured provider failure statuses",
                });
            }
        };
        Ok(StoragePage {
            names,
            next_cursor: next.map(|p| encode(&key, &p)).transpose()?,
        })
    }
}
impl<'a> IntoFuture for StorageList<'a> {
    type Output = Result<StoragePage, FileStorageError>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;
    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.page())
    }
}

fn validate_prefix(prefix: &str) -> Result<(), FileStorageError> {
    if prefix.starts_with('/')
        || prefix.contains("//")
        || prefix.contains('\\')
        || prefix.bytes().any(|b| b.is_ascii_control())
        || prefix
            .split('/')
            .any(|s| s == ".." || super::path::reserved(s))
        || prefix.split_inclusive('/').any(|s| s == "./")
    {
        return Err(FileStorageError::InvalidList {
            reason: "prefix must be a literal relative key prefix without traversal or reserved components",
        });
    }
    Ok(())
}

fn query_key(store: &[u8; 32], prefix: &str, limit: usize) -> hmac::Key {
    let mut hash = blake3::Hasher::new_keyed(store);
    hash.update(&(limit as u64).to_be_bytes());
    hash.update(prefix.as_bytes());
    hmac::Key::new(hmac::HMAC_SHA256, hash.finalize().as_bytes())
}
fn encode(key: &hmac::Key, position: &str) -> Result<String, FileStorageError> {
    let mut data = Vec::with_capacity(position.len() + 33);
    data.push(1);
    data.extend_from_slice(position.as_bytes());
    let tag = hmac::sign(key, &data);
    data.extend_from_slice(tag.as_ref());
    let token = URL_SAFE_NO_PAD.encode(data);
    if token.len() > MAX_CURSOR {
        return Err(FileStorageError::InvalidList {
            reason: "backend continuation exceeds cursor limit",
        });
    }
    Ok(token)
}
fn decode(key: &hmac::Key, token: &str) -> Result<String, FileStorageError> {
    let bad = || FileStorageError::InvalidCursor;
    if token.len() > MAX_CURSOR {
        return Err(bad());
    }
    let data = URL_SAFE_NO_PAD.decode(token).map_err(|_| bad())?;
    let (body, tag) = data
        .split_at_checked(data.len().checked_sub(32).ok_or_else(bad)?)
        .ok_or_else(bad)?;
    hmac::verify(key, body, tag).map_err(|_| bad())?;
    let pos = body
        .strip_prefix(&[1])
        .filter(|p| !p.is_empty())
        .ok_or_else(bad)?;
    String::from_utf8(pos.to_vec()).map_err(|_| bad())
}
