use super::{FileStorageError, LocalStorage, StorageName};
use crate::routes::multipart::UploadedFile;
use std::pin::Pin;
use tokio::io::AsyncRead;

/// Bounded, asynchronous view of one stored object.
pub type StorageReader = Pin<Box<dyn AsyncRead + Send>>;

/// Publication policy for a complete object at an exact storage key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteMode {
    /// Replace any previous object (the behavior of `FileStorage::write`).
    Overwrite,
    /// Publish only if absent, otherwise return `FileStorageError::AlreadyExists`.
    Create,
}
/// Portable operations on a single runtime file store.
pub trait StorageBackend: Send + Sync {
    /// Opens the complete object or returns a storage error.
    fn open(
        &self,
        name: &StorageName,
    ) -> impl Future<Output = Result<StorageReader, FileStorageError>> + Send;
    /// Replaces the named object after the reader reaches EOF successfully.
    fn write(
        &self,
        name: &StorageName,
        reader: impl AsyncRead + Unpin + Send,
    ) -> impl Future<Output = Result<(), FileStorageError>> + Send;
    /// Deletes an object, succeeding if it was already absent.
    fn delete(
        &self,
        name: &StorageName,
    ) -> impl Future<Output = Result<(), FileStorageError>> + Send;
}

/// The storage backend selected during site assembly.
pub struct FileStorage {
    pub(super) backend: Backend,
    pub(super) name: Box<str>,
    pub(super) cursor_key: [u8; 32],
}
pub(crate) enum Backend {
    Local(LocalStorage),
    #[cfg(feature = "storage-s3")]
    S3(super::s3::S3Storage),
}

impl FileStorage {
    /// Returns the actual placement identifier, including for default access.
    pub fn name(&self) -> super::StoreName<'_> {
        super::StoreName::new(&self.name)
    }

    /// Saves an accepted multipart upload under a generated, collision-resistant name.
    pub async fn save(&self, file: &UploadedFile) -> Result<StorageName, FileStorageError> {
        let extension = file
            .file_name()
            .and_then(|s| s.rsplit_once('.'))
            .map(|(_, ext)| ext)
            .filter(|ext| {
                !ext.is_empty()
                    && ext
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
            });
        let mut key = uuid::Uuid::now_v7().to_string();
        if let Some(ext) = extension {
            key.push('.');
            key.push_str(&ext.to_ascii_lowercase());
        }
        let name = StorageName::new(key)?;
        self.save_upload(file, &name).await?;
        Ok(name)
    }
    /// Saves either in-memory or spooled multipart input to the supplied name.
    pub async fn save_as(
        &self,
        file: &UploadedFile,
        name: impl AsRef<str>,
    ) -> Result<(), FileStorageError> {
        self.save_upload(file, &StorageName::new(name.as_ref())?)
            .await
    }

    async fn save_upload(
        &self,
        file: &UploadedFile,
        name: &StorageName,
    ) -> Result<(), FileStorageError> {
        if let Some(bytes) = file.memory_bytes() {
            return self.write_key(name, bytes, WriteMode::Overwrite).await;
        }
        let path = file.temp_path().ok_or(FileStorageError::NotConfigured)?;
        self.write_key(
            name,
            tokio::fs::File::open(path).await?,
            WriteMode::Overwrite,
        )
        .await
    }
    /// Returns an async reader for this object's bytes.
    pub async fn open(&self, name: impl AsRef<str>) -> Result<StorageReader, FileStorageError> {
        let name = StorageName::new(name.as_ref())?;
        match &self.backend {
            Backend::Local(store) => store.open(&name).await,
            #[cfg(feature = "storage-s3")]
            Backend::S3(store) => store.open(&name).await,
        }
    }
    /// Writes generated content or a byte slice to the named object.
    pub async fn write(
        &self,
        name: impl AsRef<str>,
        reader: impl AsyncRead + Unpin + Send,
    ) -> Result<(), FileStorageError> {
        self.write_with_mode(name, reader, WriteMode::Overwrite)
            .await
    }

    /// Publishes the complete reader using the given policy. Create never replaces a winner.
    /// A lost commit acknowledgement is not proof of a conflict; reconcile using the key.
    pub async fn write_with_mode(
        &self,
        name: impl AsRef<str>,
        reader: impl AsyncRead + Unpin + Send,
        mode: WriteMode,
    ) -> Result<(), FileStorageError> {
        self.write_key(&StorageName::new(name.as_ref())?, reader, mode)
            .await
    }

    async fn write_key(
        &self,
        name: &StorageName,
        reader: impl AsyncRead + Unpin + Send,
        mode: WriteMode,
    ) -> Result<(), FileStorageError> {
        match &self.backend {
            Backend::Local(store) => store.write_mode(name, reader, mode).await,
            #[cfg(feature = "storage-s3")]
            Backend::S3(store) => match mode {
                WriteMode::Overwrite => store.write(name, reader).await,
                WriteMode::Create => store.create(name, reader).await,
            },
        }
    }
    /// Removes the named object if present.
    pub async fn delete(&self, name: impl AsRef<str>) -> Result<(), FileStorageError> {
        let name = StorageName::new(name.as_ref())?;
        match &self.backend {
            Backend::Local(store) => store.delete(&name).await,
            #[cfg(feature = "storage-s3")]
            Backend::S3(store) => store.delete(&name).await,
        }
    }
    /// Builds a public link when a public delivery base was configured.
    pub fn url(&self, name: &StorageName) -> Option<String> {
        match &self.backend {
            Backend::Local(store) => store.url(name),
            #[cfg(feature = "storage-s3")]
            Backend::S3(store) => store.base_url.as_ref().map(|base| name.under(base)),
        }
    }

    pub(crate) fn backend(&self) -> &Backend {
        &self.backend
    }
}
