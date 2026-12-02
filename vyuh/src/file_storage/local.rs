use super::{FileStorageError, StorageBackend, StorageName, StorageReader, UploadConf};
use cap_std::{ambient_authority, fs::Dir};
use std::path::{Path, PathBuf};
use tokio::io::{AsyncRead, AsyncWriteExt};

/// Storage rooted in a deployment-owned directory.
#[derive(Debug, Clone)]
pub struct LocalStorage {
    root: PathBuf,
    base_url: Option<String>,
    pub(crate) nginx: Option<super::NginxConf>,
}

impl LocalStorage {
    /// Configures a local root and an optional externally served URL prefix.
    pub fn new(root: impl Into<PathBuf>, base_url: Option<String>) -> Self {
        Self {
            root: root.into(),
            base_url,
            nginx: None,
        }
    }
    /// Resolves the upload directory against the project root.
    pub fn from_conf(project_dir: &Path, conf: &UploadConf) -> Self {
        Self::new(project_dir.join(&conf.dir), conf.base_url.clone())
    }
    /// Returns the deployment-owned directory used by this store.
    pub fn root(&self) -> &Path {
        &self.root
    }
    /// Builds the public URL while preserving nested key segments.
    pub fn url(&self, name: &StorageName) -> Option<String> {
        self.base_url.as_ref().map(|base| name.under(base))
    }
    /// Opens and stats a single confined file descriptor on the blocking pool.
    pub(crate) async fn file(
        &self,
        name: &StorageName,
    ) -> Result<(tokio::fs::File, std::fs::Metadata), FileStorageError> {
        let root = self.root.clone();
        let key = name.clone();
        let (fd, meta) = blocking(move || {
            let fd = Dir::open_ambient_dir(root, ambient_authority())?
                .open(key.as_str())?
                .into_std();
            let meta = fd.metadata()?;
            Ok((fd, meta))
        })
        .await?;
        let file = tokio::fs::File::from_std(fd);
        if !meta.is_file() {
            return Err(std::io::Error::from(std::io::ErrorKind::NotFound).into());
        }
        Ok((file, meta))
    }
}

pub(super) async fn blocking<T: Send + 'static>(
    op: impl FnOnce() -> std::io::Result<T> + Send + 'static,
) -> std::io::Result<T> {
    tokio::task::spawn_blocking(op)
        .await
        .map_err(std::io::Error::other)?
}

impl StorageBackend for LocalStorage {
    async fn open(&self, name: &StorageName) -> Result<StorageReader, FileStorageError> {
        Ok(Box::pin(self.file(name).await?.0))
    }
    /// Stage privately at the root, then publish using a directory-confined rename.
    async fn write(
        &self,
        name: &StorageName,
        mut reader: impl AsyncRead + Unpin + Send,
    ) -> Result<(), FileStorageError> {
        let root = self.root.clone();
        let (dir, temp) = blocking(move || {
            std::fs::create_dir_all(&root)?;
            let dir = Dir::open_ambient_dir(&root, ambient_authority())?;
            let temp = tempfile::Builder::new()
                .prefix(".vyuh-stage-")
                .tempfile_in(root)?;
            Ok((dir, temp))
        })
        .await?;
        let (file, path) = temp.into_parts();
        let mut file = tokio::fs::File::from_std(file);
        tokio::io::copy(&mut reader, &mut file).await?;
        file.flush().await?;
        drop(file);
        let key = name.clone();
        blocking(move || {
            let key = Path::new(key.as_str());
            if let Some(parent) = key.parent().filter(|p| !p.as_os_str().is_empty()) {
                dir.create_dir_all(parent)?;
            }
            let src = path.file_name().ok_or(std::io::ErrorKind::InvalidInput)?;
            dir.rename(src, &dir, key)?;
            drop(path);
            Ok(())
        })
        .await?;
        Ok(())
    }
    async fn delete(&self, name: &StorageName) -> Result<(), FileStorageError> {
        let root = self.root.clone();
        let key = name.clone();
        match blocking(move || {
            Dir::open_ambient_dir(root, ambient_authority())?.remove_file(key.as_str())
        })
        .await
        {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            result => Ok(result?),
        }
    }
}
