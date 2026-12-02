use super::{FileStorageError, StorageBackend, StorageName, StorageReader, UploadConf, WriteMode};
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

impl LocalStorage {
    /// A failed input never reaches publication. Create syncs the staged inode before linking it.
    pub(super) async fn write_mode(
        &self,
        name: &StorageName,
        mut reader: impl AsyncRead + Unpin + Send,
        mode: WriteMode,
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
        if mode == WriteMode::Create {
            file.sync_all().await?;
        }
        drop(file);
        let key = name.clone();
        let published =
            blocking(move || publish(&dir, &path, Path::new(key.as_str()), mode)).await?;
        published
            .then_some(())
            .ok_or(FileStorageError::AlreadyExists)
    }
}

/// Return false only for a collision at the no-replace link itself, not a parent or staging error.
fn publish(dir: &Dir, staged: &Path, key: &Path, mode: WriteMode) -> std::io::Result<bool> {
    let parent = key.parent().filter(|p| !p.as_os_str().is_empty());
    if let Some(parent) = parent {
        dir.create_dir_all(parent)?;
    }
    let src = staged.file_name().ok_or(std::io::ErrorKind::InvalidInput)?;
    if mode == WriteMode::Overwrite {
        dir.rename(src, dir, key)?;
    } else {
        let dest = dir.open_dir(parent.unwrap_or(Path::new(".")))?;
        let basename = key.file_name().ok_or(std::io::ErrorKind::InvalidInput)?;
        // Hold the same parent descriptor across publication and the durability barrier.
        let sync = dest.open(".")?;
        match dir.hard_link(src, &dest, basename) {
            Ok(()) => sync.sync_all()?,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => return Ok(false),
            Err(e) => return Err(e),
        }
    }
    Ok(true)
}

impl StorageBackend for LocalStorage {
    async fn open(&self, name: &StorageName) -> Result<StorageReader, FileStorageError> {
        Ok(Box::pin(self.file(name).await?.0))
    }
    async fn write(
        &self,
        name: &StorageName,
        reader: impl AsyncRead + Unpin + Send,
    ) -> Result<(), FileStorageError> {
        self.write_mode(name, reader, WriteMode::Overwrite).await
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
