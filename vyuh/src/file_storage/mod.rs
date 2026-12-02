//! Runtime file storage and portable object names.
mod config;
mod error;
mod list;
mod walk;
pub use list::{StorageList, StoragePage};
mod local;
mod path;
mod registry;
pub use registry::FileStores;
#[cfg(feature = "storage-s3")]
pub(crate) mod s3;
pub(crate) mod storage;
pub use config::{
    DEFAULT_STORE, NamedStoreConf, NginxConf, S3Conf, StoreBackendConf, StoreName, UploadConf,
};
pub use error::FileStorageError;
pub use local::LocalStorage;
pub use path::StorageName;
pub use storage::{FileStorage, StorageBackend, StorageReader, WriteMode};
