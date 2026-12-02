use serde::{Deserialize, Serialize};

/// Multipart limits and durable storage configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UploadConf {
    pub dir: String,
    pub base_url: Option<String>,
    pub temp_dir: Option<String>,
    pub max_request_bytes: u64,
    pub max_file_bytes: u64,
    pub max_files: usize,
    pub max_fields: usize,
    pub memory_threshold_bytes: u64,
    /// Opt-in Nginx handoff of authorized local downloads.
    #[serde(default)]
    pub nginx: Option<NginxConf>,
    /// S3-compatible object storage, requiring the `storage-s3` or `storage-r2` feature.
    #[serde(default)]
    pub s3: Option<S3Conf>,
    /// Additional isolated runtime file stores.
    #[serde(default)]
    pub stores: Vec<NamedStoreConf>,
    /// Store selected for unqualified operations; absent selects the legacy store.
    #[serde(default)]
    pub default_store: Option<String>,
}

/// Nginx must overwrite X-Vyuh-Accel with "1" and serve this location internally.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NginxConf {
    /// Root-relative directory URI mapped to the local upload root.
    pub internal_prefix: String,
    /// Actual TCP peer addresses allowed to request accelerated delivery.
    pub trusted_peers: Vec<std::net::IpAddr>,
}

/// S3 or R2 location. The provider obtains credentials from its deployment.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3Conf {
    pub bucket: String,
    pub region: String,
    pub endpoint: Option<String>,
    pub prefix: Option<super::StorageName>,
    /// Namespace for AWS credential variables. When set, ambient credentials are not used.
    #[serde(default)]
    pub credential_env_prefix: Option<String>,
}

/// Immutable, typed reference to a configured mount, including a persisted name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct StoreName<'a>(&'a str);
impl<'a> StoreName<'a> {
    /// References a store; registrations are validated at assembly.
    pub const fn new(name: &'a str) -> Self {
        Self(name)
    }
    /// Returns the identifier suitable for persistence alongside an object key.
    pub const fn as_str(self) -> &'a str {
        self.0
    }
}
/// The store configured by the original top-level upload settings.
pub const DEFAULT_STORE: StoreName<'static> = StoreName::new("default");

/// One named deployment-owned store.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NamedStoreConf {
    pub name: String,
    #[serde(flatten)]
    pub backend: StoreBackendConf,
}
/// Location and delivery settings for one mount, independent of multipart limits.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "backend", rename_all = "snake_case", deny_unknown_fields)]
pub enum StoreBackendConf {
    /// A deployment-controlled private directory.
    Local {
        dir: String,
        base_url: Option<String>,
        nginx: Option<NginxConf>,
    },
    /// One bucket namespace, optionally served from an explicit public URL.
    S3 {
        #[serde(flatten)]
        location: S3Conf,
        base_url: Option<String>,
    },
}

impl UploadConf {
    pub(super) fn legacy(&self) -> Result<StoreBackendConf, crate::conf::ConfError> {
        match &self.s3 {
            Some(_) if self.nginx.is_some() => Err(crate::conf::ConfError::Other(
                "uploads.nginx requires local storage".into(),
            )),
            Some(s3) => Ok(StoreBackendConf::S3 {
                location: s3.clone(),
                base_url: self.base_url.clone(),
            }),
            None => Ok(StoreBackendConf::Local {
                dir: self.dir.clone(),
                nginx: self.nginx.clone(),
                base_url: self.base_url.clone(),
            }),
        }
    }
    /// Registers a mount; duplicate names are reported at assembly.
    pub fn store(mut self, name: StoreName<'_>, backend: StoreBackendConf) -> Self {
        self.stores.push(NamedStoreConf {
            name: name.as_str().into(),
            backend,
        });
        self
    }
    /// Selects the mount used for unqualified calls without changing any object's location.
    pub fn default_store(mut self, name: StoreName<'_>) -> Self {
        self.default_store = Some(name.as_str().into());
        self
    }
}

impl Default for UploadConf {
    fn default() -> Self {
        Self {
            dir: "uploads".into(),
            base_url: Some("/uploads".into()),
            temp_dir: None,
            max_request_bytes: 25 * 1024 * 1024,
            max_file_bytes: 10 * 1024 * 1024,
            max_files: 20,
            max_fields: 100,
            memory_threshold_bytes: 256 * 1024,
            nginx: None,
            s3: None,
            stores: Vec::new(),
            default_store: None,
        }
    }
}
