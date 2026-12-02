use super::{
    DEFAULT_STORE, FileStorage, FileStorageError, LocalStorage, NginxConf, StoreBackendConf,
    StoreName, UploadConf, storage::Backend,
};
use crate::conf::ConfError;
use std::{
    ffi::OsString,
    ops::Deref,
    path::{Component, Path, PathBuf},
};

/// Site-owned mounts. Ordinary access directly borrows the default store.
pub struct FileStores {
    default: FileStorage,
    others: Box<[FileStorage]>,
}

impl Deref for FileStores {
    type Target = FileStorage;
    fn deref(&self) -> &Self::Target {
        &self.default
    }
}

impl FileStores {
    pub(crate) fn mounts(&self) -> impl Iterator<Item = &FileStorage> {
        std::iter::once(&self.default).chain(&self.others)
    }
    /// Selects exactly the named mount, or reports an unknown name.
    pub fn using(&self, name: StoreName<'_>) -> Result<&FileStorage, FileStorageError> {
        if self.default.name() == name {
            return Ok(&self.default);
        }
        self.others
            .binary_search_by(|s| s.name.as_ref().cmp(name.as_str()))
            .ok()
            .and_then(|i| self.others.get(i))
            .ok_or_else(|| FileStorageError::UnknownStore {
                name: name.as_str().into(),
            })
    }

    /// Validates disjoint locations and builds clients once, without creating directories.
    pub(crate) fn build(
        project: &Path,
        conf: &UploadConf,
        secret: &str,
    ) -> Result<Self, ConfError> {
        let legacy = conf.legacy()?;
        let mut stores = Vec::<FileStorage>::with_capacity(1 + conf.stores.len());
        let mut locations = Vec::with_capacity(stores.capacity());
        for (name, config) in std::iter::once((DEFAULT_STORE.as_str(), &legacy))
            .chain(conf.stores.iter().map(|s| (s.name.as_str(), &s.backend)))
        {
            if name.is_empty()
                || name.len() > 64
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            {
                return Err(invalid(
                    "store names require 1–64 ASCII letters, digits, '_' or '-'",
                ));
            }
            if stores.iter().any(|s| s.name.as_ref() == name) {
                return Err(invalid(&format!("duplicate store name '{name}'")));
            }
            let (mount, location) = mount(project, name, config, secret)?;
            if locations.iter().any(|other| overlaps(&location, other)) {
                return Err(invalid(&format!(
                    "store '{name}' overlaps a registered namespace or Nginx location"
                )));
            }
            locations.push(location);
            stores.push(mount);
        }
        let selected = conf
            .default_store
            .as_deref()
            .unwrap_or(DEFAULT_STORE.as_str());
        let idx = stores
            .iter()
            .position(|s| s.name.as_ref() == selected)
            .ok_or_else(|| invalid(&format!("unknown default store '{selected}'")))?;
        let default = stores.swap_remove(idx);
        stores.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        Ok(Self {
            default,
            others: stores.into_boxed_slice(),
        })
    }
}

fn invalid(reason: &str) -> ConfError {
    ConfError::Other(format!("uploads: {reason}"))
}

/// Physical location and delivery prefix used only while validating the registry.
type Placement = (String, PathBuf, Option<String>);
fn overlaps((a, p, n): &Placement, (b, q, m): &Placement) -> bool {
    (a == b && (p.starts_with(q) || q.starts_with(p) || (a == "local" && local_alias(p, q))))
        || n.as_ref()
            .zip(m.as_ref())
            .is_some_and(|(a, b)| a.starts_with(b) || b.starts_with(a))
}

/// Reject case/normalization-only differences conservatively, including not-yet-created roots.
fn local_alias(a: &Path, b: &Path) -> bool {
    use unicode_normalization::UnicodeNormalization;
    let fold = |p: &Path| {
        PathBuf::from(
            p.to_string_lossy()
                .nfkc()
                .flat_map(char::to_uppercase)
                .collect::<String>(),
        )
    };
    let (a, b) = (fold(a), fold(b));
    a.starts_with(&b) || b.starts_with(&a)
}

/// Canonicalizes existing ancestors, rejecting dangling links and ambiguous parent components.
fn resolved_root(path: &Path) -> Result<PathBuf, ConfError> {
    let path = std::path::absolute(path).map_err(|_| invalid("cannot resolve upload directory"))?;
    let mut suffix = Vec::<OsString>::new();
    for ancestor in path.ancestors() {
        match std::fs::symlink_metadata(ancestor) {
            Ok(_) => {
                let mut root = ancestor
                    .canonicalize()
                    .map_err(|_| invalid("cannot resolve upload directory symlink"))?;
                if !root.is_dir() {
                    return Err(invalid("upload directory ancestor is not a directory"));
                }
                root.extend(suffix.into_iter().rev());
                return Ok(root);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                if ancestor.components().next_back() == Some(Component::ParentDir) {
                    return Err(invalid(
                        "cannot resolve '..' across a missing upload directory",
                    ));
                }
                suffix.push(
                    ancestor
                        .file_name()
                        .ok_or_else(|| invalid("invalid upload directory"))?
                        .into(),
                );
            }
            Err(_) => return Err(invalid("cannot inspect upload directory")),
        }
    }
    Err(invalid("cannot locate upload directory"))
}

/// Builds one mount and domain-separates its cursor from every other physical placement.
fn mount(
    project: &Path,
    name: &str,
    config: &StoreBackendConf,
    secret: &str,
) -> Result<(FileStorage, Placement), ConfError> {
    let (backend, location) = build_backend(project, config)?;
    let mut hash = blake3::Hasher::new_derive_key("Vyuh file-storage cursor v1");
    for value in [
        secret.as_bytes(),
        name.as_bytes(),
        location.0.as_bytes(),
        location.1.as_os_str().as_encoded_bytes(),
    ] {
        hash.update(&(value.len() as u64).to_be_bytes());
        hash.update(value);
    }
    if let StoreBackendConf::S3 { location, .. } = config {
        hash.update(location.region.as_bytes());
    }
    Ok((
        FileStorage {
            backend,
            name: name.into(),
            cursor_key: *hash.finalize().as_bytes(),
        },
        location,
    ))
}

/// Builds one selected backend. Placement is transient overlap-validation input.
fn build_backend(
    project: &Path,
    config: &StoreBackendConf,
) -> Result<(Backend, Placement), ConfError> {
    Ok(match config {
        StoreBackendConf::Local {
            dir,
            base_url,
            nginx,
        } => {
            if dir.is_empty() {
                return Err(invalid("empty local store directory"));
            }
            if let Some(n) = nginx {
                validate_nginx(n)?;
            }
            let root = resolved_root(&project.join(dir))?;
            let mut store = LocalStorage::new(&root, base_url.clone());
            store.nginx = nginx.clone();
            (
                Backend::Local(store),
                (
                    "local".to_owned(),
                    root,
                    nginx.as_ref().map(|n| n.internal_prefix.clone()),
                ),
            )
        }
        #[cfg(feature = "storage-s3")]
        StoreBackendConf::S3 { location, base_url } => {
            let store = super::s3::S3Storage::new(location, base_url.clone())?;
            (Backend::S3(store), s3_namespace(location)?)
        }
        #[cfg(not(feature = "storage-s3"))]
        StoreBackendConf::S3 { .. } => {
            return Err(invalid(
                "enable the storage-s3 or storage-r2 Cargo feature for this object store",
            ));
        }
    })
}

/// Computes the bucket and component prefix used for mount isolation at startup.
#[cfg(feature = "storage-s3")]
fn s3_namespace(location: &super::S3Conf) -> Result<Placement, ConfError> {
    let endpoint = location
        .endpoint
        .as_deref()
        .map(url::Url::parse)
        .transpose()
        .map_err(|_| invalid("invalid S3 endpoint"))?;
    let authority = endpoint
        .as_ref()
        .filter(|u| {
            !u.host_str().is_some_and(|host| {
                host == "s3.amazonaws.com"
                    || host
                        .strip_prefix("s3.")
                        .is_some_and(|h| h.ends_with(".amazonaws.com"))
            })
        })
        .map_or("AWS", url::Url::as_str);
    let domain = format!("s3:{authority}:{}", location.bucket);
    Ok((
        domain,
        PathBuf::from(
            location
                .prefix
                .as_ref()
                .map_or("", super::StorageName::as_str),
        ),
        None,
    ))
}

fn validate_nginx(conf: &NginxConf) -> Result<(), ConfError> {
    let p = &conf.internal_prefix;
    if !p.starts_with('/')
        || !p.ends_with('/')
        || p == "/"
        || p.contains("//")
        || p.split('/').any(|s| matches!(s, "." | ".."))
        || !p
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"/-_.".contains(&b))
        || conf.trusted_peers.is_empty()
    {
        return Err(invalid(
            "nginx requires trusted_peers and a clean internal URI such as /_private/",
        ));
    }
    Ok(())
}
