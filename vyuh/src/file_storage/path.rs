use std::fmt;
use std::path::{Component, Path, PathBuf};

use super::FileStorageError;

#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct StorageName(String);

impl StorageName {
    pub fn new(name: impl Into<String>) -> Result<Self, FileStorageError> {
        let name = name.into();
        validate_storage_name(&name)?;
        if name.split('/').any(reserved) {
            return Err(invalid(&name, "reserved staging component"));
        }
        if name.split('/').all(|s| !s.is_empty() && s != ".") {
            return Ok(Self(name));
        }
        let parts: Vec<_> = name
            .split('/')
            .filter(|s| !s.is_empty() && *s != ".")
            .collect();
        if parts.is_empty() {
            return Err(invalid(&name, "expected a non-reserved file name"));
        }
        Ok(Self(parts.join("/")))
    }

    pub(crate) fn under(&self, base: &str) -> String {
        use std::fmt::Write;
        let mut out = base.trim_end_matches('/').to_owned();
        for segment in self.0.split('/') {
            out.push('/');
            let _ = write!(
                &mut out,
                "{}",
                percent_encoding::utf8_percent_encode(segment, percent_encoding::NON_ALPHANUMERIC)
            );
        }
        out
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn join_to(&self, root: &Path) -> Result<PathBuf, FileStorageError> {
        let path = root.join(&self.0);
        let normalized_root = root.components().collect::<PathBuf>();
        let normalized_path = path.components().collect::<PathBuf>();
        if !normalized_path.starts_with(&normalized_root) {
            return Err(FileStorageError::EscapesRoot(path));
        }
        Ok(path)
    }
}

pub(super) fn reserved(component: &str) -> bool {
    const PREFIX: &str = ".vyuh-stage-";
    component
        .get(..PREFIX.len())
        .is_some_and(|s| s.eq_ignore_ascii_case(PREFIX))
}

impl TryFrom<String> for StorageName {
    type Error = FileStorageError;
    fn try_from(name: String) -> Result<Self, Self::Error> {
        Self::new(name)
    }
}
impl From<StorageName> for String {
    fn from(name: StorageName) -> Self {
        name.0
    }
}

impl fmt::Display for StorageName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for StorageName {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

fn validate_storage_name(name: &str) -> Result<(), FileStorageError> {
    if name.is_empty() {
        return Err(invalid(name, "cannot be empty"));
    }
    if name.bytes().any(|b| b.is_ascii_control()) {
        return Err(invalid(name, "cannot contain control characters"));
    }
    if name.contains('\\') {
        return Err(invalid(name, "cannot contain backslashes"));
    }
    let path = Path::new(name);
    if path.is_absolute() {
        return Err(invalid(name, "must be relative"));
    }
    for component in path.components() {
        match component {
            Component::Normal(part) if !part.is_empty() => {}
            Component::CurDir => {}
            Component::ParentDir => return Err(invalid(name, "cannot contain '..'")),
            _ => return Err(invalid(name, "contains invalid path components")),
        }
    }
    Ok(())
}

fn invalid(name: &str, reason: &str) -> FileStorageError {
    FileStorageError::InvalidName {
        name: name.to_string(),
        reason: reason.to_string(),
    }
}
