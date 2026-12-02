//! Stateless, descriptor-confined local listing. No file contents are read.
use super::{FileStorageError, LocalStorage, StorageName};
use cap_primitives::fs::{open_dir_nofollow, read_base_dir};
use std::{collections::BinaryHeap, fs::File, io, path::Path};

/// Running a blocking enumeration never holds a runtime lock or retains a cursor on the site.
pub(super) async fn page(
    store: &LocalStorage,
    prefix: &str,
    limit: usize,
    after: Option<String>,
) -> Result<(Vec<StorageName>, Option<String>), FileStorageError> {
    let root = store.root().to_owned();
    let prefix = prefix.to_owned();
    let mut heap =
        tokio::task::spawn_blocking(move || scan(&root, &prefix, limit, after.as_deref(), |_| {}))
            .await
            .map_err(io::Error::other)?
            .map_err(|e| match e.kind() {
                io::ErrorKind::PermissionDenied => FileStorageError::StorageAccess,
                _ => e.into(),
            })?;
    let more = heap.len() > limit;
    if more {
        heap.pop();
    }
    let names = heap
        .into_sorted_vec()
        .into_iter()
        .map(StorageName::new)
        .collect::<Result<Vec<_>, _>>()?;
    let next = names.last().filter(|_| more).map(ToString::to_string);
    Ok((names, next))
}

/// Locates complete components by exact spelling, even on case-insensitive filesystems.
fn subtree(root: &Path, base: &str) -> io::Result<Option<File>> {
    let dir = match cap_std::fs::Dir::open_ambient_dir(root, cap_std::ambient_authority()) {
        Ok(dir) => dir,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let mut dir = dir.into_std_file();
    for component in base.split('/').filter(|s| !s.is_empty()) {
        let mut next = None;
        for entry in read_base_dir(&dir)? {
            let entry = entry?;
            if entry.file_name() == component {
                if entry.file_type()?.is_dir() {
                    next = Some(open_dir_nofollow(&dir, Path::new(component))?);
                }
                break;
            }
        }
        let Some(child) = next else { return Ok(None) };
        dir = child;
    }
    Ok(Some(dir))
}

/// Keeps only the smallest limit+1 eligible keys and streams siblings with O(depth) handles.
fn scan(
    root: &Path,
    prefix: &str,
    limit: usize,
    after: Option<&str>,
    mut visit: impl FnMut(usize),
) -> io::Result<BinaryHeap<String>> {
    let base = prefix
        .rfind('/')
        .and_then(|i| prefix.get(..=i))
        .unwrap_or("");
    let mut heap = BinaryHeap::with_capacity(limit + 1);
    let Some(dir) = subtree(root, base)? else {
        return Ok(heap);
    };
    let mut key = base.to_owned();
    let mut stack = vec![(read_base_dir(&dir)?, dir, key.len())];
    while let Some((entries, parent, len)) = stack.last_mut() {
        key.truncate(*len);
        let Some(entry) = entries.next() else {
            stack.pop();
            continue;
        };
        let entry = entry?;
        visit(heap.len());
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if super::path::reserved(&name)
            || name.contains('\\')
            || name.bytes().any(|c| c.is_ascii_control())
        {
            continue;
        }
        key.push_str(&name);
        if !key.starts_with(prefix) {
            continue;
        }
        let kind = entry.file_type()?;
        if kind.is_dir() {
            let child = open_dir_nofollow(parent, Path::new(&name))?;
            key.push('/');
            stack.push((read_base_dir(&child)?, child, key.len()));
        } else if kind.is_file() && after.is_none_or(|last| key.as_str() > last) {
            retain_key(&mut heap, &key, limit);
        }
    }
    Ok(heap)
}

fn retain_key(heap: &mut BinaryHeap<String>, key: &str, limit: usize) {
    if heap.len() <= limit {
        heap.push(key.into());
    } else if let Some(mut top) = heap.peek_mut()
        && key < top.as_str()
    {
        top.clear();
        top.push_str(key);
    }
}

#[cfg(test)]
#[path = "tests/walk.rs"]
mod tests;
