//! Store-side rules for retaining select branches and offering a terminal result.

use crate::tasks::{TaskId, TaskRuntimeError, TaskStatus};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// Membership belongs to the parent. Keys and results remain on the original child row.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Member {
    pub id: TaskId,
    pub offered: bool,
}

pub(in crate::tasks) const LIMIT: usize = 32;
#[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlite"))]
pub(super) const TAG: i32 = -1;

/// Reconciles only this parent's declared branches. Unkeyed inputs never match.
/// Returns new ordered membership, new writes, and old IDs no longer referenced.
pub(super) fn reconcile<'a, 'b>(
    previous: impl IntoIterator<Item = (Member, &'a str, Option<&'a str>)>,
    proposed: &'b [crate::tasks::TaskWrite],
    limit: usize,
) -> Result<(Vec<Member>, Vec<&'b crate::tasks::TaskWrite>, Vec<TaskId>), TaskRuntimeError> {
    if proposed.is_empty() || proposed.len() > limit.min(LIMIT) {
        return Err(TaskRuntimeError::InvalidOptions(
            "Invalid select branch count".into(),
        ));
    }
    let mut keyed = HashMap::new();
    let mut dropped = Vec::new();
    for (member, name, key) in previous {
        if let Some(key) = key {
            if keyed.insert((name, key), member).is_some() {
                return Err(TaskRuntimeError::TaskExecutionError(
                    "Duplicate stored select key".into(),
                ));
            }
        } else {
            dropped.push(member.id);
        }
    }
    let mut declared = HashSet::new();
    let mut members = Vec::with_capacity(proposed.len());
    let mut fresh = Vec::new();
    for write in proposed {
        let row = &write.record;
        if row.share_role != crate::tasks::models::ShareRole::Unshared {
            return Err(TaskRuntimeError::InvalidOptions(
                "Select does not accept shared children".into(),
            ));
        }
        if let Some(key) = row.idempotency_key.as_deref() {
            let identity = (row.name.as_str(), key);
            if !declared.insert(identity) {
                return Err(TaskRuntimeError::InvalidOptions(
                    "Duplicate select branch key".into(),
                ));
            }
            if let Some(member) = keyed.remove(&identity) {
                members.push(member);
                continue;
            }
        }
        members.push(Member {
            id: row.id,
            offered: false,
        });
        fresh.push(write);
    }
    if members.iter().all(|member| member.offered) {
        return Err(TaskRuntimeError::InvalidOptions(
            "Select has no remaining branch".into(),
        ));
    }
    dropped.extend(keyed.into_values().map(|member| member.id));
    dropped.sort_unstable();
    Ok((members, fresh, dropped))
}

/// Offers the lowest declared eligible member. A saved winner is never elected twice.
/// The caller supplies current, store-owned terminal results, including its staged writes.
pub(super) fn offer<'a>(
    parent: TaskId,
    members: &mut [Member],
    limit: usize,
    mut terminal: impl FnMut(TaskId) -> Option<(TaskStatus, Option<&'a str>)>,
) -> Result<Option<String>, TaskRuntimeError> {
    for (index, member) in members.iter_mut().enumerate().filter(|(_, m)| !m.offered) {
        let Some((status, result)) = terminal(member.id) else {
            continue;
        };
        if !matches!(status, TaskStatus::Succeeded | TaskStatus::Failed) {
            continue;
        }
        member.offered = true;
        let Some(result) =
            result.filter(|r| crate::tasks::result::validate_resume(r, limit).is_ok())
        else {
            return Ok(Some(crate::tasks::result::failure(
                parent,
                "Invalid select member result".into(),
                limit,
            )));
        };
        let prefix = format!("{{\"Ok\":[{index},");
        let size = prefix.len() + result.len() + 2;
        let resume = if size > limit {
            crate::tasks::result::failure(
                parent,
                "Select result exceeds the resume limit".into(),
                limit,
            )
        } else {
            let mut resume = String::with_capacity(size);
            resume.push_str(&prefix);
            resume.push_str(result);
            resume.push_str("]}");
            resume
        };
        return Ok(Some(resume));
    }
    Ok(None)
}

#[cfg(test)]
#[path = "tests/select.rs"]
mod tests;
