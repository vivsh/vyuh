use super::*;

fn id(n: u128) -> TaskId {
    TaskId::new(uuid::Uuid::from_u128(n))
}

/// Only handler/key identity retains a child: order, payload, and expiry are not identity.
/// Invalid groups fail before any fresh key can be reserved.
#[test]
fn declaration_identity_and_limits() -> Result<(), TaskRuntimeError> {
    use crate::tasks::store::memory::tests::{record, write};
    let named = |key: Option<&str>| {
        let mut r = record();
        r.idempotency_key = key.map(String::from);
        write(r)
    };
    let old = Member {
        id: id(123),
        offered: false,
    };
    let before = [(old, "workflow", Some("b"))];
    let inputs = [named(None), named(Some("b"))];
    let (kept, new, dropped) = reconcile(before, &inputs, 32)?;
    assert!(dropped.is_empty());
    assert_eq!(kept[1], old);
    assert_eq!(new.len(), 1);
    assert_eq!(new[0].record.id, inputs[0].record.id);
    let (_, new, dropped) = reconcile([(old, "other", Some("b"))], &inputs, 32)?;
    assert_eq!(new.len(), 2);
    assert_eq!(dropped, [old.id]);
    for invalid in [
        vec![],
        vec![named(Some("x")), named(Some("x"))],
        (0..33).map(|_| named(None)).collect(),
    ] {
        assert!(reconcile(before, &invalid, 32).is_err());
    }
    assert!(reconcile(before, &inputs, 1).is_err());
    assert!(
        reconcile(
            [(
                Member {
                    offered: true,
                    ..old
                },
                "workflow",
                Some("b")
            )],
            &inputs[1..],
            32
        )
        .is_err()
    );
    let mut shared = named(Some("x"));
    shared.record.share_role = crate::tasks::models::ShareRole::Publisher;
    assert!(reconcile(before, &[shared], 32).is_err());
    Ok(())
}

/// A corrupt terminal result is consumed once as an outer failure; a sleeping child is not offered.
#[test]
fn malformed_terminal_is_not_reoffered() -> Result<(), TaskRuntimeError> {
    let mut group = [Member {
        id: id(2),
        offered: false,
    }];
    assert_eq!(
        offer(id(1), &mut group, 32768, |_| Some((
            TaskStatus::Pending,
            None
        )))?,
        None
    );
    let value = offer(id(1), &mut group, 32768, |_| {
        Some((TaskStatus::Failed, Some("bad")))
    })?
    .unwrap_or_default();
    assert!(serde_json::from_str::<Result<(), crate::tasks::TaskFailure>>(&value)?.is_err());
    assert!(group[0].offered);
    Ok(())
}

/// Ties follow declaration order, and restoring durable membership cannot redeliver a winner.
#[test]
fn offer_survives_restore() -> Result<(), TaskRuntimeError> {
    let mut group = vec![
        Member {
            id: id(3),
            offered: false,
        },
        Member {
            id: id(2),
            offered: false,
        },
    ];
    let terminal = |_| Some((TaskStatus::Succeeded, Some(r#"{"Ok":true}"#)));
    assert_eq!(
        offer(id(1), &mut group, 32768, terminal)?.as_deref(),
        Some(r#"{"Ok":[0,{"Ok":true}]}"#)
    );
    let mut restored: Vec<Member> = serde_json::from_slice(&serde_json::to_vec(&group)?)?;
    assert_eq!(
        offer(id(1), &mut restored, 32768, terminal)?.as_deref(),
        Some(r#"{"Ok":[1,{"Ok":true}]}"#)
    );
    assert!(offer(id(1), &mut restored, 32768, terminal)?.is_none());
    Ok(())
}

/// The indexed envelope, not just the child's output, must fit the fixed resume limit.
#[test]
fn oversize_is_offered_once() -> Result<(), TaskRuntimeError> {
    let payload = format!(r#"{{"Ok":"{}"}}"#, "x".repeat(32768 - 9));
    let mut group = [Member {
        id: id(2),
        offered: false,
    }];
    let delivered = offer(id(1), &mut group, 32768, |_| {
        Some((TaskStatus::Succeeded, Some(payload.as_str())))
    })?;
    let outer: Result<serde_json::Value, crate::tasks::TaskFailure> =
        serde_json::from_str(&delivered.unwrap_or_default())?;
    assert!(outer.is_err_and(|e| e.task_id() == Some(&id(1))));
    assert!(group.first().is_some_and(|m| m.offered));
    Ok(())
}
