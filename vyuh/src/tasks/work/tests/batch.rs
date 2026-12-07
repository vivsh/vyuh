use super::*;

/// Verifies batch collection and iteration preserve insertion order.
#[test]
fn batch_collection_preserves_order() {
    let batch = [1, 2, 3].into_iter().collect::<Batch<_>>();
    assert_eq!(batch.len(), 3);
    assert!(!batch.is_empty());
    assert_eq!(batch.as_ref(), &[1, 2, 3]);
    assert_eq!(batch.into_vec(), vec![1, 2, 3]);
}

/// A Work sleep outcome is rejected when returned through batch registration.
#[test]
fn batch_rejects_sleep() -> Result<(), crate::tasks::TaskRuntimeError> {
    let state = WorkState::<()>::sleep(42, std::time::Duration::ZERO)?;
    assert!(matches!(
        batch_safe(state.into_outcome()),
        TaskOutcome::Fail { .. }
    ));
    Ok(())
}
/// Oversized uniform output becomes small independent failures before it can be copied per item.
#[test]
fn oversized_uniform_batch_is_rejected_before_expansion()
-> Result<(), crate::tasks::TaskRuntimeError> {
    let output = crate::tasks::TaskOutcome::CompleteWith {
        output: format!("\"{}\"", "x".repeat(65_536)),
    };
    let outcomes = super::resolve_batch(crate::callables::DataBox::new(output), 128, 32_768)?;
    assert_eq!(outcomes.len(), 128);
    assert!(
        outcomes
            .iter()
            .all(|o| matches!(o, crate::tasks::TaskOutcome::Fail { .. }))
    );
    Ok(())
}
