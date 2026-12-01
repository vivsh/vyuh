//! Work and batch extraction contexts; invocation snapshots remain immutable.
use crate::tasks::TaskRecord;
use crate::{Site, callables};
use std::sync::Arc;

/// Value-only batch context; exposes services and invocation identity, not continuations.
#[derive(Clone)]
#[doc(hidden)]
pub struct BatchWorkContext {
    pub(in crate::tasks) site: Site,
    pub(in crate::tasks) payload: callables::DataBox,
    pub(in crate::tasks) operation_id: crate::OperationId,
}

impl callables::IntoDataBox for BatchWorkContext {
    fn into_data_box(self) -> callables::DataBox {
        self.payload
    }
}

impl callables::HasSite for BatchWorkContext {
    fn site(&self) -> &Site {
        &self.site
    }
}

impl callables::FromContextParts<BatchWorkContext> for crate::OperationId {
    fn from_context_parts(context: &BatchWorkContext) -> Result<Self, callables::CallError> {
        Ok(context.operation_id)
    }
}

/// Work invocation context used internally to extract task data and runtime identity.
#[doc(hidden)]
#[derive(Clone)]
pub struct WorkContext {
    pub(in crate::tasks) site: Site,
    pub(in crate::tasks) payload: callables::DataBox,
    pub(in crate::tasks) record: Arc<TaskRecord>,
    pub(in crate::tasks) operation_id: crate::OperationId,
}

impl callables::IntoDataBox for WorkContext {
    fn into_data_box(self) -> callables::DataBox {
        self.payload
    }
}

impl callables::HasSite for WorkContext {
    fn site(&self) -> &Site {
        &self.site
    }
}

impl callables::FromContextParts<WorkContext> for crate::OperationId {
    fn from_context_parts(context: &WorkContext) -> Result<Self, callables::CallError> {
        Ok(context.operation_id)
    }
}

impl callables::FromContextParts<WorkContext> for crate::tasks::TaskId {
    fn from_context_parts(context: &WorkContext) -> Result<Self, callables::CallError> {
        Ok(context.record.id())
    }
}

impl callables::IntoArgPart for crate::tasks::TaskId {
    fn into_arg_part() -> callables::ArgPart {
        callables::ArgPart::Ignore
    }
}

/// The persisted idempotency key of a single Work task, if configured.
///
/// Extraction copies the stored key only when requested by a handler. It never
/// recomputes the key or checks its reservation in the store.
pub struct IdempotencyKey(Option<String>);

impl IdempotencyKey {
    /// Borrows the task's key, or returns `None` for an unkeyed task.
    pub fn as_deref(&self) -> Option<&str> {
        self.0.as_deref()
    }
}

impl callables::FromContextParts<WorkContext> for IdempotencyKey {
    fn from_context_parts(context: &WorkContext) -> Result<Self, callables::CallError> {
        Ok(Self(context.record.idempotency_key.clone()))
    }
}

impl callables::IntoArgPart for IdempotencyKey {
    fn into_arg_part() -> callables::ArgPart {
        callables::ArgPart::Ignore
    }
}

/// One-based attempt of the current checkpoint step, from a single Work task's claim.
/// A retry or reclaim advances it; the first claim after a committed checkpoint sees one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StepAttempt {
    number: i32,
    last: bool,
}

impl StepAttempt {
    /// Returns the current step's one-based claim number, including this invocation.
    pub const fn number(&self) -> i32 {
        self.number
    }

    /// Whether requesting a retry now would exhaust the actual lane's step budget.
    /// This does not predict the committed outcome or prevent a new checkpoint.
    pub const fn is_last(&self) -> bool {
        self.last
    }
}

impl callables::FromContextParts<WorkContext> for StepAttempt {
    fn from_context_parts(context: &WorkContext) -> Result<Self, callables::CallError> {
        let number = context.record.step_attempts;
        let retry = context
            .site
            .task_retry(&context.record.lane)
            .ok_or_else(|| {
                callables::CallError::ExtractionFailed("claimed task lane is not configured".into())
            })?;
        let last = retry
            .exhausted(number)
            .map_err(|error| callables::CallError::Other(error.into()))?;
        Ok(Self { number, last })
    }
}

impl callables::IntoArgPart for StepAttempt {
    fn into_arg_part() -> callables::ArgPart {
        callables::ArgPart::Ignore
    }
}
