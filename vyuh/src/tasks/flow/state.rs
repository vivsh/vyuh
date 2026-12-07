//! Handler-owned lifecycle requests resolved before entering the task store.

use std::time::Duration;

use serde::Serialize;

use crate::callables::{DataBox, DataValue};

use crate::tasks::{TaskOptions, TaskOutcome, TaskRuntimeError};

use super::FlowAllIn;

/// Orchestration outcome returned by synchronous flow handlers.
///
/// Returning a spawn request checkpoints this task and creates a child atomically.
/// Constructing or discarding a request never submits work.
pub struct FlowState<T = ()> {
    inner: FlowValue<T>,
}

/// Separates a registry-independent child request from a prepared store outcome.
#[expect(
    clippy::large_enum_variant,
    reason = "Keep ordinary outcomes inline rather than adding an allocation to every handler return"
)]
enum FlowValue<T> {
    #[cfg(feature = "pravah")]
    Work {
        request: crate::tasks::WorkRequest,
        state: String,
    },
    Complete(T),
    Outcome(TaskOutcome),
    All {
        inputs: Vec<(DataBox, TaskOptions)>,
        state: String,
    },
    Select {
        inputs: Vec<(DataBox, TaskOptions)>,
        state: String,
    },
    Spawn {
        input: DataBox,
        state: String,
        options: TaskOptions,
    },
}

impl<T> FlowState<T> {
    /// Checkpoints this Flow and waits for one terminal child, resuming with
    /// `(index, Result<R, TaskFailure>)` inside the normal continuation result.
    /// A subsequent select retains children with the same registered name and key,
    /// including their original input and schedule. Unkeyed branches are always new.
    /// Only an accepted parent decision cancels dropped unfinished siblings.
    /// Checkpoint serialization can fail here. Empty groups, shared branches,
    /// duplicate keys and sizes above 32 or the configured fan-out limit fail preparation.
    pub fn select<C: Into<FlowAllIn>, S: Serialize>(
        branches: C,
        checkpoint: S,
    ) -> Result<Self, TaskRuntimeError> {
        Ok(Self {
            inner: FlowValue::Select {
                inputs: branches.into().inputs,
                state: serde_json::to_string(&checkpoint)?,
            },
        })
    }
    /// Attaches only invocation-local checkpoint bytes to a routing decision.
    #[cfg(feature = "pravah")]
    pub(in crate::tasks) fn work(
        request: crate::tasks::WorkRequest,
        state: impl Serialize,
    ) -> Result<Self, TaskRuntimeError> {
        Ok(Self {
            inner: FlowValue::Work {
                request,
                state: serde_json::to_string(&state)?,
            },
        })
    }

    /// Requests an ordered, all-settled group without submitting any work.
    /// Accepts a homogeneous vector, a tuple of one through sixteen typed inputs,
    /// or a dynamic [`FlowAllIn`]. Children use their registered lanes unless
    /// individually routed to a configured lane through [`FlowAllIn`].
    /// Checkpoint serialization can fail here; registration, lane, size, and
    /// fan-out are checked during framework preparation after the handler returns.
    /// Results retain input order and may decode as a typed vector/tuple or
    /// [`super::FlowAllOut`]. Input tuples do not infer child output types.
    pub fn all<C: Into<FlowAllIn>, S: Serialize>(
        children: C,
        checkpoint: S,
    ) -> Result<Self, TaskRuntimeError> {
        Ok(Self {
            inner: FlowValue::All {
                inputs: children.into().inputs,
                state: serde_json::to_string(&checkpoint)?,
            },
        })
    }

    /// Requests one child and suspends this task with a serialized checkpoint.
    /// Returns checkpoint serialization errors. After the handler returns, the runtime
    /// resolves and serializes the registered child; preparation errors fail this task.
    pub fn spawn<I: DataValue, S: Serialize>(input: I, state: S) -> Result<Self, TaskRuntimeError> {
        Self::spawn_with(input, state, TaskOptions::new())
    }

    /// Requests one child with explicit scheduling options, without submitting it.
    /// Invalid options and checkpoint serialization fail immediately. Child registration,
    /// lane overrides, and payload are checked after the handler returns.
    /// A spawn defaults to the child handler's lane and cannot ignore idempotency conflicts.
    pub fn spawn_with<I: DataValue, S: Serialize>(
        input: I,
        state: S,
        options: TaskOptions,
    ) -> Result<Self, TaskRuntimeError> {
        crate::tasks::submission::validate_options(&options)?;
        Ok(Self {
            inner: FlowValue::Spawn {
                input: DataBox::new_data(input),
                state: serde_json::to_string(&state)?,
                options,
            },
        })
    }

    /// Completes with a persisted value, also delivered to an awaiting parent.
    /// Serialization and the configured payload limit are validated after return; invalid output
    /// terminally fails the task without affecting other outcomes in the flush.
    pub fn complete(output: T) -> Self {
        Self {
            inner: FlowValue::Complete(output),
        }
    }

    /// Suspends a task with durable continuation state; returns serialization errors.
    pub fn suspend<S: Serialize>(state: S) -> Result<Self, TaskRuntimeError> {
        Ok(Self::from_outcome(TaskOutcome::Suspend {
            state: serde_json::to_string(&state)?,
        }))
    }

    /// Checkpoints and waits once for a topic publication. Invalid topics and
    /// serialization errors are returned; early publications are not retained.
    pub fn wait(topic: &str, state: impl Serialize) -> Result<Self, TaskRuntimeError> {
        Ok(Self::from_outcome(crate::tasks::publication::wait(
            topic, state,
        )?))
    }

    /// Sleeps until the supplied delay with a checkpoint; returns serialization errors.
    pub fn sleep<S: Serialize>(state: S, delay: Duration) -> Result<Self, TaskRuntimeError> {
        Ok(Self::from_outcome(TaskOutcome::Sleep {
            state: serde_json::to_string(&state)?,
            delay,
        }))
    }

    pub(in crate::tasks) fn from_outcome(outcome: TaskOutcome) -> Self {
        Self {
            inner: FlowValue::Outcome(outcome),
        }
    }
}

impl<T: Serialize + 'static> FlowState<T> {
    /// Serializes successful values before erasure, retaining only unresolved child intent.
    pub(in crate::tasks) fn prepare(self) -> FlowState {
        let inner = match self.inner {
            #[cfg(feature = "pravah")]
            FlowValue::Work { request, state } => FlowValue::Work { request, state },
            FlowValue::Complete(output) => {
                FlowValue::Outcome(crate::tasks::outcome::completion(output))
            }
            FlowValue::Outcome(outcome) => FlowValue::Outcome(outcome),
            FlowValue::All { inputs, state } => FlowValue::All { inputs, state },
            FlowValue::Select { inputs, state } => FlowValue::Select { inputs, state },
            FlowValue::Spawn {
                input,
                state,
                options,
            } => FlowValue::Spawn {
                input,
                state,
                options,
            },
        };
        FlowState { inner }
    }
}

impl FlowState {
    /// Erases ordinary outcomes directly, preserving the small unit-return fast path.
    pub(in crate::tasks) fn erase(self) -> DataBox {
        match self.inner {
            FlowValue::Complete(()) => crate::tasks::outcome::erase_outcome(TaskOutcome::Complete),
            FlowValue::Outcome(outcome) => crate::tasks::outcome::erase_outcome(outcome),
            _ => DataBox::new(self),
        }
    }

    /// Consumes prepared output bytes; only unresolved child preparation borrows its payload.
    pub(in crate::tasks) fn resolve_owned(
        self,
        site: &crate::Site,
    ) -> Result<TaskOutcome, TaskRuntimeError> {
        match self.inner {
            #[cfg(feature = "pravah")]
            FlowValue::Work { request, state } => request.prepare(&state, site),
            FlowValue::Complete(()) => Ok(TaskOutcome::Complete),
            FlowValue::Outcome(outcome) => Ok(outcome),
            FlowValue::All { inputs, state } => site.tasks().prepare_all(&inputs, &state),
            FlowValue::Select { inputs, state } => site.tasks().prepare_select(&inputs, &state),
            FlowValue::Spawn {
                input,
                state,
                options,
            } => site.tasks().prepare_child(&input, &state, &options),
        }
    }

    /// Resolves requests only against the site executing the parent handler.
    #[cfg(test)]
    pub(in crate::tasks) fn resolve(
        &self,
        site: &crate::Site,
    ) -> Result<TaskOutcome, TaskRuntimeError> {
        match &self.inner {
            #[cfg(feature = "pravah")]
            FlowValue::Work { .. } => Err(TaskRuntimeError::TaskExecutionError(
                "Work requests must be consumed".into(),
            )),
            FlowValue::Complete(()) => Ok(TaskOutcome::Complete),
            FlowValue::Outcome(outcome) => Ok(outcome.clone()),
            FlowValue::All { inputs, state } => site.tasks().prepare_all(inputs, state),
            FlowValue::Select { inputs, state } => site.tasks().prepare_select(inputs, state),
            FlowValue::Spawn {
                input,
                state,
                options,
            } => site.tasks().prepare_child(input, state, options),
        }
    }
}
