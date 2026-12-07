//! Shared JSON result encoding for persistence and continuation delivery.

use super::{TaskFailure, TaskId, TaskRuntimeError};

/// Empty failure envelope with an originating UUID; smaller caps lose task identity.
pub(crate) const MIN_ENVELOPE_BYTES: usize =
    r#"{"Err":{"task_id":"00000000-0000-0000-0000-000000000000","message":""}}"#.len();
pub(crate) const UNIT_RESULT: &str = "{\"Ok\":null}";

/// Checks the complete serialized envelope, including JSON escaping overhead.
pub(crate) fn validate_size(value: &str, limit: usize) -> Result<(), TaskRuntimeError> {
    check_size(value.len(), limit)
}

fn check_size(actual: usize, limit: usize) -> Result<(), TaskRuntimeError> {
    if actual > limit {
        return Err(TaskRuntimeError::ResultTooLarge { actual, limit });
    }
    Ok(())
}

/// Validates a successful JSON value before adding its seven-byte envelope.
pub(crate) fn validate_output(output: &str, limit: usize) -> Result<(), TaskRuntimeError> {
    check_output_size(output, limit)?;
    serde_json::from_str::<&serde_json::value::RawValue>(output)?;
    Ok(())
}

/// Checks already serialized output without parsing it again before a uniform batch copy.
pub(crate) fn check_output_size(output: &str, limit: usize) -> Result<(), TaskRuntimeError> {
    check_size(output.len().saturating_add(7), limit)
}

/// Validates a low-level resume request without interpreting its success type.
pub(crate) fn validate_resume(value: &str, limit: usize) -> Result<(), TaskRuntimeError> {
    validate_size(value, limit)?;
    let _ = serde_json::from_str::<Result<&serde_json::value::RawValue, TaskFailure>>(value)?;
    Ok(())
}

/// Wraps an already validated successful value without parsing or reserializing it.
pub(crate) fn success(output: &str) -> String {
    format!("{{\"Ok\":{output}}}")
}

/// Encodes safe diagnostics and shortens only the message if JSON escaping exceeds the limit.
pub(crate) fn failure(id: TaskId, message: String, limit: usize) -> String {
    let mut message = message;
    loop {
        let result = format!(
            "{{\"Err\":{{\"task_id\":\"{id}\",\"message\":{}}}}}",
            serde_json::Value::String(message.clone())
        );
        if result.len() <= limit {
            return result;
        }
        let excess = result.len() - limit;
        let mut end = message.len().saturating_sub(excess.div_ceil(6));
        while !message.is_char_boundary(end) {
            end -= 1;
        }
        message.truncate(end);
    }
}

#[cfg(test)]
#[path = "tests/result.rs"]
mod tests;
