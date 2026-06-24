//! Mapping of run failures to sealed MCP error results.
//!
//! A `run_role` failure is surfaced as `Ok(CallToolResult::error(...))` rather
//! than a transport-level `Err`, so the calling MCP client always receives the
//! human-readable failure message in the tool result instead of a protocol
//! fault.

use agentspaces_core::CoreError;
use rmcp::model::{CallToolResult, Content};

/// The message returned when a `run_role` call exceeds its bounded timeout.
const RUN_ROLE_TIMED_OUT: &str = "run_role exceeded its time budget and was cancelled";

/// Builds a sealed tool-error result carrying a domain error's message.
///
/// # Parameters
/// - `error`: the domain failure to surface; its `Display` text becomes the
///   single text content of the result.
///
/// # Returns
/// A `CallToolResult` with its error flag set, so the client reads it as a
/// failed tool call rather than a transport fault.
pub(crate) fn error_result(error: &CoreError) -> CallToolResult {
    CallToolResult::error(vec![Content::text(error.to_string())])
}

/// Builds a sealed tool-error result for a run that exceeded its time budget.
///
/// # Returns
/// A `CallToolResult` with its error flag set, carrying the fixed timeout
/// message.
pub(crate) fn timeout_result() -> CallToolResult {
    CallToolResult::error(vec![Content::text(RUN_ROLE_TIMED_OUT.to_owned())])
}
