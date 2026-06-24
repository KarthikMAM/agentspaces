//! The crate-wide domain error type returned across every `core` seam.

use thiserror::Error;

/// The single domain error returned by every `core` seam trait.
///
/// `core` is I/O-free and dependency-light, so each variant carries a
/// human-readable message rather than a concrete source error: the I/O crates
/// (`store`, `acp`, `normalizer`, `server`) map their own error types into
/// these variants at the seam boundary. That keeps `core` free of `rusqlite`,
/// `agent-client-protocol`, and `axum` dependencies while still giving callers a
/// single error type to match on.
///
/// # Invariants
/// Every variant is constructible without I/O and renders through its
/// `#[error(...)]` template, so any failure can be logged or surfaced uniformly.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum CoreError {
    /// A durable-store operation (commit, feed page, facet count, search,
    /// archive) failed. Carries the underlying store error rendered as text.
    #[error("store error: {0}")]
    Store(String),

    /// Launching a provider transport or driving its ACP session failed.
    /// Carries the underlying transport error rendered as text.
    #[error("provider transport error: {0}")]
    Transport(String),

    /// Running a role to completion failed. Carries the failure cause as text.
    #[error("role run failed: {0}")]
    RoleRun(String),

    /// A workflow definition is structurally invalid — an unreachable state, a
    /// non-terminal dead-end, or an unsanctioned cycle. Carries the reason.
    #[error("invalid workflow: {0}")]
    Workflow(String),

    /// The operation was cancelled via its [`crate::CancelToken`] before it
    /// completed.
    #[error("operation cancelled")]
    Cancelled,

    /// (De)serialization of a card or body across a seam failed. Carries the
    /// serialization error rendered as text.
    #[error("serialization error: {0}")]
    Serialization(String),

    /// A referenced entity (task, body, session, or preference key) does not
    /// exist. Carries an identifier or description of what was missing.
    #[error("not found: {0}")]
    NotFound(String),

    /// Input that crossed a trust boundary failed validation. Carries the
    /// validation-failure description.
    #[error("invalid input: {0}")]
    InvalidInput(String),
}

#[cfg(test)]
mod tests {
    use super::CoreError;

    #[test]
    fn display_renders_every_variant_through_its_template() {
        let cases = [
            (
                CoreError::Store("db down".to_owned()),
                "store error: db down",
            ),
            (
                CoreError::Transport("spawn".to_owned()),
                "provider transport error: spawn",
            ),
            (
                CoreError::RoleRun("crashed".to_owned()),
                "role run failed: crashed",
            ),
            (
                CoreError::Workflow("cycle".to_owned()),
                "invalid workflow: cycle",
            ),
            (CoreError::Cancelled, "operation cancelled"),
            (
                CoreError::Serialization("msgpack".to_owned()),
                "serialization error: msgpack",
            ),
            (
                CoreError::NotFound("task 7".to_owned()),
                "not found: task 7",
            ),
            (
                CoreError::InvalidInput("bad slug".to_owned()),
                "invalid input: bad slug",
            ),
        ];

        for (error, expected) in cases {
            assert_eq!(error.to_string(), expected);
        }
    }

    #[test]
    fn error_preserves_equality_on_clone() {
        let error = CoreError::NotFound("body 3".to_owned());

        assert_eq!(error.clone(), error);
    }

    #[test]
    fn error_debug_contains_variant_name() {
        let error = CoreError::NotFound("body 3".to_owned());

        assert!(format!("{error:?}").contains("NotFound"));
    }

    #[test]
    fn distinct_variants_are_not_equal() {
        assert_ne!(CoreError::Cancelled, CoreError::Store("x".to_owned()));
    }
}
