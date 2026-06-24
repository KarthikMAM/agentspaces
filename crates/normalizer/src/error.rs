//! The crate-wide error type returned at the normalizer boundary.

use acp::AcpError;
use agentspaces_core::CoreError;
use thiserror::Error;

/// A failure raised while driving a normalizer session.
///
/// This is the domain error the crate surfaces at its public boundary. ACP
/// protocol failures map to [`NormalizerError::Acp`], and the whole type maps
/// into the host [`CoreError`] seam (via `From<NormalizerError>`) so the rest
/// of the system matches on one error type.
///
/// # Invariants
/// Every variant carries a human-readable message and renders through its
/// `#[error(...)]` template, so any failure can be logged uniformly.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum NormalizerError {
    /// The underlying ACP session failed (launch, handshake, prompt, or
    /// notification delivery).
    ///
    /// # Parameters
    /// - `0`: the rendered error message from the ACP layer.
    #[error("ACP session failed: {0}")]
    Acp(String),

    /// The bounded writer channel is closed — the store shut down before the
    /// normalizer finished.
    #[error("writer channel closed")]
    WriterClosed,

    /// The operation was cancelled via its cancellation token before it
    /// completed.
    #[error("normalizer cancelled")]
    Cancelled,
}

impl From<AcpError> for NormalizerError {
    /// Maps an [`AcpError`] into [`NormalizerError::Acp`] at the session
    /// boundary.
    fn from(error: AcpError) -> Self {
        Self::Acp(error.to_string())
    }
}

impl From<NormalizerError> for CoreError {
    /// Maps a [`NormalizerError`] onto the host [`CoreError`] seam.
    fn from(error: NormalizerError) -> Self {
        match error {
            NormalizerError::Acp(message) => Self::Transport(message),
            NormalizerError::WriterClosed => Self::Store("writer channel closed".to_owned()),
            NormalizerError::Cancelled => Self::Cancelled,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::NormalizerError;
    use acp::AcpError;
    use agentspaces_core::CoreError;

    #[test]
    fn display_renders_every_variant() {
        let cases = [
            (
                NormalizerError::Acp("handshake".to_owned()),
                "ACP session failed: handshake",
            ),
            (NormalizerError::WriterClosed, "writer channel closed"),
            (NormalizerError::Cancelled, "normalizer cancelled"),
        ];

        for (error, expected) in cases {
            assert_eq!(error.to_string(), expected);
        }
    }

    #[test]
    fn acp_error_converts_to_normalizer_acp_variant() {
        let source = AcpError::Protocol("timeout".to_owned());

        let mapped = NormalizerError::from(source);

        assert_eq!(
            mapped,
            NormalizerError::Acp("ACP protocol error: timeout".to_owned())
        );
    }

    #[test]
    fn normalizer_error_maps_to_core_error() {
        assert_eq!(
            CoreError::from(NormalizerError::Acp("x".to_owned())),
            CoreError::Transport("x".to_owned())
        );
        assert_eq!(
            CoreError::from(NormalizerError::WriterClosed),
            CoreError::Store("writer channel closed".to_owned())
        );
        assert_eq!(
            CoreError::from(NormalizerError::Cancelled),
            CoreError::Cancelled
        );
    }
}
