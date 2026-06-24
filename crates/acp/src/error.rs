//! The crate-wide error type returned at the ACP transport boundary.

use agent_client_protocol::Error as ProtocolError;
use agentspaces_core::CoreError;
use thiserror::Error;

/// A failure raised while launching or driving an ACP provider.
///
/// This is the domain error the crate surfaces at its public boundary. Lower-level
/// `agent-client-protocol` failures are mapped into [`AcpError::Protocol`] at the
/// connection edge (via the `From<agent_client_protocol::Error>` impl), and the
/// whole type maps into the host [`CoreError`] seam (via `From<AcpError>`) so the
/// rest of the system matches on one error type.
///
/// # Invariants
/// Every variant carries a human-readable message (or is a unit) and renders
/// through its `#[error(...)]` template, so any failure can be logged or surfaced
/// uniformly without holding a non-`Clone`/`Eq` source error.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum AcpError {
    /// A provider subprocess could not be launched over stdio. Carries the
    /// underlying launch failure rendered as text.
    #[error("provider launch failed: {0}")]
    Launch(String),

    /// An ACP protocol exchange failed (handshake, request, or notification).
    /// Carries the underlying protocol error rendered as text.
    #[error("ACP protocol error: {0}")]
    Protocol(String),

    /// The operation was cancelled before it completed.
    #[error("operation cancelled")]
    Cancelled,

    /// A [`agentspaces_core::ProviderSpec`] failed validation before launch.
    /// Carries the validation-failure description.
    #[error("invalid provider spec: {0}")]
    InvalidSpec(String),
}

impl From<ProtocolError> for AcpError {
    /// Maps a low-level `agent-client-protocol` error into [`AcpError::Protocol`]
    /// at the connection boundary.
    ///
    /// # Parameters
    /// - `error`: the protocol error, rendered through its `Display` form.
    ///
    /// # Returns
    /// An [`AcpError::Protocol`] carrying the rendered message.
    fn from(error: ProtocolError) -> Self {
        Self::Protocol(error.to_string())
    }
}

impl From<AcpError> for CoreError {
    /// Maps an [`AcpError`] onto the host [`CoreError`] seam.
    ///
    /// # Parameters
    /// - `error`: the ACP error to translate.
    ///
    /// # Returns
    /// [`CoreError::Transport`] for launch and protocol failures,
    /// [`CoreError::Cancelled`] for cancellation, and [`CoreError::InvalidInput`]
    /// for an invalid spec.
    fn from(error: AcpError) -> Self {
        match error {
            AcpError::Launch(message) | AcpError::Protocol(message) => Self::Transport(message),
            AcpError::Cancelled => Self::Cancelled,
            AcpError::InvalidSpec(message) => Self::InvalidInput(message),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::AcpError;
    use agent_client_protocol::Error as ProtocolError;
    use agentspaces_core::CoreError;

    #[test]
    fn display_renders_every_variant_through_its_template() {
        let cases = [
            (
                AcpError::Launch("spawn".to_owned()),
                "provider launch failed: spawn",
            ),
            (
                AcpError::Protocol("handshake".to_owned()),
                "ACP protocol error: handshake",
            ),
            (AcpError::Cancelled, "operation cancelled"),
            (
                AcpError::InvalidSpec("empty".to_owned()),
                "invalid provider spec: empty",
            ),
        ];

        for (error, expected) in cases {
            assert_eq!(error.to_string(), expected);
        }
    }

    #[test]
    fn clone_debug_and_equality_hold() {
        let error = AcpError::Launch("boom".to_owned());

        let copy = error.clone();

        assert_eq!(error, copy);
        assert!(format!("{error:?}").contains("Launch"));
    }

    #[test]
    fn protocol_error_maps_into_acp_protocol_variant() {
        let protocol = ProtocolError::internal_error().data("decode failed");

        let mapped = AcpError::from(protocol.clone());

        assert_eq!(mapped, AcpError::Protocol(protocol.to_string()));
    }

    #[test]
    fn launch_and_protocol_map_to_core_transport() {
        let launch = CoreError::from(AcpError::Launch("x".to_owned()));
        let protocol = CoreError::from(AcpError::Protocol("y".to_owned()));

        assert_eq!(launch, CoreError::Transport("x".to_owned()));
        assert_eq!(protocol, CoreError::Transport("y".to_owned()));
    }

    #[test]
    fn cancelled_maps_to_core_cancelled() {
        let mapped = CoreError::from(AcpError::Cancelled);

        assert_eq!(mapped, CoreError::Cancelled);
    }

    #[test]
    fn invalid_spec_maps_to_core_invalid_input() {
        let mapped = CoreError::from(AcpError::InvalidSpec("empty".to_owned()));

        assert_eq!(mapped, CoreError::InvalidInput("empty".to_owned()));
    }
}
