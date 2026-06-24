//! The provider transport: builds the stdio launch configuration and implements
//! the host [`ProviderTransport`] seam.

use std::path::PathBuf;

use agent_client_protocol::AcpAgent;
use agent_client_protocol::schema::v1::{EnvVariable, McpServer, McpServerStdio};
use agentspaces_core::{
    BoxedSession, CoreError, EnvVar, Provider, ProviderSpec, ProviderTransport, Session,
};

use crate::error::AcpError;

/// Builds the stdio transport that launches a provider subprocess from `spec`.
///
/// Maps the domain [`ProviderSpec`] onto the ACP `McpServerStdio` launch shape:
/// the provider's canonical identifier labels the server, the executable and
/// arguments pass through unchanged, and each [`EnvVar`] becomes an ACP
/// [`EnvVariable`]. The returned [`AcpAgent`] spawns the subprocess and speaks ACP
/// over its stdio when a client connection is established — it does not spawn
/// anything until then.
///
/// # Parameters
/// - `spec`: how to launch the provider — executable, arguments, environment.
///
/// # Returns
/// An [`AcpAgent`] transport ready to connect a client to the provider.
#[must_use]
pub fn build_provider_agent(spec: &ProviderSpec) -> AcpAgent {
    let env = spec.env.iter().map(to_env_variable).collect::<Vec<_>>();
    let command = PathBuf::from(&spec.command);

    let stdio = McpServerStdio::new(spec.provider.as_str(), command)
        .args(spec.args.clone())
        .env(env);

    AcpAgent::new(McpServer::Stdio(stdio))
}

/// Converts a domain environment variable into its ACP wire representation.
///
/// # Parameters
/// - `var`: the domain variable whose name and value are copied verbatim.
///
/// # Returns
/// An ACP [`EnvVariable`] with the same name and value.
fn to_env_variable(var: &EnvVar) -> EnvVariable {
    EnvVariable::new(var.key.clone(), var.value.clone())
}

/// Launches ACP providers over stdio, implementing the host [`ProviderTransport`]
/// seam.
///
/// This is the local, in-process implementation of the seam; a remote daemon
/// would implement the same trait off-host. It carries no state.
#[derive(Clone, Copy, Debug, Default)]
pub struct AcpTransport;

impl ProviderTransport for AcpTransport {
    /// Validates `spec` and returns a launch handle for the provider.
    ///
    /// The handle records the provider and a session identifier. The provider
    /// subprocess itself is spawned over stdio when a client connection is
    /// established from the transport built by [`build_provider_agent`]; this
    /// synchronous seam method only validates the spec and mints the handle.
    ///
    /// # Parameters
    /// - `spec`: how to launch the provider.
    ///
    /// # Returns
    /// A [`BoxedSession`] handle recording the provider and its session
    /// identifier; the provider subprocess is spawned later, when a client
    /// connection is established.
    ///
    /// # Errors
    /// Returns [`CoreError::InvalidInput`] when `spec.command` is empty or
    /// whitespace, since such a spec can never spawn an executable.
    fn launch(&self, spec: &ProviderSpec) -> Result<BoxedSession, CoreError> {
        if spec.command.trim().is_empty() {
            return Err(AcpError::InvalidSpec("provider command is empty".to_owned()).into());
        }

        let session = LaunchedSession::new(spec.provider.as_str(), spec.provider);

        Ok(Box::new(session))
    }
}

/// A handle to a launched provider session, carrying its identity.
///
/// Implements the host [`Session`] seam, exposing only the runtime-agnostic
/// identity the domain layer needs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LaunchedSession {
    session_id: String,
    provider: Provider,
}

impl LaunchedSession {
    /// Builds a session handle from a session identifier and its provider.
    ///
    /// # Parameters
    /// - `session_id`: the provider-assigned session identifier once a session
    ///   exists; for a handle minted by [`AcpTransport::launch`] before any
    ///   connection, this is the provider's canonical launch label.
    /// - `provider`: the provider backing the session.
    ///
    /// # Returns
    /// A [`LaunchedSession`] owning the identifier and provider.
    #[must_use]
    pub fn new(session_id: impl Into<String>, provider: Provider) -> Self {
        Self {
            session_id: session_id.into(),
            provider,
        }
    }
}

impl Session for LaunchedSession {
    fn session_id(&self) -> &str {
        &self.session_id
    }

    fn provider(&self) -> Provider {
        self.provider
    }
}

#[cfg(test)]
mod tests {
    use super::{AcpTransport, LaunchedSession, build_provider_agent};
    use agentspaces_core::{CoreError, EnvVar, Provider, ProviderSpec, ProviderTransport, Session};

    /// Builds a representative provider spec for a kiro-cli stdio launch.
    fn sample_spec() -> ProviderSpec {
        ProviderSpec {
            provider: Provider::KiroCli,
            command: "kiro-cli".to_owned(),
            args: vec!["--acp".to_owned()],
            env: vec![EnvVar {
                key: "RUST_LOG".to_owned(),
                value: "info".to_owned(),
            }],
        }
    }

    #[test]
    fn build_provider_agent_maps_the_spec_onto_a_stdio_server() {
        let agent = build_provider_agent(&sample_spec());

        let server = serde_json::to_value(agent.server()).expect("serialize the stdio server");
        assert_eq!(
            server,
            serde_json::json!({
                "name": "kiro-cli",
                "command": "kiro-cli",
                "args": ["--acp"],
                "env": [{ "name": "RUST_LOG", "value": "info" }]
            })
        );
    }

    #[test]
    fn launch_returns_a_session_handle_for_a_valid_spec() {
        let session = AcpTransport
            .launch(&sample_spec())
            .expect("launch a valid spec");

        assert_eq!(session.session_id(), "kiro-cli");
        assert_eq!(session.provider(), Provider::KiroCli);
    }

    #[test]
    fn launch_rejects_an_empty_command() {
        let mut spec = sample_spec();
        spec.command = "   ".to_owned();

        let error = AcpTransport.launch(&spec).err();

        assert_eq!(
            error,
            Some(CoreError::InvalidInput(
                "provider command is empty".to_owned()
            ))
        );
    }

    #[test]
    fn launched_session_exposes_its_identity() {
        let session = LaunchedSession::new("sess-7", Provider::ClaudeCode);

        assert_eq!(session.session_id(), "sess-7");
        assert_eq!(session.provider(), Provider::ClaudeCode);
        assert!(format!("{session:?}").contains("sess-7"));
    }
}
