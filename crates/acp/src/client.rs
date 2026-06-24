//! Drives an ACP client connection.
//!
//! [`connect_client`] wires the SDK connection builder so that every raw
//! `session/update` notification is forwarded to a caller-supplied sink and every
//! `session/request_permission` is answered against a caller-supplied policy, then
//! runs a caller-supplied operation with the live connection. The operation uses
//! the wrappers in [`crate::session`] to drive the session lifecycle.

use agent_client_protocol::schema::v1::{
    RequestPermissionRequest, RequestPermissionResponse, SessionNotification,
};
use agent_client_protocol::util::internal_error;
use agent_client_protocol::{
    Agent, Builder, Client, ConnectTo, ConnectionTo, Error, HandleDispatchFrom, NullRun,
    on_receive_notification, on_receive_request,
};
use tokio::sync::mpsc::UnboundedSender;

use crate::error::AcpError;
use crate::permission::{PermissionDecision, resolve_permission};

/// A policy that decides how to answer each provider permission request.
///
/// The caller owns the autopilot logic; this crate only invokes the policy per
/// request and translates its [`PermissionDecision`] into the wire outcome.
pub type PermissionPolicy =
    Box<dyn Fn(&RequestPermissionRequest) -> PermissionDecision + Send + Sync>;

/// Wiring for an ACP client connection.
///
/// # Invariants
/// The `updates` sink receives notifications in the connection's dispatch order;
/// a closed sink (its receiver dropped) tears the connection down with an error.
pub struct ClientConfig {
    /// Sink that receives every raw `session/update` notification, in dispatch order.
    ///
    /// Unbounded so the notification handler never blocks the ACP dispatch loop on
    /// backpressure — a bounded `send().await` inside the loop would stall every
    /// other message on the connection. The consumer drains it promptly and applies
    /// its own bounds downstream.
    pub updates: UnboundedSender<SessionNotification>,
    /// Policy consulted to answer each `session/request_permission`.
    pub permission: PermissionPolicy,
    /// Optional connection name used only in tracing/debug logs.
    pub name: Option<String>,
}

/// Connects a client to `transport` and runs `op` with the live connection.
///
/// The connection stays active until `op` returns, then shuts down. While it runs,
/// session updates flow to `config.updates` and permission requests are answered
/// from `config.permission`.
///
/// # Parameters
/// - `transport`: the transport that connects the client to a provider (an
///   [`crate::build_provider_agent`] result in production, or an in-process channel
///   in tests).
/// - `config`: the update sink, permission policy, and optional connection name.
/// - `op`: the operation driven against the live [`ConnectionTo<Agent>`]; its result
///   is returned on success.
///
/// # Returns
/// The value `op` produced.
///
/// # Errors
/// Returns [`AcpError::Protocol`] if the connection closes before `op` completes,
/// if `op` itself fails, or if a session update cannot be delivered to the sink.
pub async fn connect_client<T, F, R>(
    transport: T,
    config: ClientConfig,
    op: F,
) -> Result<R, AcpError>
where
    T: ConnectTo<Client> + 'static,
    F: AsyncFnOnce(ConnectionTo<Agent>) -> Result<R, Error>,
{
    let ClientConfig {
        updates,
        permission,
        name,
    } = config;

    build_client(updates, permission, name)
        .connect_with(transport, op)
        .await
        .map_err(AcpError::from)
}

/// Builds the connection builder wired with the update sink and permission handler.
///
/// Extracted from [`connect_client`] so the handler wiring lives in one
/// non-generic place, independent of the transport and operation type parameters.
///
/// # Parameters
/// - `updates`: the sink every `session/update` notification is forwarded to.
/// - `permission`: the policy consulted to answer each permission request.
/// - `name`: an optional connection name used only in tracing/debug logs.
///
/// # Returns
/// A client builder whose notification and request handlers are wired.
fn build_client(
    updates: UnboundedSender<SessionNotification>,
    permission: PermissionPolicy,
    name: Option<String>,
) -> Builder<Client, impl HandleDispatchFrom<Agent>, NullRun> {
    let builder = match name {
        Some(name) => Client.builder().name(name),
        None => Client.builder(),
    };

    builder
        .on_receive_notification(
            async move |notification: SessionNotification, _cx| {
                forward_update(&updates, notification)
            },
            on_receive_notification!(),
        )
        .on_receive_request(
            async move |request: RequestPermissionRequest, responder, _cx| {
                let decision = permission(&request);
                let outcome = resolve_permission(&request, decision);

                responder.respond(RequestPermissionResponse::new(outcome))
            },
            on_receive_request!(),
        )
}

/// Forwards one session update to the sink, failing if the sink has closed.
///
/// # Parameters
/// - `updates`: the sink the raw update stream is delivered to.
/// - `notification`: the `session/update` notification to forward.
///
/// # Errors
/// Returns an `agent_client_protocol::Error` if the sink's receiver has been
/// dropped, signalling the connection should tear down.
fn forward_update(
    updates: &UnboundedSender<SessionNotification>,
    notification: SessionNotification,
) -> Result<(), Error> {
    updates
        .send(notification)
        .map_err(|_| internal_error("session update sink closed"))
}

#[cfg(test)]
mod tests {
    use super::forward_update;
    use agent_client_protocol::schema::v1::{
        ContentBlock, ContentChunk, SessionNotification, SessionUpdate, TextContent,
    };
    use tokio::sync::mpsc::unbounded_channel;

    /// Builds a sample agent-message-chunk notification for the forwarding tests.
    fn sample_notification() -> SessionNotification {
        let chunk = ContentChunk::new(ContentBlock::Text(TextContent::new("hi")));

        SessionNotification::new("session-1", SessionUpdate::AgentMessageChunk(chunk))
    }

    #[test]
    fn forward_update_delivers_to_an_open_sink() {
        let (sink, mut receiver) = unbounded_channel();

        let result = forward_update(&sink, sample_notification());

        assert!(result.is_ok());
        assert!(receiver.try_recv().is_ok());
    }

    #[test]
    fn forward_update_fails_when_the_sink_is_closed() {
        let (sink, receiver) = unbounded_channel::<SessionNotification>();
        drop(receiver);

        let result = forward_update(&sink, sample_notification());

        assert!(result.is_err());
    }
}
