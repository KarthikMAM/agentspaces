//! Session-lifecycle wrappers over an ACP connection to an agent.
//!
//! Each wrapper sends one ACP request (or notification) on the connection and
//! returns the typed response. They surface the lifecycle verbatim — `session/load`
//! re-streams the prior transcript as `session/update` notifications while
//! `session/resume` does not, exactly as the provider behaves; this crate adds no
//! synthesis of its own.

use std::path::PathBuf;

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::schema::v1::{
    CancelNotification, ContentBlock, InitializeRequest, InitializeResponse, LoadSessionRequest,
    LoadSessionResponse, NewSessionRequest, PromptRequest, ResumeSessionRequest,
    ResumeSessionResponse, SessionId, StopReason, TextContent,
};
use agent_client_protocol::{Agent, ConnectionTo, Error};

/// Performs the ACP initialize handshake, negotiating protocol version 1.
///
/// # Parameters
/// - `connection`: the live connection to the agent.
///
/// # Returns
/// The [`InitializeResponse`] carrying the negotiated protocol version and the
/// agent's advertised capabilities.
///
/// # Errors
/// Returns the underlying `agent_client_protocol::Error` if the handshake fails
/// or the connection closes before a response arrives.
pub async fn initialize(connection: &ConnectionTo<Agent>) -> Result<InitializeResponse, Error> {
    connection
        .send_request(InitializeRequest::new(ProtocolVersion::V1))
        .block_task()
        .await
}

/// Creates a new session rooted at `cwd`, returning its provider-assigned id.
///
/// # Parameters
/// - `connection`: the live connection to the agent.
/// - `cwd`: the absolute working directory the session is rooted at.
///
/// # Returns
/// The [`SessionId`] the provider assigned to the new session.
///
/// # Errors
/// Returns the underlying `agent_client_protocol::Error` if the request fails or
/// the connection closes before a response arrives.
pub async fn new_session(
    connection: &ConnectionTo<Agent>,
    cwd: impl Into<PathBuf>,
) -> Result<SessionId, Error> {
    connection
        .send_request(NewSessionRequest::new(cwd))
        .block_task()
        .await
        .map(|response| response.session_id)
}

/// Loads an existing session, re-streaming its transcript as session updates.
///
/// The provider replays the prior turns as `session/update` notifications before
/// responding, so a connection driver observing the raw update stream sees the
/// transcript replayed.
///
/// # Parameters
/// - `connection`: the live connection to the agent.
/// - `session_id`: the session to load.
/// - `cwd`: the absolute working directory the session is rooted at.
///
/// # Returns
/// The [`LoadSessionResponse`] returned once the provider has finished replaying
/// the transcript; the replayed turns arrive beforehand as `session/update`
/// notifications on the connection's update sink, not in this value.
///
/// # Errors
/// Returns the underlying `agent_client_protocol::Error` if the request fails or
/// the connection closes before a response arrives.
pub async fn load_session(
    connection: &ConnectionTo<Agent>,
    session_id: impl Into<SessionId>,
    cwd: impl Into<PathBuf>,
) -> Result<LoadSessionResponse, Error> {
    connection
        .send_request(LoadSessionRequest::new(session_id, cwd))
        .block_task()
        .await
}

/// Resumes an existing session without re-streaming its transcript.
///
/// Unlike [`load_session`], the provider does not replay prior turns, so no
/// transcript `session/update` notifications precede the response.
///
/// # Parameters
/// - `connection`: the live connection to the agent.
/// - `session_id`: the session to resume.
/// - `cwd`: the absolute working directory the session is rooted at.
///
/// # Returns
/// The [`ResumeSessionResponse`] signalling the session is ready to prompt
/// again; unlike [`load_session`], no transcript `session/update` notifications
/// precede it.
///
/// # Errors
/// Returns the underlying `agent_client_protocol::Error` if the request fails or
/// the connection closes before a response arrives.
pub async fn resume_session(
    connection: &ConnectionTo<Agent>,
    session_id: impl Into<SessionId>,
    cwd: impl Into<PathBuf>,
) -> Result<ResumeSessionResponse, Error> {
    connection
        .send_request(ResumeSessionRequest::new(session_id, cwd))
        .block_task()
        .await
}

/// Sends a text prompt to the session and awaits the turn's stop reason.
///
/// The agent streams its response as `session/update` notifications during the
/// turn; this wrapper returns only the terminal [`StopReason`], leaving the
/// updates to the connection's update sink.
///
/// # Parameters
/// - `connection`: the live connection to the agent.
/// - `session_id`: the session the prompt belongs to.
/// - `text`: the user prompt text sent as a single text content block.
///
/// # Returns
/// The [`StopReason`] describing why the agent ended the turn.
///
/// # Errors
/// Returns the underlying `agent_client_protocol::Error` if the request fails or
/// the connection closes before a response arrives.
pub async fn prompt(
    connection: &ConnectionTo<Agent>,
    session_id: impl Into<SessionId>,
    text: impl Into<String>,
) -> Result<StopReason, Error> {
    let content = vec![ContentBlock::Text(TextContent::new(text))];

    connection
        .send_request(PromptRequest::new(session_id, content))
        .block_task()
        .await
        .map(|response| response.stop_reason)
}

/// Cancels the in-flight turn for `session_id`.
///
/// This sends a `session/cancel` notification and returns immediately without
/// awaiting; the agent confirms cancellation by ending the turn with
/// [`StopReason::Cancelled`].
///
/// # Parameters
/// - `connection`: the live connection to the agent.
/// - `session_id`: the session whose turn is being cancelled.
///
/// # Errors
/// Returns the underlying `agent_client_protocol::Error` if the notification
/// cannot be sent because the connection has closed.
pub fn cancel(
    connection: &ConnectionTo<Agent>,
    session_id: impl Into<SessionId>,
) -> Result<(), Error> {
    connection.send_notification(CancelNotification::new(session_id))
}
